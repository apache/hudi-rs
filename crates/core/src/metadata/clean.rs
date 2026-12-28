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

//! A clean's plan (`.clean.requested`, Java `HoodieCleanerPlan`) and its
//! completed metadata (`.clean`, Java `HoodieCleanMetadata`).

use crate::Result;
use crate::metadata::decode_first_record;
use crate::schema::avsc::{
    encode_with_schema, hoodie_clean_metadata_schema, hoodie_cleaner_plan_schema,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

/// `extraMetadata` key under which a clean records the savepoints it honored,
/// comma-separated (Java `CleanerUtils.SAVEPOINTED_TIMESTAMPS`).
pub const SAVEPOINTED_TIMESTAMPS: &str = "savepointed_timestamps";

/// The fields of `HoodieCleanMetadata` this crate reads.
///
/// `earliestCommitToRetain` is a top-level field in both clean metadata
/// versions; the versions differ only in how `partitionMetadata` names files,
/// which time travel does not consult.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CleanMetadata {
    /// Empty under `KEEP_LATEST_FILE_VERSIONS`, which retains by version count
    /// instead; read it through [`Self::earliest_commit_to_retain`].
    earliest_commit_to_retain: String,
    /// The latest completed commit when the clean was planned; empty when the
    /// plan recorded none, and absent from early clean metadata.
    #[serde(default)]
    last_completed_commit_timestamp: String,
    /// Absent from version-1 clean metadata.
    #[serde(default)]
    extra_metadata: Option<HashMap<String, String>>,
}

impl CleanMetadata {
    /// Decode the bytes of a completed `.clean` instant, an Avro object
    /// container on both timeline layouts.
    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        decode_first_record(bytes, "clean metadata")
    }

    /// The earliest commit whose file slices the clean kept, if it recorded one.
    pub fn earliest_commit_to_retain(&self) -> Option<&str> {
        Some(self.earliest_commit_to_retain.trim()).filter(|s| !s.is_empty())
    }

    /// The latest completed commit when the clean was planned, which Java's
    /// clean trigger counts commits after; `None` when it recorded none.
    pub fn last_completed_commit_timestamp(&self) -> Option<&str> {
        Some(self.last_completed_commit_timestamp.trim()).filter(|s| !s.is_empty())
    }

    /// The savepoints the clean honored, from its extra metadata.
    pub fn savepointed_timestamps(&self) -> Vec<String> {
        self.extra_metadata
            .as_ref()
            .and_then(|metadata| metadata.get(SAVEPOINTED_TIMESTAMPS))
            .map(|timestamps| {
                timestamps
                    .split(',')
                    .filter(|ts| !ts.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Java `HoodieActionInstant`: an instant named by requested time, action and
/// state (`REQUESTED`, `INFLIGHT` or `COMPLETED`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActionInstant {
    /// The instant's requested time.
    pub timestamp: String,
    /// The instant's action, such as `commit`.
    pub action: String,
    /// The instant's state.
    pub state: String,
}

/// Java `HoodieCleanFileInfo`: one file a clean deletes, by absolute path.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CleanFileInfo {
    /// The file's absolute path.
    pub file_path: Option<String>,
    /// Whether the file is a bootstrap source file; plans made here never
    /// list one.
    pub is_bootstrap_base_file: Option<bool>,
}

/// Java `HoodieCleanerPlan`, written to `.clean.requested`.
///
/// Fields follow `HoodieCleanerPlan.avsc`; the deprecated
/// `filesToBeDeletedPerPartition` is kept so that a plan another engine wrote
/// round-trips, though this crate never fills it.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct CleanerPlan {
    /// The earliest commit whose files the clean keeps; `None` under
    /// `KEEP_LATEST_FILE_VERSIONS`, or when the policy retains every commit.
    pub earliest_instant_to_retain: Option<ActionInstant>,
    /// The latest completed commit when the plan was made; empty in a plan
    /// with nothing to clean and no earliest instant to retain, as in Java.
    pub last_completed_commit_timestamp: String,
    /// The cleaning policy, such as `KEEP_LATEST_COMMITS`.
    pub policy: String,
    /// Deprecated file names by partition, superseded by
    /// `file_paths_to_be_deleted_per_partition`.
    pub files_to_be_deleted_per_partition: Option<HashMap<String, Vec<String>>>,
    /// The plan's format version.
    pub version: Option<i32>,
    /// The files to delete, by partition path.
    pub file_paths_to_be_deleted_per_partition: Option<BTreeMap<String, Vec<CleanFileInfo>>>,
    /// Partition paths to delete whole.
    pub partitions_to_be_deleted: Option<Vec<String>>,
    /// Extra metadata, such as the savepointed timestamps
    /// ([`SAVEPOINTED_TIMESTAMPS`]) the plan kept files for.
    pub extra_metadata: Option<HashMap<String, String>>,
}

impl CleanerPlan {
    /// Java `CleanPlanner.LATEST_CLEAN_PLAN_VERSION`.
    pub const LATEST_VERSION: i32 = 2;

    /// Whether the plan deletes anything: Java schedules only such a plan.
    pub fn has_work(&self) -> bool {
        self.partitions_to_be_deleted
            .as_ref()
            .is_some_and(|partitions| !partitions.is_empty())
            || self
                .file_paths_to_be_deleted_per_partition
                .as_ref()
                .is_some_and(|files| files.values().any(|files| !files.is_empty()))
    }

    /// Serialize to an Avro object container under the vendored Java schema,
    /// as Java writes `.clean.requested` on both timeline layouts.
    pub fn to_avro_bytes(&self) -> Result<Vec<u8>> {
        encode_with_schema(self, hoodie_cleaner_plan_schema()?)
    }

    /// Parse a plan from the bytes of a `.clean.requested` instant.
    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        decode_first_record(bytes, "clean plan")
    }

    /// The plan as Java runs it (`CleanPlanMigrator.upgradeToLatest`): a
    /// version 1 plan names files by name only, in the deprecated
    /// `filesToBeDeletedPerPartition`, so Java's `CleanPlanV2MigrationHandler`
    /// turns each into its path under `base` and drops the fields version 1
    /// did not have. A plan of another version that names files only there is
    /// refused: run as it is, it would delete nothing and complete, and
    /// archival would then trust its earliest commit to retain.
    ///
    /// # Errors
    ///
    /// [`crate::error::CoreError::InvalidValue`] for such a plan.
    pub fn upgraded(self, base: &url::Url) -> Result<Self> {
        let legacy = self
            .files_to_be_deleted_per_partition
            .as_ref()
            .is_some_and(|files| files.values().any(|files| !files.is_empty()));
        if self.version != Some(1) {
            let current = self
                .file_paths_to_be_deleted_per_partition
                .as_ref()
                .is_some_and(|files| !files.is_empty());
            if legacy && !current {
                return Err(crate::error::CoreError::InvalidValue(format!(
                    "the clean plan of version {:?} names its files only in the deprecated \
                     filesToBeDeletedPerPartition, which only a version 1 plan may",
                    self.version
                )));
            }
            return Ok(self);
        }
        let base = base.as_str().trim_end_matches('/');
        let file_paths = self
            .files_to_be_deleted_per_partition
            .unwrap_or_default()
            .into_iter()
            .map(|(partition, names)| {
                let dir = if partition.is_empty() {
                    base.to_string()
                } else {
                    format!("{base}/{partition}")
                };
                let files = names
                    .into_iter()
                    .map(|name| CleanFileInfo {
                        file_path: Some(format!("{dir}/{name}")),
                        is_bootstrap_base_file: Some(false),
                    })
                    .collect();
                (partition, files)
            })
            .collect();
        Ok(Self {
            earliest_instant_to_retain: self.earliest_instant_to_retain,
            last_completed_commit_timestamp: self.last_completed_commit_timestamp,
            policy: self.policy,
            files_to_be_deleted_per_partition: Some(HashMap::new()),
            version: Some(Self::LATEST_VERSION),
            file_paths_to_be_deleted_per_partition: Some(file_paths),
            partitions_to_be_deleted: Some(Vec::new()),
            extra_metadata: Some(HashMap::new()),
        })
    }
}

/// Java `HoodieCleanPartitionMetadata`: what a clean did in one partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HoodieCleanPartitionMetadata {
    /// The partition's path.
    pub partition_path: String,
    /// The cleaning policy of the run that completed the clean.
    pub policy: String,
    /// The names of the files the clean deleted, in plan order.
    pub delete_path_patterns: Vec<String>,
    /// Those of them deleted or already gone.
    pub success_delete_files: Vec<String>,
    /// Those of them whose delete failed although the file is gone.
    pub failed_delete_files: Vec<String>,
    /// Whether the clean also deleted the partition.
    pub is_partition_deleted: Option<bool>,
}

/// Java `HoodieCleanMetadata`, version 2, the content of a completed `.clean`
/// instant on both timeline layouts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HoodieCleanMetadata {
    /// The clean's instant time.
    pub start_clean_time: String,
    /// How long the clean ran before it completed.
    pub time_taken_in_millis: i64,
    /// How many files it deleted, counting those already gone.
    pub total_files_deleted: i32,
    /// The plan's earliest commit to retain; empty when it had none.
    pub earliest_commit_to_retain: String,
    /// The plan's latest completed commit.
    pub last_completed_commit_timestamp: String,
    /// What the clean did, by partition path.
    pub partition_metadata: BTreeMap<String, HoodieCleanPartitionMetadata>,
    /// The metadata's format version.
    pub version: Option<i32>,
    /// What the clean did to bootstrap source files, by partition path.
    pub bootstrap_partition_metadata: Option<BTreeMap<String, HoodieCleanPartitionMetadata>>,
    /// The plan's extra metadata.
    pub extra_metadata: Option<HashMap<String, String>>,
}

impl HoodieCleanMetadata {
    /// Java `CleanerUtils.CLEAN_METADATA_VERSION_2`.
    pub const VERSION_2: i32 = 2;

    /// Serialize to an Avro object container under the vendored Java schema.
    pub fn to_avro_bytes(&self) -> Result<Vec<u8>> {
        encode_with_schema(self, hoodie_clean_metadata_schema()?)
    }

    /// Parse version-2 clean metadata from the bytes of a `.clean` instant.
    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        decode_first_record(bytes, "clean metadata")
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::error::CoreError;
    use apache_avro::types::Record;
    use apache_avro::{Schema, Writer};

    /// Encode one clean record under a schema holding only the fields every
    /// clean metadata version shares.
    pub(crate) fn encode(earliest_commit_to_retain: &str) -> Vec<u8> {
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "HoodieCleanMetadata", "fields": [
                {"name": "startCleanTime", "type": "string"},
                {"name": "timeTakenInMillis", "type": "long"},
                {"name": "totalFilesDeleted", "type": "int"},
                {"name": "earliestCommitToRetain", "type": "string"},
                {"name": "partitionMetadata", "type": {"type": "map", "values": "string"}},
                {"name": "version", "type": ["int", "null"], "default": 1}
            ]}"#,
        )
        .unwrap();
        let mut record = Record::new(&schema).unwrap();
        record.put("startCleanTime", "20240101000000003");
        record.put("timeTakenInMillis", 1i64);
        record.put("totalFilesDeleted", 1i32);
        record.put("earliestCommitToRetain", earliest_commit_to_retain);
        record.put(
            "partitionMetadata",
            apache_avro::types::Value::Map(Default::default()),
        );
        record.put(
            "version",
            apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Int(1))),
        );
        let mut writer = Writer::new(&schema, Vec::new());
        writer.append(record).unwrap();
        writer.into_inner().unwrap()
    }

    #[test]
    fn test_from_avro_bytes_reads_earliest_commit_to_retain() {
        let metadata = CleanMetadata::from_avro_bytes(&encode("20240101000000002")).unwrap();
        assert_eq!(
            metadata.earliest_commit_to_retain(),
            Some("20240101000000002")
        );
    }

    #[test]
    fn test_from_avro_bytes_empty_earliest_commit_to_retain_is_none() {
        let metadata = CleanMetadata::from_avro_bytes(&encode("")).unwrap();
        assert_eq!(metadata.earliest_commit_to_retain(), None);
    }

    #[test]
    fn test_from_avro_bytes_rejects_non_avro_bytes() {
        let result = CleanMetadata::from_avro_bytes(b"{}");
        assert!(
            matches!(result, Err(CoreError::CommitMetadata(_))),
            "{result:?}"
        );
    }
}
