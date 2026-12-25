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

//! Reading a completed clean instant, and the plan of a clean.

use crate::Result;
use crate::metadata::decode_first_record;
use serde::Deserialize;
use std::collections::HashMap;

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
}

impl CleanMetadata {
    /// Decode the bytes of a completed `.clean` instant, an Avro object
    /// container on both timeline layouts.
    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        decode_first_record(bytes, "clean metadata")
    }

    /// The earliest commit whose file slices the clean kept, if it recorded one.
    pub fn earliest_commit_to_retain(&self) -> Option<&str> {
        Some(self.earliest_commit_to_retain.as_str()).filter(|s| !s.is_empty())
    }
}

/// The fields of `HoodieCleanerPlan`, stored in `.clean.requested`, this crate
/// reads.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CleanerPlan {
    /// Version 1 plans name files here, version 2 plans in
    /// `file_paths_to_be_deleted_per_partition`.
    #[serde(default)]
    files_to_be_deleted_per_partition: Option<HashMap<String, Vec<String>>>,
    #[serde(default)]
    file_paths_to_be_deleted_per_partition: Option<HashMap<String, Vec<CleanFileInfo>>>,
    /// Partitions with no live file group left, whose directories the clean
    /// deletes with everything in them.
    #[serde(default)]
    partitions_to_be_deleted: Option<Vec<String>>,
    /// Absent under `KEEP_LATEST_FILE_VERSIONS`.
    #[serde(default)]
    earliest_instant_to_retain: Option<ActionInstant>,
}

/// The field of `HoodieActionInstant` this crate reads.
#[derive(Debug, Deserialize)]
struct ActionInstant {
    timestamp: String,
}

/// The fields of `HoodieCleanFileInfo` this crate reads.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CleanFileInfo {
    file_path: Option<String>,
    /// A bootstrap source file, which lies outside the table and belongs to no
    /// file slice by name.
    #[serde(default)]
    is_bootstrap_base_file: Option<bool>,
}

impl CleanerPlan {
    /// Decode the bytes of a `.clean.requested` instant.
    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        decode_first_record(bytes, "cleaner plan")
    }

    /// Partition path and file name of every file the clean is to delete.
    pub fn deleted_files(&self) -> Vec<(String, String)> {
        let version_1 = self
            .files_to_be_deleted_per_partition
            .iter()
            .flatten()
            .flat_map(|(partition, paths)| {
                paths
                    .iter()
                    .map(|path| (partition.clone(), file_name(path)))
            });
        let version_2 = self
            .file_paths_to_be_deleted_per_partition
            .iter()
            .flatten()
            .flat_map(|(partition, files)| {
                files
                    .iter()
                    .filter(|file| file.is_bootstrap_base_file != Some(true))
                    .filter_map(|file| file.file_path.as_deref())
                    .map(|path| (partition.clone(), file_name(path)))
            });
        version_1.chain(version_2).collect()
    }

    /// The earliest commit whose file slices the clean keeps, if the plan has one.
    pub fn earliest_retained(&self) -> Option<&str> {
        self.earliest_instant_to_retain
            .as_ref()
            .map(|instant| instant.timestamp.as_str())
            .filter(|instant| !instant.is_empty())
    }

    /// The partitions whose directories the clean is to delete. As in Java, the
    /// table's own directory is not one of them.
    pub fn deleted_partitions(&self) -> Vec<String> {
        self.partitions_to_be_deleted
            .iter()
            .flatten()
            .filter(|partition| !partition.is_empty())
            .cloned()
            .collect()
    }
}

/// The last segment of a path, or a bare file name as it is.
fn file_name(path: &str) -> String {
    path.rsplit('/').next().unwrap_or(path).to_string()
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

    /// A pre-1.0 plan names files by full path in the field version 2 replaced.
    #[test]
    fn test_cleaner_plan_reads_both_file_fields() {
        use apache_avro::types::Value;
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "HoodieCleanerPlan", "fields": [
                {"name": "filesToBeDeletedPerPartition", "type": ["null", {"type": "map",
                    "values": {"type": "array", "items": "string"}}], "default": null},
                {"name": "filePathsToBeDeletedPerPartition", "type": ["null", {"type": "map",
                    "values": {"type": "array", "items": {
                        "type": "record", "name": "HoodieCleanFileInfo", "fields": [
                            {"name": "filePath", "type": ["null", "string"], "default": null},
                            {"name": "isBootstrapBaseFile", "type": ["null", "boolean"],
                             "default": null}]}}}], "default": null}]}"#,
        )
        .unwrap();
        let some = |value| Value::Union(1, Box::new(value));
        let none = || Value::Union(0, Box::new(Value::Null));
        let info = |path: &str, bootstrap| {
            Value::Record(vec![
                ("filePath".into(), some(Value::String(path.into()))),
                ("isBootstrapBaseFile".into(), bootstrap),
            ])
        };
        let map = |files| some(Value::Map([("city=sf".to_string(), files)].into()));
        let version_1 = map(Value::Array(vec![Value::String("/t/city=sf/a".into())]));
        let version_2 = map(Value::Array(vec![
            info("s3://b/t/city=sf/b", none()),
            info("s3://b/t/city=sf/c", some(Value::Boolean(false))),
            info("s3://source/d", some(Value::Boolean(true))),
        ]));
        for (version_1, version_2, expected) in [
            (version_1, none(), vec!["a"]),
            (none(), version_2, vec!["b", "c"]),
            (none(), none(), vec![]),
        ] {
            let mut record = Record::new(&schema).unwrap();
            record.put("filesToBeDeletedPerPartition", version_1);
            record.put("filePathsToBeDeletedPerPartition", version_2);
            let mut writer = Writer::new(&schema, Vec::new());
            writer.append(record).unwrap();
            let plan = CleanerPlan::from_avro_bytes(&writer.into_inner().unwrap()).unwrap();
            let expected: Vec<(String, String)> = expected
                .into_iter()
                .map(|name| ("city=sf".to_string(), name.to_string()))
                .collect();
            assert_eq!(plan.deleted_files(), expected);
        }
    }

    /// The empty partition is the table's own directory, which Java keeps, and
    /// plans of older versions have no such field.
    #[test]
    fn test_cleaner_plan_reads_deleted_partitions() {
        use apache_avro::types::Value;
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "HoodieCleanerPlan", "fields": [
                {"name": "partitionsToBeDeleted", "type": ["null", {"type": "array",
                    "items": "string"}], "default": null}]}"#,
        )
        .unwrap();
        for (partitions, expected) in [(Some(vec!["city=sf", ""]), vec!["city=sf"]), (None, vec![])]
        {
            let mut record = Record::new(&schema).unwrap();
            let value = match partitions {
                Some(partitions) => {
                    let partitions = partitions.into_iter().map(Value::from).collect();
                    Value::Union(1, Box::new(Value::Array(partitions)))
                }
                None => Value::Union(0, Box::new(Value::Null)),
            };
            record.put("partitionsToBeDeleted", value);
            let mut writer = Writer::new(&schema, Vec::new());
            writer.append(record).unwrap();
            let plan = CleanerPlan::from_avro_bytes(&writer.into_inner().unwrap()).unwrap();
            assert_eq!(plan.deleted_partitions(), expected);
        }
    }
}
