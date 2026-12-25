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
//! The content of a completed savepoint instant.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::Result;
use crate::metadata::decode_first_record;

/// Java `TimelineMetadataUtils.DEFAULT_VERSION`, the version Java writes.
const SAVEPOINT_METADATA_VERSION: i32 = 1;

/// Java `HoodieSavepointPartitionMetadata`: the files a savepoint pins in one
/// partition.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavepointPartitionMetadata {
    /// The partition path relative to the table base, empty for a
    /// non-partitioned table.
    pub partition_path: String,
    /// Base and log file names, without directories.
    pub savepoint_data_file: Vec<String>,
}

/// Java `HoodieSavepointMetadata`, stored in a completed `.savepoint` instant
/// as an Avro object container.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SavepointMetadata {
    /// Who made the savepoint.
    pub savepointed_by: String,
    /// Epoch milliseconds when the savepoint was made.
    pub savepointed_at: i64,
    /// Free text it was made with.
    pub comments: String,
    /// Keyed by partition path.
    pub partition_metadata: HashMap<String, SavepointPartitionMetadata>,
    /// The version of this metadata; Java writes 1.
    pub version: Option<i32>,
}

impl SavepointMetadata {
    /// Metadata pinning `files_by_partition`, in the version Java writes.
    pub fn new(
        savepointed_by: String,
        savepointed_at: i64,
        comments: String,
        files_by_partition: HashMap<String, Vec<String>>,
    ) -> Self {
        let partition_metadata = files_by_partition
            .into_iter()
            .map(|(partition_path, savepoint_data_file)| {
                (
                    partition_path.clone(),
                    SavepointPartitionMetadata {
                        partition_path,
                        savepoint_data_file,
                    },
                )
            })
            .collect();
        Self {
            savepointed_by,
            savepointed_at,
            comments,
            partition_metadata,
            version: Some(SAVEPOINT_METADATA_VERSION),
        }
    }

    /// Encode as Java writes a completed `.savepoint` instant.
    pub fn to_avro_bytes(&self) -> Result<Vec<u8>> {
        use crate::schema::avsc::{encode_with_schema, hoodie_savepoint_metadata_schema};
        encode_with_schema(self, hoodie_savepoint_metadata_schema()?)
    }

    /// Decode the bytes of a completed `.savepoint` instant.
    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        decode_first_record(bytes, "savepoint metadata")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::CoreError;
    use apache_avro::{Reader as AvroReader, Schema};
    use std::io::Cursor;

    fn sample() -> SavepointMetadata {
        SavepointMetadata::new(
            "alice".to_string(),
            1_765_584_000_123,
            "nightly".to_string(),
            HashMap::from([
                (
                    "city=sf".to_string(),
                    vec![
                        "f1-0_0-1-1_20251213000000000.parquet".to_string(),
                        ".f1-0_20251213000000001.log.1_0-2-2".to_string(),
                    ],
                ),
                (String::new(), vec![]),
            ]),
        )
    }

    #[test]
    fn test_savepoint_metadata_round_trips_through_java_schema() {
        let metadata = sample();
        let decoded =
            SavepointMetadata::from_avro_bytes(&metadata.to_avro_bytes().unwrap()).unwrap();
        assert_eq!(decoded, metadata);
        assert_eq!(decoded.version, Some(1));
    }

    /// The container carries Java's schema verbatim, field order included, so
    /// Java's specific reader resolves it without a projection.
    #[test]
    fn test_savepoint_metadata_header_schema_is_java_schema() {
        let bytes = sample().to_avro_bytes().unwrap();
        let reader = AvroReader::new(Cursor::new(&bytes)).unwrap();
        let Schema::Record(record) = reader.writer_schema() else {
            panic!("record schema expected");
        };
        assert_eq!(
            record.name.fullname(None),
            "org.apache.hudi.avro.model.HoodieSavepointMetadata"
        );
        let fields: Vec<&str> = record.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(
            fields,
            [
                "savepointedBy",
                "savepointedAt",
                "comments",
                "partitionMetadata",
                "version"
            ]
        );
    }

    /// A savepoint Spark 3.5 with Hudi 1.2.1 wrote (`CALL create_savepoint`
    /// with user `spark_user` and comments `tag=from_spark`).
    #[test]
    fn test_savepoint_metadata_decodes_java_written_file() {
        let bytes = include_bytes!("../../tests/data/savepoint/java_1_2_1.savepoint");
        let metadata = SavepointMetadata::from_avro_bytes(bytes).unwrap();
        assert_eq!(metadata.savepointed_by, "spark_user");
        assert_eq!(metadata.comments, "tag=from_spark");
        assert_eq!(metadata.version, Some(1));
        assert!(metadata.savepointed_at > 0);
        assert!(!metadata.partition_metadata.is_empty());
        for (partition, files) in &metadata.partition_metadata {
            assert_eq!(&files.partition_path, partition);
            assert!(!files.savepoint_data_file.is_empty());
        }
    }

    #[test]
    fn test_savepoint_metadata_rejects_non_avro_bytes() {
        let result = SavepointMetadata::from_avro_bytes(b"{}");
        assert!(
            matches!(result, Err(CoreError::CommitMetadata(_))),
            "{result:?}"
        );
    }
}
