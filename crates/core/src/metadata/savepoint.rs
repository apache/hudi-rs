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

use serde::Deserialize;

use crate::Result;
use crate::metadata::decode_first_record;

/// Java `HoodieSavepointPartitionMetadata`: the files a savepoint pins in one
/// partition.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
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
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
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
    /// Decode the bytes of a completed `.savepoint` instant.
    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        decode_first_record(bytes, "savepoint metadata")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::CoreError;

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
