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
use std::str::FromStr;

use strum_macros::AsRefStr;

use crate::error::CoreError;

/// The write operation of a commit (Java `WriteOperationType`). `as_ref()`
/// gives the name stored as the commit metadata's `operationType`; parsing
/// is case-insensitive, so it also accepts the lower-case form of
/// `hoodie.datasource.write.operation`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, AsRefStr)]
#[non_exhaustive]
pub enum WriteOperationType {
    /// Insert records without an index lookup, filling small files (`insert`).
    #[strum(serialize = "INSERT")]
    Insert,
    /// Insert new records and update existing ones (`upsert`).
    #[strum(serialize = "UPSERT")]
    Upsert,
    /// Insert records into new file groups only (`bulk_insert`).
    #[strum(serialize = "BULK_INSERT")]
    BulkInsert,
    /// Delete records by key (`delete`).
    #[strum(serialize = "DELETE")]
    Delete,
    /// Replace the partitions the input touches (`insert_overwrite`).
    #[strum(serialize = "INSERT_OVERWRITE")]
    InsertOverwrite,
    /// Replace the whole table (`insert_overwrite_table`).
    #[strum(serialize = "INSERT_OVERWRITE_TABLE")]
    InsertOverwriteTable,
    /// Delete whole partitions (`delete_partition`).
    #[strum(serialize = "DELETE_PARTITION")]
    DeletePartition,
}

impl WriteOperationType {
    /// Whether the operation completes as a replacecommit (Java
    /// `CommitUtils#getCommitActionType(WriteOperationType, HoodieTableType)`).
    pub(crate) fn is_replace(self) -> bool {
        match self {
            Self::InsertOverwrite | Self::InsertOverwriteTable | Self::DeletePartition => true,
            Self::Insert | Self::Upsert | Self::BulkInsert | Self::Delete => false,
        }
    }
}

impl FromStr for WriteOperationType {
    type Err = CoreError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "insert" => Ok(Self::Insert),
            "upsert" => Ok(Self::Upsert),
            "bulk_insert" => Ok(Self::BulkInsert),
            "delete" => Ok(Self::Delete),
            "insert_overwrite" => Ok(Self::InsertOverwrite),
            "insert_overwrite_table" => Ok(Self::InsertOverwriteTable),
            "delete_partition" => Ok(Self::DeletePartition),
            _ => Err(CoreError::InvalidValue(format!(
                "unknown write operation type '{s}'"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_values_parse_as_java_does() {
        for (name, operation) in [
            ("INSERT", WriteOperationType::Insert),
            ("UPSERT", WriteOperationType::Upsert),
            ("BULK_INSERT", WriteOperationType::BulkInsert),
            ("DELETE", WriteOperationType::Delete),
            ("INSERT_OVERWRITE", WriteOperationType::InsertOverwrite),
            (
                "INSERT_OVERWRITE_TABLE",
                WriteOperationType::InsertOverwriteTable,
            ),
            ("DELETE_PARTITION", WriteOperationType::DeletePartition),
        ] {
            assert_eq!(operation.as_ref(), name);
            assert_eq!(name.parse::<WriteOperationType>().unwrap(), operation);
            assert_eq!(
                name.to_lowercase().parse::<WriteOperationType>().unwrap(),
                operation
            );
        }
        assert!("upsert_prepped".parse::<WriteOperationType>().is_err());
    }

    #[test]
    fn only_overwrites_and_partition_deletes_replace() {
        let replace: Vec<_> = [
            WriteOperationType::Insert,
            WriteOperationType::Upsert,
            WriteOperationType::BulkInsert,
            WriteOperationType::Delete,
            WriteOperationType::InsertOverwrite,
            WriteOperationType::InsertOverwriteTable,
            WriteOperationType::DeletePartition,
        ]
        .into_iter()
        .filter(|operation| operation.is_replace())
        .collect();
        assert_eq!(
            replace,
            [
                WriteOperationType::InsertOverwrite,
                WriteOperationType::InsertOverwriteTable,
                WriteOperationType::DeletePartition,
            ]
        );
    }
}
