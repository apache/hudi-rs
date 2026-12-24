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
//! The error and result types returned by hudi-core APIs.

use crate::config::error::ConfigError;
use crate::storage::error::StorageError;
use thiserror::Error;

/// Result type of hudi-core APIs, failing with [`CoreError`] by default.
pub type Result<T, E = CoreError> = std::result::Result<T, E>;

/// Errors returned by hudi-core APIs.
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum CoreError {
    /// An Arrow operation failed (schema mismatch, cast, or batch construction).
    #[error(transparent)]
    ArrowError(#[from] arrow::error::ArrowError),

    /// Avro encoding or decoding failed.
    #[error(transparent)]
    AvroError(#[from] apache_avro::Error),

    /// A config is missing or has an invalid value.
    #[error("Config error: {0}")]
    Config(#[from] ConfigError),

    /// Commit metadata on the timeline could not be parsed or lacks a required field.
    #[error("Commit metadata error: {0}")]
    CommitMetadata(String),

    /// The merge map exceeded its configured peak-memory ceiling.
    #[error("{0}")]
    MemoryLimitExceeded(String),

    /// A schema or data type is invalid for the operation, such as a filter on an unknown
    /// column or a write whose columns do not match the table.
    #[error("Data type error: {0}")]
    Schema(String),

    /// The table schema could not be resolved.
    #[error("{0}")]
    SchemaNotFound(String),

    /// A file group, file slice, or data file name is invalid.
    #[error("File group error: {0}")]
    FileGroup(String),

    /// Reading or merging a file slice failed.
    #[error("{0}")]
    ReadFileSliceError(String),

    /// A log file does not follow the Hudi log format.
    #[error("{0}")]
    LogFormatError(String),

    /// A log block could not be decoded.
    #[error("{0}")]
    LogBlockError(String),

    /// Reading or writing an HFile failed.
    #[error("HFile error: {0}")]
    HFile(String),

    /// Reading or writing the metadata table failed.
    #[error("Metadata table error: {0}")]
    MetadataTable(String),

    /// A partition path does not match the table's partition fields.
    #[error("{0}")]
    InvalidPartitionPath(String),

    /// An argument or stored value is invalid.
    #[error("{0}")]
    InvalidValue(String),

    /// Reading or writing a Parquet file failed.
    #[error(transparent)]
    ParquetError(#[from] parquet::errors::ParquetError),

    /// An I/O error, raised mostly while reading log files.
    #[error("{0}")]
    ReadLogFileError(#[from] std::io::Error),

    /// An object store operation failed.
    #[error("Storage error: {0}")]
    Storage(#[source] StorageError),

    /// The timeline could not be loaded or holds an invalid instant.
    #[error("Timeline error: {0}")]
    Timeline(String),

    /// The timeline has no completed commit.
    #[error("Timeline has no completed commit.")]
    TimelineNoCommit,

    /// A timestamp string could not be parsed.
    #[error("{0}")]
    TimestampParsingError(String),

    /// No Hudi table exists at the base path: it has neither
    /// `.hoodie/hoodie.properties` nor its backup.
    #[error("Table not found: {0}")]
    TableNotFound(String),

    /// The table, config, or operation is not supported.
    #[error("{0}")]
    Unsupported(String),

    /// A write was rejected or failed.
    #[error("Write error: {0}")]
    Write(String),

    /// Another writer's action conflicts with this write, which stops before
    /// committing (Java `HoodieWriteConflictException`): it started the same
    /// instant, or a failed write left an instant file this write needs; it
    /// completed or rolled back the instant this write commits, or plans to
    /// roll it back; or it merged into or retired a file group this write
    /// merges into, or created one this write also creates. A commit of an
    /// instant that is not inflight, as one never started or already
    /// committed, fails the same way. The table supports one writer at a time;
    /// the caller reads the table's current state before writing again.
    ///
    /// `reason` tells the caller whether the instant is still its own, which
    /// the instant's state on the timeline cannot tell after a restart.
    #[error("Write conflict: {message}")]
    WriteConflict {
        /// Whether the instant this write started is still the caller's.
        reason: WriteConflictReason,
        /// What conflicted.
        message: String,
    },

    /// Bytes expected to be UTF-8 were not.
    #[error(transparent)]
    Utf8Error(#[from] std::str::Utf8Error),
}

/// Why a [`CoreError::WriteConflict`] stopped a write, which tells the caller
/// whether the instant it started is still its own.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteConflictReason {
    /// The instant is not the caller's: another writer started the same
    /// instant, or a failed write left an instant file at its time; another
    /// writer completed it or rolled it back; a pending rollback targets it;
    /// its heartbeat expired, so another writer may roll it back; or the write
    /// found another writer's live instant, or a completed write its plan did
    /// not see, as the table takes one writer at a time. A commit of an
    /// instant that is not inflight, as one never started or already
    /// committed, has this reason too. The caller does not recommit the
    /// instant: it finishes a pending rollback with `rollback`, and writes
    /// again under a new instant. An instant the caller completed itself,
    /// whose completion request landed but reported a failure, is done, and
    /// `recommit` returns it.
    InstantLost,
    /// The instant is still the caller's and inflight, but another writer's
    /// completed commit conflicts with it: a file group it merges into has a
    /// latest base file other than the one it merged from, or a replacecommit
    /// retired it; another commit wrote a file group it creates; a commit
    /// wrote or replaced a file group this replacecommit replaces; or a file
    /// was merged from a base file a later instant wrote. The caller decides
    /// whether to roll the instant back and write again from the table's
    /// current state.
    ConflictingWrite,
}

impl WriteConflictReason {
    /// The reason's snake_case name, as the language bindings report it:
    /// `instant_lost` or `conflicting_write`.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::InstantLost => "instant_lost",
            Self::ConflictingWrite => "conflicting_write",
        }
    }
}

impl CoreError {
    /// A [`CoreError::WriteConflict`] for an instant that is not the caller's.
    pub(crate) fn instant_lost(message: impl Into<String>) -> Self {
        Self::WriteConflict {
            reason: WriteConflictReason::InstantLost,
            message: message.into(),
        }
    }

    /// A [`CoreError::WriteConflict`] for an instant that is still the
    /// caller's but conflicts with another writer's commit.
    pub(crate) fn conflicting_write(message: impl Into<String>) -> Self {
        Self::WriteConflict {
            reason: WriteConflictReason::ConflictingWrite,
            message: message.into(),
        }
    }
}

impl From<StorageError> for CoreError {
    fn from(err: StorageError) -> Self {
        match err {
            StorageError::ConfigError(e) => Self::Config(e),
            other => Self::Storage(other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error;

    #[test]
    fn test_write_conflict_displays_message_and_names_reason() {
        for (error, name) in [
            (CoreError::instant_lost("m"), "instant_lost"),
            (CoreError::conflicting_write("m"), "conflicting_write"),
        ] {
            assert_eq!(error.to_string(), "Write conflict: m");
            let CoreError::WriteConflict { reason, .. } = error else {
                panic!("not a write conflict: {error}");
            };
            assert_eq!(reason.as_str(), name);
        }
    }

    #[test]
    fn test_from_storage_error_preserves_source_chain() {
        let wrapped = CoreError::from(StorageError::Creation("boom".to_string()));
        assert!(wrapped.source().is_some());
    }
}
