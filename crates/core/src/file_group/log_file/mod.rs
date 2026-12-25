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
use crate::Result;
use crate::error::CoreError;
use crate::storage::file_metadata::FileMetadata;
use crate::timeline::completion_time::CompletionTimeView;
use std::cmp::Ordering;
use std::fmt::Display;
use std::str::FromStr;

pub(crate) mod avro;
pub(crate) mod content;
pub mod log_block;
pub mod log_format;
pub mod reader;
pub mod scanner;
pub mod summary;
pub mod writer;

pub use log_block::{BlockMetadataKey, BlockType};

/// Represents a Hudi log file (delta log).
///
/// The `delta_commit_time` field is the instant time embedded in the log file name:
/// - For v6 tables: base commit time (matches the base file's `commit_time`).
/// - For v8+ tables: requested time of the deltacommit.
///
/// The name follows Java's `HoodieLogFile#getDeltaCommitTime`, which uses it on both versions.
///
/// The `completion_time` field is used for file slice association on v8+ tables:
/// - For v6 tables: This is always `None` (v6 does not track completion time).
/// - For v8+ tables: Set from the active timeline when the commit has completed. `None` means
///   the active timeline has no completion time for the commit: it is pending, or it has been
///   archived. Files from archived commits are readable; see [`LogFile::completion_time`].
///
/// Ordering uses `delta_commit_time`, then `version`, then `write_token` (with `extension`
/// and `file_id` as tie-breakers), ignoring `completion_time` so archived deltacommit logs
/// sort in instant order alongside active ones.
#[derive(Clone, Debug)]
pub struct LogFile {
    pub file_id: String,
    /// The instant time embedded in the log file name.
    pub delta_commit_time: String,
    /// The completion time of the commit that wrote this log file.
    ///
    /// For v6 tables: This is always `None` (v6 does not track completion time).
    /// For v8+ tables: Set from the active timeline when the commit has completed.
    ///   `None` means the active timeline has no completion time for the commit: it is
    ///   pending, or it has been archived. Files from archived commits are readable, so
    ///   whether this file may be read is decided by [`CompletionTimeView::is_committed`],
    ///   not by this field.
    pub completion_time: Option<String>,
    pub extension: String,
    /// Log file version number. Starts at 1 and increments when the log file rolls over
    /// (e.g., reaches size limit) within the same delta commit by the same writer.
    pub version: u32,
    pub write_token: String,
    pub file_metadata: Option<FileMetadata>,
}

const LOG_FILE_PREFIX: char = '.';

impl LogFile {
    /// Whether a file name is a log file's rather than a base file's.
    ///
    /// A log-only write stat names its log file in `path`, where a base file
    /// name would otherwise be expected, so the two have to be told apart
    /// before either is parsed.
    pub fn is_log_file_name(file_name: &str) -> bool {
        file_name.starts_with(LOG_FILE_PREFIX)
    }
}

impl LogFile {
    /// Parse a log file's name into parts.
    ///
    /// File name format:
    ///
    /// ```text
    /// .[File Id]_[Delta Commit Time].[Log File Extension].[Log File Version]_[File Write Token]
    /// ```
    /// TODO support `.cdc` suffix
    fn parse_file_name(file_name: &str) -> Result<(String, String, String, u32, String)> {
        let err_msg = format!("Failed to parse file name '{file_name}' for log file.");

        if !file_name.starts_with(LOG_FILE_PREFIX) {
            return Err(CoreError::FileGroup(err_msg));
        }

        let file_name = &file_name[LOG_FILE_PREFIX.len_utf8()..];

        let (file_id, rest) = file_name
            .split_once('_')
            .ok_or_else(|| CoreError::FileGroup(err_msg.clone()))?;

        let (middle, file_write_token) = rest
            .rsplit_once('_')
            .ok_or_else(|| CoreError::FileGroup(err_msg.clone()))?;

        let parts: Vec<&str> = middle.split('.').collect();
        if parts.len() != 3 {
            return Err(CoreError::FileGroup(err_msg.clone()));
        }

        let delta_commit_time = parts[0];
        let log_file_extension = parts[1];
        let log_file_version_str = parts[2];

        if file_id.is_empty()
            || delta_commit_time.is_empty()
            || log_file_extension.is_empty()
            || log_file_version_str.is_empty()
            || file_write_token.is_empty()
        {
            return Err(CoreError::FileGroup(err_msg.clone()));
        }

        let log_file_version = log_file_version_str
            .parse::<u32>()
            .map_err(|_| CoreError::FileGroup(err_msg.clone()))?;

        Ok((
            file_id.to_string(),
            delta_commit_time.to_string(),
            log_file_extension.to_string(),
            log_file_version,
            file_write_token.to_string(),
        ))
    }

    #[inline]
    pub fn file_name(&self) -> String {
        format!(
            "{prefix}{file_id}_{delta_commit_time}.{extension}.{version}_{write_token}",
            prefix = LOG_FILE_PREFIX,
            file_id = self.file_id,
            delta_commit_time = self.delta_commit_time,
            extension = self.extension,
            version = self.version,
            write_token = self.write_token
        )
    }

    /// Set the completion time from a completion time view.
    ///
    /// Looks up the completion time using this file's `delta_commit_time`
    /// (requested time on v8+) and sets `completion_time` if found.
    ///
    /// For v6 tables, the view returns `None` and this is a no-op.
    /// For v8+ tables, this sets the completion time for completed commits on the active timeline.
    pub fn set_completion_time<V: CompletionTimeView>(&mut self, view: &V) {
        self.completion_time = view
            .get_completion_time(&self.delta_commit_time)
            .map(|s| s.to_string());
    }

    /// Whether the instant in this log file's name lets it be read.
    ///
    /// Below table version 8 that instant is the base instant of the file
    /// slice the file appends to, and a scheduled compaction opens a new
    /// slice, so writes made while it is pending name the compaction. Hudi
    /// admits those (its file-system view is built over
    /// `filterCompletedAndCompactionInstants()`) and merges them into the slice
    /// before the compaction (`fetchMergedFileSlice`), which is where
    /// [`FileGroup::add_log_file`] places them. A failed write among them is
    /// excluded per block by the log scan of file group reader version 2.
    ///
    /// [`FileGroup::add_log_file`]: crate::file_group::FileGroup::add_log_file
    pub(crate) fn is_readable<V: CompletionTimeView>(&self, view: &V) -> bool {
        view.is_committed(&self.delta_commit_time)
            || view.is_pending_compaction(&self.delta_commit_time)
    }
}

impl FromStr for LogFile {
    type Err = CoreError;

    /// Parse a log file name into a [LogFile].
    ///
    /// Note: `completion_time` is set to `None` by default. For v6 tables,
    /// it should remain `None` (v6 does not track completion times). For v8+ tables,
    /// the caller should set it from the timeline.
    fn from_str(file_name: &str) -> Result<Self, Self::Err> {
        let (file_id, delta_commit_time, extension, version, write_token) =
            Self::parse_file_name(file_name)?;
        Ok(LogFile {
            file_id,
            delta_commit_time,
            completion_time: None,
            extension,
            version,
            write_token,
            file_metadata: None,
        })
    }
}

impl TryFrom<FileMetadata> for LogFile {
    type Error = CoreError;

    fn try_from(metadata: FileMetadata) -> Result<Self> {
        let file_name = metadata.name.as_str();
        let (file_id, delta_commit_time, extension, version, write_token) =
            Self::parse_file_name(file_name)?;
        Ok(LogFile {
            file_id,
            delta_commit_time,
            completion_time: None,
            extension,
            version,
            write_token,
            file_metadata: Some(metadata),
        })
    }
}

impl Display for LogFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LogFile: {}", self.file_name())
    }
}

impl PartialEq for LogFile {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for LogFile {}

impl PartialOrd for LogFile {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for LogFile {
    fn cmp(&self, other: &Self) -> Ordering {
        // TODO support `.cdc` suffix
        self.delta_commit_time
            .cmp(&other.delta_commit_time)
            .then_with(|| self.version.cmp(&other.version))
            .then_with(|| self.write_token.cmp(&other.write_token))
            .then_with(|| self.extension.cmp(&other.extension))
            .then_with(|| self.file_id.cmp(&other.file_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_log_file_name_in_formatted_str() {
        let filename = ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.1_0-51-115";
        let log_file = LogFile::from_str(filename).unwrap();
        assert!(format!("{log_file}").contains(filename));
    }

    #[test]
    fn test_valid_filename_parsing() {
        let filename = ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.1_0-51-115";
        let log_file = LogFile::from_str(filename).unwrap();

        assert_eq!(log_file.file_id, "54e9a5e9-ee5d-4ed2-acee-720b5810d380-0");
        assert_eq!(log_file.delta_commit_time, "20250109233025121");
        assert_eq!(log_file.extension, "log");
        assert_eq!(log_file.version, 1);
        assert_eq!(log_file.write_token, "0-51-115");
        // Completion time is None after parsing (set separately from timeline)
        assert_eq!(log_file.completion_time, None);
    }

    #[test]
    fn test_filename_reconstruction() {
        let original = ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.1_0-51-115";
        let log_file = LogFile::from_str(original).unwrap();
        assert_eq!(log_file.file_name(), original);
    }

    #[test]
    fn test_missing_dot_prefix() {
        let filename = "myfile_20250109233025121.log.v1_abc123";
        assert!(matches!(
            LogFile::from_str(filename),
            Err(CoreError::FileGroup(_))
        ));
    }

    #[test]
    fn test_missing_first_underscore() {
        let filename = ".myfile20250109233025121.log.v1_abc123";
        assert!(matches!(
            LogFile::from_str(filename),
            Err(CoreError::FileGroup(_))
        ));
    }

    #[test]
    fn test_missing_last_underscore() {
        let filename = ".myfile_20250109233025121.log.v1abc123";
        assert!(matches!(
            LogFile::from_str(filename),
            Err(CoreError::FileGroup(_))
        ));
    }

    #[test]
    fn test_incorrect_dot_parts() {
        let filename = ".myfile_20250109233025121.log.v1.extra_abc123";
        assert!(matches!(
            LogFile::from_str(filename),
            Err(CoreError::FileGroup(_))
        ));
    }

    #[test]
    fn test_empty_components() {
        let filenames = vec![
            "._20250109233025121.log.v1_abc123",     // empty file_id
            ".myfile_.log.v1_abc123",                // empty timestamp
            ".myfile_20250109233025121..v1_abc123",  // empty extension
            ".myfile_20250109233025121.log._abc123", // empty version
            ".myfile_20250109233025121.log.v1_",     // empty token
        ];

        for filename in filenames {
            assert!(matches!(
                LogFile::from_str(filename),
                Err(CoreError::FileGroup(_))
            ));
        }
    }

    #[test]
    fn test_log_file_ordering_no_completion_time() {
        // Verify delta_commit_time -> version -> write_token ordering and integer version comparison.
        let log1 = LogFile {
            file_id: "ee2ace10-7667-40f5-9848-0a144b5ea064-0".to_string(),
            delta_commit_time: "20250113230302428".to_string(),
            completion_time: None,
            extension: "log".to_string(),
            version: 1,
            write_token: "0-188-387".to_string(),
            file_metadata: None,
        };

        let log2 = LogFile {
            file_id: "ee2ace10-7667-40f5-9848-0a144b5ea064-0".to_string(),
            delta_commit_time: "20250113230302428".to_string(),
            completion_time: None,
            extension: "log".to_string(),
            version: 2,
            write_token: "0-188-387".to_string(),
            file_metadata: None,
        };

        // Different timestamp
        let log3 = LogFile {
            file_id: "ee2ace10-7667-40f5-9848-0a144b5ea064-0".to_string(),
            delta_commit_time: "20250113230424191".to_string(),
            completion_time: None,
            extension: "log".to_string(),
            version: 1,
            write_token: "0-188-387".to_string(),
            file_metadata: None,
        };

        // Same timestamp and version, different write token
        let log4 = LogFile {
            file_id: "ee2ace10-7667-40f5-9848-0a144b5ea064-0".to_string(),
            delta_commit_time: "20250113230302428".to_string(),
            completion_time: None,
            extension: "log".to_string(),
            version: 1,
            write_token: "1-188-387".to_string(),
            file_metadata: None,
        };

        // Test ordering by timestamp, then version, then write_token
        assert!(log1 < log2, "version ordering failed");
        assert!(log1 < log3, "timestamp ordering failed");
        assert!(log2 < log3, "timestamp ordering failed");
        assert!(log1 < log4, "write token ordering failed");

        // Test sorting
        let mut logs = vec![log3.clone(), log4.clone(), log1.clone(), log2.clone()];
        logs.sort();
        assert_eq!(logs, vec![log1, log4, log2, log3]);

        // Test version 10 > version 2 (integer ordering, not string ordering)
        let log_v2 = LogFile {
            file_id: "file-0".to_string(),
            delta_commit_time: "20250113230302428".to_string(),
            completion_time: None,
            extension: "log".to_string(),
            version: 2,
            write_token: "0-188-387".to_string(),
            file_metadata: None,
        };

        let log_v10 = LogFile {
            file_id: "file-0".to_string(),
            delta_commit_time: "20250113230302428".to_string(),
            completion_time: None,
            extension: "log".to_string(),
            version: 10,
            write_token: "0-188-387".to_string(),
            file_metadata: None,
        };

        assert!(
            log_v2 < log_v10,
            "version 2 should be less than version 10 (integer ordering)"
        );
    }

    #[test]
    fn test_log_file_ordering_ignores_completion_time() {
        // Archived deltacommit log (no completion time on active timeline,
        // earliest requested time)
        let archived = LogFile {
            file_id: "file-0".to_string(),
            delta_commit_time: "20250113230300000".to_string(),
            completion_time: None,
            extension: "log".to_string(),
            version: 1,
            write_token: "0-188-387".to_string(),
            file_metadata: None,
        };

        // Active log with earlier requested time but later completion time
        let active_earlier_request = LogFile {
            file_id: "file-0".to_string(),
            delta_commit_time: "20250113230301000".to_string(),
            completion_time: Some("20250113230320000".to_string()),
            extension: "log".to_string(),
            version: 1,
            write_token: "0-188-387".to_string(),
            file_metadata: None,
        };

        // Active log with later requested time but earlier completion time
        let active_later_request = LogFile {
            file_id: "file-0".to_string(),
            delta_commit_time: "20250113230302428".to_string(),
            completion_time: Some("20250113230310000".to_string()),
            extension: "log".to_string(),
            version: 1,
            write_token: "0-188-387".to_string(),
            file_metadata: None,
        };

        assert!(archived < active_earlier_request);
        assert!(archived < active_later_request);
        assert!(active_earlier_request < active_later_request);

        let mut logs = vec![
            active_later_request.clone(),
            archived.clone(),
            active_earlier_request.clone(),
        ];
        logs.sort();
        assert_eq!(
            logs,
            vec![
                archived.clone(),
                active_earlier_request.clone(),
                active_later_request.clone(),
            ]
        );

        let set: std::collections::BTreeSet<LogFile> =
            [active_later_request, archived, active_earlier_request]
                .into_iter()
                .collect();
        assert_eq!(set.into_iter().collect::<Vec<_>>(), logs);
    }

    #[test]
    fn test_log_file_ord_eq_consistency_and_total_order() {
        let base = LogFile {
            file_id: "file-0".to_string(),
            delta_commit_time: "20250113230300000".to_string(),
            completion_time: None,
            extension: "log".to_string(),
            version: 1,
            write_token: "0-188-387".to_string(),
            file_metadata: None,
        };
        let same_with_completion = LogFile {
            completion_time: Some("20250113230310000".to_string()),
            ..base.clone()
        };
        assert_eq!(base, same_with_completion);
        assert_eq!(base.cmp(&same_with_completion), Ordering::Equal);
        let mut set = std::collections::BTreeSet::from([base.clone()]);
        assert!(set.contains(&same_with_completion));
        assert!(!set.insert(same_with_completion.clone()));

        let diff_file_id = LogFile {
            file_id: "file-1".to_string(),
            ..base.clone()
        };
        let diff_extension = LogFile {
            extension: "log2".to_string(),
            ..base.clone()
        };
        let diff_token = LogFile {
            write_token: "1-188-387".to_string(),
            ..base.clone()
        };
        let diff_version = LogFile {
            version: 2,
            ..base.clone()
        };
        let diff_delta_commit_time = LogFile {
            delta_commit_time: "20250113230301000".to_string(),
            completion_time: Some("20250113230305000".to_string()),
            ..base.clone()
        };

        assert!(base < diff_file_id);
        assert!(base < diff_extension);
        assert!(diff_file_id < diff_extension);
        assert!(diff_extension < diff_token);
        assert!(diff_token < diff_version);
        assert!(diff_version < diff_delta_commit_time);

        let samples = [
            base,
            same_with_completion,
            diff_file_id,
            diff_extension,
            diff_token,
            diff_version,
            diff_delta_commit_time,
        ];
        let deduped: std::collections::BTreeSet<LogFile> = samples.iter().cloned().collect();
        assert_eq!(deduped.len(), 6);

        for a in &samples {
            assert_eq!(a.cmp(a), Ordering::Equal);
            for b in &samples {
                assert_eq!(a == b, a.file_name() == b.file_name());
                assert_eq!(a == b, a.cmp(b) == Ordering::Equal);
                assert_eq!(a.cmp(b), b.cmp(a).reverse());
                for c in &samples {
                    if a <= b && b <= c {
                        assert!(a <= c);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod memory_bench;
