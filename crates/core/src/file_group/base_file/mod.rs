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
pub mod hfile;
#[cfg(feature = "lance")]
pub mod lance;
#[cfg(feature = "lance")]
mod lance_object_store;
pub mod parquet;
pub mod reader;

use crate::Result;
use crate::error::CoreError;
use crate::storage::file_metadata::FileMetadata;
use crate::timeline::completion_time::CompletionTimeView;
use crate::timeline::instant::METADATA_BOOTSTRAP_INSTANT_TS;
use std::fmt::Display;
use std::str::FromStr;

/// Hudi Base file, part of a [FileSlice](crate::file_group::file_slice::FileSlice).
#[derive(Clone, Debug)]
pub struct BaseFile {
    /// The id of the enclosing [FileGroup](crate::file_group::FileGroup).
    pub file_id: String,

    /// Monotonically increasing token for every attempt to write the [BaseFile].
    pub write_token: String,

    /// The instant time of the commit in the Timeline that created the [BaseFile].
    ///
    /// For v6 tables: This is the commit's instant time (v6 does not track completion time separately).
    /// For v8+ tables: This is the commit's requested time.
    pub commit_time: String,

    /// The completion time of the commit that created this [BaseFile].
    ///
    /// For v6 tables: This is always `None` (v6 does not track completion time).
    /// For v8+ tables: Set from the active timeline when the commit has completed.
    ///   `None` means the active timeline has no completion time for the commit: it is
    ///   pending, or it has been archived. Files from archived commits are readable, so
    ///   whether this file may be read is decided by [`CompletionTimeView::is_committed`],
    ///   not by this field.
    pub completion_time: Option<String>,

    /// File extension that matches to [crate::config::table::HudiTableConfig::BaseFileFormat].
    ///
    /// See also [crate::config::table::BaseFileFormatValue].
    pub extension: String,

    /// The metadata about the file.
    pub file_metadata: Option<FileMetadata>,
}

impl BaseFile {
    /// Parse a base file's name into parts.
    ///
    /// File name format:
    ///
    /// ```text
    /// [File Id]_[File Write Token]_[Commit Time].[File Extension]
    /// ```
    fn parse_file_name(file_name: &str) -> Result<(String, String, String, String)> {
        let err_msg = format!("Failed to parse file name '{file_name}' for base file.");
        let (stem, extension) = file_name
            .rsplit_once('.')
            .ok_or_else(|| CoreError::FileGroup(err_msg.clone()))?;
        let parts: Vec<&str> = stem.split('_').collect();
        let file_id = parts
            .first()
            .ok_or_else(|| CoreError::FileGroup(err_msg.clone()))?
            .to_string();
        let write_token = parts
            .get(1)
            .ok_or_else(|| CoreError::FileGroup(err_msg.clone()))?
            .to_string();
        let commit_time = parts
            .get(2)
            .ok_or_else(|| CoreError::FileGroup(err_msg.clone()))?
            .to_string();
        Ok((file_id, write_token, commit_time, extension.to_string()))
    }

    #[inline]
    pub fn file_name(&self) -> String {
        format!(
            "{file_id}_{write_token}_{commit_time}.{extension}",
            file_id = self.file_id,
            write_token = self.write_token,
            commit_time = self.commit_time,
            extension = self.extension,
        )
    }

    /// Whether this file carries the METADATA_ONLY bootstrap instant, which
    /// marks a skeleton holding only the meta fields
    /// (`AbstractTableFileSystemView#addBootstrapBaseFileIfPresent`).
    /// `table::is_bootstrap_skeleton` also requires the table to be
    /// bootstrapped.
    pub fn is_metadata_bootstrap_skeleton(&self) -> bool {
        self.commit_time == METADATA_BOOTSTRAP_INSTANT_TS
    }

    /// Set the completion time from a completion time view.
    ///
    /// Looks up the completion time using this file's `commit_time`
    /// (requested time) and sets `completion_time` if found.
    ///
    /// For v6 tables, the view returns `None` and this is a no-op.
    /// For v8+ tables, this sets the completion time for completed commits.
    pub fn set_completion_time<V: CompletionTimeView>(&mut self, view: &V) {
        self.completion_time = view
            .get_completion_time(&self.commit_time)
            .map(|s| s.to_string());
    }
}

impl Display for BaseFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "BaseFile: {}", self.file_name())
    }
}

impl PartialEq for BaseFile {
    fn eq(&self, other: &Self) -> bool {
        self.file_name() == other.file_name()
    }
}

impl Eq for BaseFile {}

impl FromStr for BaseFile {
    type Err = CoreError;

    fn from_str(file_name: &str) -> Result<Self, Self::Err> {
        let (file_id, write_token, commit_time, extension) = Self::parse_file_name(file_name)?;
        Ok(Self {
            file_id,
            write_token,
            commit_time,
            completion_time: None,
            extension,
            file_metadata: None,
        })
    }
}

impl TryFrom<FileMetadata> for BaseFile {
    type Error = CoreError;

    fn try_from(metadata: FileMetadata) -> Result<Self> {
        let file_name = metadata.name.as_str();
        let (file_id, write_token, commit_time, extension) = Self::parse_file_name(file_name)?;
        Ok(Self {
            file_id,
            write_token,
            commit_time,
            completion_time: None,
            extension,
            file_metadata: Some(metadata),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_base_file_from_file_name() {
        let file_name = "5a226868-2934-4f84-a16f-55124630c68d-0_0-7-24_20240402144910683.parquet";
        let base_file = BaseFile::from_str(file_name).unwrap();
        assert_eq!(base_file.file_id, "5a226868-2934-4f84-a16f-55124630c68d-0");
        assert_eq!(base_file.commit_time, "20240402144910683");
        assert!(base_file.file_metadata.is_none());
    }

    #[test]
    fn test_create_base_file_from_metadata() {
        let metadata = FileMetadata::new(
            "5a226868-2934-4f84-a16f-55124630c68d-0_0-7-24_20240402144910683.parquet",
            1024,
        );
        let base_file = BaseFile::try_from(metadata).unwrap();
        assert_eq!(base_file.file_id, "5a226868-2934-4f84-a16f-55124630c68d-0");
        assert_eq!(base_file.commit_time, "20240402144910683");
        let file_metadata = base_file.file_metadata.unwrap();
        assert_eq!(file_metadata.size, 1024);
        assert_eq!(file_metadata.byte_size, 0);
        assert_eq!(file_metadata.num_records, 0);
    }

    #[test]
    fn only_a_metadata_bootstrap_base_file_is_a_skeleton() {
        let skeleton = |instant: &str| {
            BaseFile::from_str(&format!("f0-0_0-3-5_{instant}.parquet"))
                .unwrap()
                .is_metadata_bootstrap_skeleton()
        };
        assert!(skeleton("00000000000001"));
        // FULL_RECORD bootstrap files carry whole records.
        assert!(!skeleton("00000000000002"));
        assert!(!skeleton("20240402144910683"));
    }

    #[test]
    fn create_a_base_file_returns_error() {
        let result = BaseFile::from_str("no_file_extension");
        assert!(matches!(result.unwrap_err(), CoreError::FileGroup(_)));

        let result = BaseFile::from_str(".parquet");
        assert!(matches!(result.unwrap_err(), CoreError::FileGroup(_)));

        let metadata = FileMetadata::new("no-valid-delimiter.parquet", 1024);
        let result = BaseFile::try_from(metadata);
        assert!(matches!(result.unwrap_err(), CoreError::FileGroup(_)));
    }

    /// Regression test: `BaseFile`'s `Display` stays exercised.
    ///
    /// It renders the file name a reader would see in a log line or an error,
    /// so it is the string a person debugging a slice reads first. Nothing else
    /// in the crate formats a `BaseFile` today, which is how it quietly stopped
    /// being covered.
    #[test]
    fn test_base_file_display_renders_the_file_name() {
        let name = "5a226b7a-1a4d-4b4c-8b3e-3d2e1f0a9c8b-0_1-2-3_20240101120000000.parquet";
        let base_file = BaseFile::from_str(name).unwrap();

        assert_eq!(format!("{base_file}"), format!("BaseFile: {name}"));
    }
}
