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
//! [`FileSlice`], the unit a file group reader reads.

use crate::Result;
use crate::error::CoreError;
use crate::file_group::base_file::BaseFile;
use crate::file_group::log_file::LogFile;
use crate::statistics::StatisticsContainer;
use crate::storage::util::join_path_segments;
use std::collections::BTreeSet;
use std::fmt::Display;
use std::str::FromStr;

/// Table-relative paths in a caller-selected file slice.
#[derive(Clone, Debug, Default)]
pub struct FileSlicePaths {
    /// The base file, when the slice has one.
    pub base_file: Option<String>,
    /// Delta logs in Hudi file-slice scan order.
    pub log_files: Vec<String>,
}

impl FileSlicePaths {
    pub(crate) fn base_path(&self) -> &str {
        self.base_file.as_deref().unwrap_or_default()
    }
}

/// Within a [crate::file_group::FileGroup],
/// a [FileSlice] is a logical group of [BaseFile] and [LogFile]s.
#[derive(Clone, Debug)]
pub struct FileSlice {
    /// The base file, when the slice has one.
    ///
    /// A slice written by inserts that went straight to log files has none —
    /// Flink ingestion, a bucket index's first write to a bucket, and any
    /// merge-on-read file group before its first compaction all produce these.
    pub base_file: Option<BaseFile>,
    /// The enclosing file group's id.
    ///
    /// Held here rather than read out of the base file, which a log-only slice
    /// does not have.
    file_id: String,
    /// The base instant time of this slice: its base file's commit time, or —
    /// with no base file — the earliest log file's own instant.
    base_instant_time: String,
    /// The log files that apply on top of the base file, in [`LogFile`] order.
    pub log_files: BTreeSet<LogFile>,
    /// The partition path relative to the table base, empty for an unpartitioned table.
    pub partition_path: String,
    /// Column statistics from the base file's Parquet footer.
    ///
    /// Populated when data-column filters trigger footer-based pruning
    /// on COW tables or MOR read-optimized mode. `None` otherwise.
    pub base_file_column_stats: Option<StatisticsContainer>,
}

impl Display for FileSlice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "FileSlice {{ base_file: {:?}, log_files: {:?}, partition_path: {} }}",
            self.base_file, self.log_files, self.partition_path
        )
    }
}

impl PartialEq for FileSlice {
    fn eq(&self, other: &Self) -> bool {
        self.base_file == other.base_file
            && self.partition_path == other.partition_path
            && self.file_id == other.file_id
            && self.base_instant_time == other.base_instant_time
    }
}

impl Eq for FileSlice {}

impl FileSlice {
    /// A slice with `base_file` and no log files, taking its file id and base instant time from
    /// the base file.
    pub fn new(base_file: BaseFile, partition_path: String) -> Self {
        Self {
            file_id: base_file.file_id.clone(),
            base_instant_time: base_file.commit_time.clone(),
            base_file: Some(base_file),
            log_files: BTreeSet::new(),
            partition_path,
            base_file_column_stats: None,
        }
    }

    /// A slice whose records live entirely in log files.
    pub fn new_log_only(
        file_id: String,
        base_instant_time: String,
        partition_path: String,
    ) -> Self {
        Self {
            base_file: None,
            file_id,
            base_instant_time,
            log_files: BTreeSet::new(),
            partition_path,
            base_file_column_stats: None,
        }
    }

    /// A slice from the names of its files within `partition_path`, with no base file when
    /// `base_file_name` is empty. A slice with no base file takes its file id and base instant
    /// time from its earliest log file.
    ///
    /// # Errors
    ///
    /// Returns an error when a name does not parse, when a log file belongs to another file
    /// group, or when there is neither a base file nor a log file.
    pub fn from_file_names<I, S>(
        partition_path: &str,
        base_file_name: &str,
        log_file_names: I,
    ) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let log_files = log_file_names
            .into_iter()
            .map(|name| LogFile::from_str(name.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        let mut slice = if base_file_name.is_empty() {
            let earliest = log_files
                .iter()
                .min_by(|a, b| a.delta_commit_time.cmp(&b.delta_commit_time))
                .ok_or_else(|| {
                    CoreError::FileGroup(format!(
                        "A file slice in partition '{partition_path}' needs a base file or a log file"
                    ))
                })?;
            Self::new_log_only(
                earliest.file_id.clone(),
                earliest.delta_commit_time.clone(),
                partition_path.to_string(),
            )
        } else {
            Self::new(
                BaseFile::from_str(base_file_name)?,
                partition_path.to_string(),
            )
        };
        for log_file in log_files {
            if log_file.file_id != slice.file_id {
                return Err(CoreError::FileGroup(format!(
                    "Log file ID '{}' does not match file slice ID '{}'",
                    log_file.file_id, slice.file_id
                )));
            }
            slice.log_files.insert(log_file);
        }
        Ok(slice)
    }

    /// Whether the slice has any log files.
    #[inline]
    pub fn has_log_file(&self) -> bool {
        !self.log_files.is_empty()
    }

    /// Adds the log files of `other`, which must be the same slice.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::FileGroup`] when `other` differs in base file, partition path, file
    /// id, or base instant time.
    pub fn merge(&mut self, other: &FileSlice) -> Result<()> {
        if self != other {
            return Err(CoreError::FileGroup(format!(
                "Cannot merge different file slices: {self} and {other}"
            )));
        }
        self.log_files.extend(other.log_files.iter().cloned());

        Ok(())
    }

    fn relative_path_for_file(&self, file_name: &str) -> Result<String> {
        Ok(join_path_segments(self.partition_path.as_str(), file_name))
    }

    /// Returns the relative path of the [BaseFile] in the [FileSlice].
    pub fn base_file_relative_path(&self) -> Result<Option<String>> {
        let Some(base_file) = &self.base_file else {
            return Ok(None);
        };
        self.relative_path_for_file(&base_file.file_name())
            .map(Some)
    }

    /// Returns the relative path of the given [LogFile] in the [FileSlice].
    pub fn log_file_relative_path(&self, log_file: &LogFile) -> Result<String> {
        let file_name = &log_file.file_name();
        self.relative_path_for_file(file_name)
    }

    /// Returns the enclosing [FileGroup](crate::file_group::FileGroup)'s id.
    #[inline]
    pub fn file_id(&self) -> &str {
        &self.file_id
    }

    /// Returns the base instant time of the [FileSlice], the instant that created it.
    ///
    /// This is also an instant time stored in the [Timeline](crate::timeline::Timeline).
    /// The name follows Java's `FileSlice#getBaseInstantTime`.
    #[inline]
    pub fn base_instant_time(&self) -> &str {
        &self.base_instant_time
    }

    /// Returns the base instant time of the [FileSlice].
    #[deprecated(since = "0.8.0", note = "use `base_instant_time` instead")]
    #[inline]
    pub fn creation_instant_time(&self) -> &str {
        self.base_instant_time()
    }

    /// Total on-disk size of the file slice (base file + all log files), in bytes.
    ///
    /// Use this for I/O cost estimation and split sizing (e.g., balancing
    /// parallel read splits by storage volume). For estimated in-memory size
    /// and record count for query planning, use [`Table::compute_table_stats`](crate::table::Table::compute_table_stats)
    /// instead — it returns values derived from the base file only.
    ///
    /// Files whose `file_metadata` is `None` contribute 0 to the sum.
    #[inline]
    pub fn total_size_bytes(&self) -> u64 {
        let base = self
            .base_file
            .as_ref()
            .and_then(|f| f.file_metadata.as_ref())
            .map(|m| m.size)
            .unwrap_or(0);
        let logs: u64 = self
            .log_files
            .iter()
            .filter_map(|lf| lf.file_metadata.as_ref().map(|m| m.size))
            .sum();
        base + logs
    }

    /// Total bytes of this slice's log files, or `None` when any of them has no
    /// recorded size.
    ///
    /// Distinct from [`Self::total_size_bytes`], which counts an unmeasured file
    /// as zero. That is the right answer for a statistic and the wrong one for a
    /// memory estimate: a slice whose logs were never listed would look free and
    /// be admitted most freely, exactly when least is known about it. Callers
    /// sizing a read against a budget need the difference between "no log bytes"
    /// and "unknown log bytes", so this reports it.
    #[inline]
    pub fn log_size_bytes(&self) -> Option<u64> {
        self.log_files.iter().try_fold(0u64, |acc, lf| {
            lf.file_metadata.as_ref().map(|m| acc + m.size)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::file_metadata::FileMetadata;
    use crate::table::partition::EMPTY_PARTITION_PATH;

    #[test]
    #[expect(deprecated)]
    fn test_creation_instant_time_deprecated_alias_returns_base_instant_time() -> Result<()> {
        let base = BaseFile::from_str(
            "54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_0-7-24_20250109233025121.parquet",
        )?;
        let slice = FileSlice::new(base, EMPTY_PARTITION_PATH.to_string());
        assert_eq!(slice.base_instant_time(), "20250109233025121");
        assert_eq!(slice.creation_instant_time(), slice.base_instant_time());
        Ok(())
    }

    #[test]
    fn test_file_slices_merge() -> Result<()> {
        let base = BaseFile::from_str(
            "54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_0-7-24_20250109233025121.parquet",
        )?;
        let mut log_set1 = BTreeSet::new();
        log_set1.insert(LogFile::from_str(
            ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.4_0-51-115",
        )?);
        log_set1.insert(LogFile::from_str(
            ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.2_0-51-115",
        )?);

        let mut log_set2 = BTreeSet::new();
        log_set2.insert(LogFile::from_str(
            ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.3_0-51-115",
        )?);
        log_set2.insert(LogFile::from_str(
            ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.1_0-51-115",
        )?);
        log_set1.insert(LogFile::from_str(
            ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.2_0-51-115",
        )?);

        let mut slice1 = FileSlice::new(base.clone(), EMPTY_PARTITION_PATH.to_string());
        slice1.log_files = log_set1;

        let mut slice2 = FileSlice::new(base, EMPTY_PARTITION_PATH.to_string());
        slice2.log_files = log_set2;

        slice1.merge(&slice2)?;

        // Verify merged result
        assert_eq!(slice1.log_files.len(), 4);
        let log_file_names = slice1
            .log_files
            .iter()
            .map(|log| log.file_name())
            .collect::<Vec<String>>();
        assert_eq!(
            log_file_names.as_slice(),
            &[
                ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.1_0-51-115",
                ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.2_0-51-115",
                ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.3_0-51-115",
                ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.4_0-51-115",
            ]
        );

        Ok(())
    }

    #[test]
    fn test_merge_different_base_files() -> Result<()> {
        let mut slice1 = FileSlice::new(
            BaseFile::from_str(
                "54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_0-7-24_20250109233025121.parquet",
            )?,
            EMPTY_PARTITION_PATH.to_string(),
        );

        let slice2 = FileSlice::new(
            BaseFile::from_str(
                "54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_1-19-51_20250109233025121.parquet",
            )?,
            EMPTY_PARTITION_PATH.to_string(),
        );

        // Should return error for different base files
        assert!(slice1.merge(&slice2).is_err());

        Ok(())
    }

    #[test]
    fn test_merge_different_partition_paths() -> Result<()> {
        let base = BaseFile::from_str(
            "54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_1-19-51_20250109233025121.parquet",
        )?;
        let mut slice1 = FileSlice::new(base.clone(), "path/to/partition1".to_string());
        slice1.log_files = BTreeSet::new();

        let mut slice2 = FileSlice::new(base, "path/to/partition2".to_string());
        slice2.log_files = BTreeSet::new();

        // Should return error for different partition paths
        assert!(slice1.merge(&slice2).is_err());

        Ok(())
    }

    fn make_base_file_with_metadata(size: u64) -> BaseFile {
        let mut bf = BaseFile::from_str(
            "54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_0-7-24_20250109233025121.parquet",
        )
        .unwrap();
        bf.file_metadata = Some(FileMetadata::new("base.parquet", size));
        bf
    }

    fn make_log_file_with_metadata(version: u32, size: Option<u64>) -> LogFile {
        let name = format!(
            ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.{version}_0-51-115"
        );
        let mut lf = LogFile::from_str(&name).unwrap();
        lf.file_metadata = size.map(|s| FileMetadata::new(&name, s));
        lf
    }

    #[test]
    fn test_total_size_bytes_base_only() {
        let mut slice = FileSlice::new(
            make_base_file_with_metadata(1000),
            EMPTY_PARTITION_PATH.to_string(),
        );
        slice.log_files = BTreeSet::new();
        assert_eq!(slice.total_size_bytes(), 1000);
    }

    #[test]
    fn test_total_size_bytes_with_log_files() {
        let mut logs = BTreeSet::new();
        logs.insert(make_log_file_with_metadata(1, Some(200)));
        logs.insert(make_log_file_with_metadata(2, Some(300)));
        let mut slice = FileSlice::new(
            make_base_file_with_metadata(1000),
            EMPTY_PARTITION_PATH.to_string(),
        );
        slice.log_files = logs;
        assert_eq!(slice.total_size_bytes(), 1500);
    }

    #[test]
    fn test_total_size_bytes_mixed_metadata() {
        let mut logs = BTreeSet::new();
        logs.insert(make_log_file_with_metadata(1, Some(200)));
        logs.insert(make_log_file_with_metadata(2, None));
        let mut slice = FileSlice::new(
            make_base_file_with_metadata(1000),
            EMPTY_PARTITION_PATH.to_string(),
        );
        slice.log_files = logs;
        assert_eq!(slice.total_size_bytes(), 1200);
    }

    #[test]
    fn test_total_size_bytes_no_metadata() {
        let mut logs = BTreeSet::new();
        logs.insert(make_log_file_with_metadata(1, None));
        let mut bf = BaseFile::from_str(
            "54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_0-7-24_20250109233025121.parquet",
        )
        .unwrap();
        bf.file_metadata = None;
        let mut slice = FileSlice::new(bf, EMPTY_PARTITION_PATH.to_string());
        slice.log_files = logs;
        assert_eq!(slice.total_size_bytes(), 0);
    }

    #[test]
    fn test_from_file_names_without_base_file_is_log_only() -> Result<()> {
        let fg = "7787bafe-f674-4382-85f7-a94177194136-0";
        let logs = [
            format!(".{fg}_20260409030527298.log.1_0-116-202"),
            format!(".{fg}_20260409030525348.log.1_0-102-176"),
        ];
        for partition in ["", "city=sf"] {
            let slice = FileSlice::from_file_names(partition, "", &logs)?;
            assert!(slice.base_file.is_none());
            assert_eq!(slice.base_file_relative_path()?, None);
            assert_eq!(slice.file_id(), fg);
            assert_eq!(slice.base_instant_time(), "20260409030525348");
            let paths = slice
                .log_files
                .iter()
                .map(|l| slice.log_file_relative_path(l))
                .collect::<Result<Vec<_>>>()?;
            let expected: Vec<String> = [&logs[1], &logs[0]]
                .iter()
                .map(|name| join_path_segments(partition, name))
                .collect();
            assert_eq!(paths, expected);
        }
        Ok(())
    }

    /// A log file requested before the base file's commit still belongs to the slice it is
    /// named in, as one written while that commit's compaction was pending does.
    #[test]
    fn test_from_file_names_keeps_every_log_with_the_base_file() -> Result<()> {
        let fg = "54e9a5e9-ee5d-4ed2-acee-720b5810d380-0";
        let base = format!("{fg}_0-7-24_20250109233025121.parquet");
        let logs = [
            format!(".{fg}_20250109233025000.log.1_0-51-115"),
            format!(".{fg}_20250109233026000.log.1_0-51-115"),
        ];
        let slice = FileSlice::from_file_names("p=1", &base, &logs)?;
        assert_eq!(
            slice.base_file_relative_path()?,
            Some(format!("p=1/{base}"))
        );
        assert_eq!(slice.base_instant_time(), "20250109233025121");
        assert_eq!(slice.log_files.len(), 2);
        Ok(())
    }

    #[test]
    fn test_from_file_names_rejects_unusable_names() {
        let fg = "54e9a5e9-ee5d-4ed2-acee-720b5810d380-0";
        let base = format!("{fg}_0-7-24_20250109233025121.parquet");
        let other_log = ".11111111-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.1_0-51-115";
        let cases: [(&str, Vec<&str>, &str); 4] = [
            ("", vec![], "needs a base file or a log file"),
            (&base, vec![other_log], "does not match file slice ID"),
            ("not-a-base-file", vec![], "not-a-base-file"),
            (&base, vec!["not-a-log-file"], "not-a-log-file"),
        ];
        for (base_file_name, logs, message) in cases {
            let err = FileSlice::from_file_names("p=1", base_file_name, logs).unwrap_err();
            assert!(
                err.to_string().contains(message),
                "expected '{message}' in: {err}"
            );
        }
    }
}
