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
//! This module is for File Group related models and APIs.
//!
//! A set of data/base files + set of log files, that make up a unit for all operations.

pub mod admission;
pub mod base_file;
pub mod builder;
#[warn(missing_docs)]
pub mod file_slice;
pub(crate) mod incremental;
pub mod log_file;
pub(crate) mod pushdown;
#[warn(missing_docs)]
pub mod reader;
pub(crate) mod reader_v2;
pub mod record_batches;

use crate::Result;
use crate::error::CoreError;
use crate::file_group::base_file::BaseFile;
use crate::file_group::log_file::LogFile;
use file_slice::FileSlice;
use std::collections::BTreeMap;
use std::fmt;
use std::fmt::Formatter;
use std::hash::{Hash, Hasher};
use std::ops::Bound;
use std::str::FromStr;

/// A [FileGroup] contains multiple [FileSlice]s within a partition,
/// and it can be uniquely identified by `file_id` across the table.
///
/// The [FileSlice]s are keyed by `commit_time` (request/base instant time).
/// This is consistent for both v6 and v8+ tables.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct FileGroup {
    pub file_id: String,
    pub partition_path: String,
    pub file_slices: BTreeMap<String, FileSlice>,
    /// The instant of the scheduled, not yet completed compaction whose plan
    /// names this file group.
    ///
    /// Set by [`Table::get_file_groups`](crate::table::Table::get_file_groups)
    /// and [`Table::get_file_group`](crate::table::Table::get_file_group);
    /// `None` on file groups from other calls, which do not read the plans.
    pub pending_compaction_instant: Option<String>,
    /// The instant of the scheduled, not yet completed clustering whose plan
    /// names this file group, set by the same calls as
    /// [`Self::pending_compaction_instant`].
    pub pending_clustering_instant: Option<String>,
    /// The instant of the completed replace commit, a clustering or an insert
    /// overwrite, that replaced this file group, whose files stay on storage
    /// until the cleaner deletes them. Set by the same calls as
    /// [`Self::pending_compaction_instant`].
    pub replaced_instant: Option<String>,
}

impl PartialEq for FileGroup {
    fn eq(&self, other: &Self) -> bool {
        self.file_id == other.file_id && self.partition_path == other.partition_path
    }
}

impl Eq for FileGroup {}

impl Hash for FileGroup {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.file_id.hash(state);
        self.partition_path.hash(state);
    }
}

impl fmt::Display for FileGroup {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "File Group: partition={}, id={}",
            self.partition_path, self.file_id
        )
    }
}

impl FileGroup {
    /// Create a new [FileGroup] with the given `file_id` and `partition_path` with no [FileSlice]s.
    pub fn new(file_id: String, partition_path: String) -> Self {
        Self {
            file_id,
            partition_path,
            file_slices: BTreeMap::new(),
            pending_compaction_instant: None,
            pending_clustering_instant: None,
            replaced_instant: None,
        }
    }

    /// Create a new [FileGroup] with a [BaseFile]'s file name.
    pub fn new_with_base_file_name(file_name: &str, partition_path: &str) -> Result<Self> {
        let base_file = BaseFile::from_str(file_name)?;
        let file_id = base_file.file_id.clone();
        let mut file_group = Self::new(file_id, partition_path.to_string());
        file_group.add_base_file(base_file)?;
        Ok(file_group)
    }

    /// Merge another file group into this one.
    ///
    /// The file slices are merged by their keys (commit_time / base instant time).
    /// A pending or replaced flag this file group does not carry is taken from
    /// `other`.
    pub fn merge(&mut self, other: &FileGroup) -> Result<()> {
        if self != other {
            return Err(CoreError::FileGroup(format!(
                "Cannot merge different file groups: {self} and {other}",
            )));
        }

        for (key, other_file_slice) in other.file_slices.iter() {
            if let Some(existing_file_slice) = self.file_slices.get_mut(key) {
                existing_file_slice.merge(other_file_slice)?;
            } else {
                self.file_slices
                    .insert(key.clone(), other_file_slice.clone());
            }
        }
        for (flag, other_flag) in [
            (
                &mut self.pending_compaction_instant,
                &other.pending_compaction_instant,
            ),
            (
                &mut self.pending_clustering_instant,
                &other.pending_clustering_instant,
            ),
            (&mut self.replaced_instant, &other.replaced_instant),
        ] {
            if flag.is_none() {
                flag.clone_from(other_flag);
            }
        }

        Ok(())
    }

    /// Add a [BaseFile] based on the file name to the corresponding [FileSlice] in the [FileGroup].
    pub fn add_base_file_from_name(&mut self, file_name: &str) -> Result<&Self> {
        let base_file = BaseFile::from_str(file_name)?;
        self.add_base_file(base_file)
    }

    /// Add a [BaseFile] to the corresponding [FileSlice] in the [FileGroup].
    ///
    /// The file slice is keyed by `commit_time` (request/base instant time).
    /// This is consistent for both v6 and v8+ tables.
    pub fn add_base_file(&mut self, base_file: BaseFile) -> Result<&Self> {
        // Validate file_id matches
        if base_file.file_id != self.file_id {
            return Err(CoreError::FileGroup(format!(
                "Base file ID '{}' does not match File Group ID '{}'",
                base_file.file_id, self.file_id
            )));
        }

        let key = base_file.commit_time.clone();

        if self.file_slices.contains_key(&key) {
            Err(CoreError::FileGroup(format!(
                "Timestamp {} is already present in File Group {}",
                key, self.file_id
            )))
        } else {
            self.file_slices
                .insert(key, FileSlice::new(base_file, self.partition_path.clone()));
            Ok(self)
        }
    }

    /// Add multiple [BaseFile]s to the corresponding [FileSlice]s in the [FileGroup].
    pub fn add_base_files<I>(&mut self, base_files: I) -> Result<&Self>
    where
        I: IntoIterator<Item = BaseFile>,
    {
        for base_file in base_files {
            self.add_base_file(base_file)?;
        }
        Ok(self)
    }

    /// Add a [LogFile] based on the file name to the corresponding [FileSlice] in the [FileGroup].
    pub fn add_log_file_from_name(&mut self, file_name: &str) -> Result<&Self> {
        let log_file = LogFile::from_str(file_name)?;
        self.add_log_file(log_file)
    }

    /// Add multiple [LogFile]s based on the file names to the corresponding [FileSlice]s in the
    /// [FileGroup].
    ///
    /// Parses every name first and places them through [`Self::add_log_files`],
    /// so callers handing over names in listing order get the same ordering
    /// guarantee — see that method for why placement depends on it.
    pub fn add_log_files_from_names<I, S>(&mut self, log_file_names: I) -> Result<&Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let log_files = log_file_names
            .into_iter()
            .map(|name| LogFile::from_str(name.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        self.add_log_files(log_files)
    }

    /// Add a [LogFile] to the corresponding [FileSlice] in the [FileGroup].
    ///
    /// File slices are keyed by `commit_time` (request/base instant time).
    /// The log file association logic:
    ///
    /// - **With completion_time (v8+ tables)**: Find the file slice with the largest
    ///   `commit_time` (base instant time) that is <= log's `completion_time`.
    ///
    /// - **Without completion_time (v6 tables)**: Use exact matching or range lookup
    ///   based on log timestamp.
    ///
    /// A log file with no base file to attach to starts (or extends) a log-only
    /// file slice keyed by the log's own instant (see [`FileSlice::new_log_only`]).
    pub fn add_log_file(&mut self, log_file: LogFile) -> Result<&Self> {
        // Validate file_id matches
        if log_file.file_id != self.file_id {
            return Err(CoreError::FileGroup(format!(
                "Log file ID '{}' does not match File Group ID '{}'",
                log_file.file_id, self.file_id
            )));
        }

        // If log file has completion_time, use completion-time-based association
        // File slices are keyed by commit_time (base instant time)
        // Find the largest base instant time <= log's completion time
        if let Some(log_completion_time) = &log_file.completion_time {
            // Find file slice with largest base instant time
            // (commit_time) <= log's completion time
            if let Some((_, file_slice)) = self
                .file_slices
                .range_mut(..=log_completion_time.clone())
                .next_back()
            {
                file_slice.log_files.insert(log_file);
                return Ok(self);
            }

            // Nothing to attach to: the slice this log file belongs to has no
            // base file. Key it by the log file's own instant.
            let key = log_file.delta_commit_time.clone();
            self.file_slices.entry(key.clone()).or_insert_with(|| {
                FileSlice::new_log_only(
                    self.file_id.clone(),
                    key.clone(),
                    self.partition_path.clone(),
                )
            });
            if let Some(file_slice) = self.file_slices.get_mut(&key) {
                file_slice.log_files.insert(log_file);
            }
            return Ok(self);
        }

        // No completion_time: use base instant timestamp-based association (v6 tables)
        // Find the FileSlice with the largest base instant time <= log's timestamp
        let log_timestamp = log_file.delta_commit_time.as_str();
        if let Some((_, file_slice)) = self
            .file_slices
            .range_mut(..=log_timestamp.to_string())
            .next_back()
        {
            file_slice.log_files.insert(log_file);
            return Ok(self);
        }

        // No base file precedes this log file, so the slice it belongs to has
        // none: inserts that went straight to a log file. Its base instant time
        // is the log file's own.
        self.file_slices.insert(
            log_timestamp.to_string(),
            FileSlice::new_log_only(
                self.file_id.clone(),
                log_timestamp.to_string(),
                self.partition_path.clone(),
            ),
        );
        if let Some(file_slice) = self.file_slices.get_mut(log_timestamp) {
            file_slice.log_files.insert(log_file);
        }
        Ok(self)
    }

    /// Add multiple [LogFile]s to the corresponding [FileSlice]s in the [FileGroup].
    /// Add several [LogFile]s, in the order [`add_log_file`](Self::add_log_file)
    /// needs rather than the order they arrive in.
    ///
    /// Placement consults the slices already present, so a log file added before
    /// an earlier one finds nothing to attach to and starts a slice of its own.
    /// Callers list a directory, which returns files in arbitrary order, so the
    /// sort belongs here rather than in an instruction each caller has to
    /// remember: getting it wrong splits a log-only file group in two, and a
    /// read as of an instant then sees only the later half.
    ///
    /// [`LogFile`]'s own ordering is the right one — it keys on completion time,
    /// which is what placement looks up.
    pub fn add_log_files<I>(&mut self, log_files: I) -> Result<&Self>
    where
        I: IntoIterator<Item = LogFile>,
    {
        let mut log_files: Vec<LogFile> = log_files.into_iter().collect();
        log_files.sort();
        // Placed in completion order, a log file with no completion time (an
        // archived delta commit's) comes last and, requested before the slice
        // the others started, would start its own. With no slice yet, start
        // the one they form at the earliest instant, as Java's
        // `HoodieFileGroup.addLogFiles` does.
        if self.file_slices.is_empty()
            && let Some(earliest) = log_files
                .iter()
                .map(|log_file| &log_file.delta_commit_time)
                .min()
        {
            self.file_slices.insert(
                earliest.clone(),
                FileSlice::new_log_only(
                    self.file_id.clone(),
                    earliest.clone(),
                    self.partition_path.clone(),
                ),
            );
        }
        for log_file in log_files {
            self.add_log_file(log_file)?;
        }
        Ok(self)
    }

    /// The log files with no completion time, written by an instant below
    /// `archival_boundary`, that a slice with a base file starts after: placed
    /// by requested time, though their completion time could put them in a
    /// later slice.
    pub(crate) fn archived_log_files_to_place<'a>(
        &'a self,
        archival_boundary: &'a str,
    ) -> impl Iterator<Item = &'a LogFile> + 'a {
        self.file_slices
            .values()
            .flat_map(|file_slice| &file_slice.log_files)
            .filter(move |log_file| {
                log_file.completion_time.is_none()
                    && log_file.delta_commit_time.as_str() < archival_boundary
                    && self
                        .base_instants_after(&log_file.delta_commit_time)
                        .next()
                        .is_some()
            })
    }

    /// The instants of the slices that start after `instant` with a base file,
    /// or at the pending compaction, whose base file is not written yet, in
    /// order.
    pub(crate) fn base_instants_after<'a>(
        &'a self,
        instant: &str,
    ) -> impl Iterator<Item = &'a str> + 'a {
        self.file_slices
            .range::<str, _>((Bound::Excluded(instant), Bound::Unbounded))
            .filter(|(instant, file_slice)| {
                file_slice.base_file.is_some()
                    || self.pending_compaction_instant.as_ref() == Some(*instant)
            })
            .map(|(instant, _)| instant.as_str())
    }

    /// The instant of the latest slice that starts at or before
    /// `completion_time`, where a log file completed then belongs.
    pub(crate) fn slice_starting_by(&self, completion_time: &str) -> Option<&str> {
        self.file_slices
            .range::<str, _>((Bound::Unbounded, Bound::Included(completion_time)))
            .next_back()
            .map(|(instant, _)| instant.as_str())
    }

    /// Move `log_file` into the slice starting at `slice`, dropping a slice
    /// without a base file that it leaves empty.
    pub(crate) fn move_log_file(&mut self, log_file: &LogFile, slice: &str) {
        let Some(from) = self
            .file_slices
            .iter()
            .find(|(_, file_slice)| file_slice.log_files.contains(log_file))
            .map(|(instant, _)| instant.clone())
        else {
            return;
        };
        if from == slice || !self.file_slices.contains_key(slice) {
            return;
        }
        if let Some(file_slice) = self.file_slices.get_mut(&from) {
            file_slice.log_files.remove(log_file);
            if file_slice.base_file.is_none() && file_slice.log_files.is_empty() {
                self.file_slices.remove(&from);
            }
        }
        if let Some(file_slice) = self.file_slices.get_mut(slice) {
            file_slice.log_files.insert(log_file.clone());
        }
    }

    /// Start a slice at `instant`, a compaction of this file group that is
    /// scheduled and not completed, as Java's file system view does
    /// (`AbstractTableFileSystemView.buildFileGroups`): the slice has no base
    /// file until the compaction completes.
    ///
    /// The log files of the slice before it that a slice at `instant` would
    /// have taken move into it: those completed at or after `instant`, or,
    /// without a completion time, named at or after it. It sets
    /// [`Self::pending_compaction_instant`], which makes the slice a boundary
    /// for the log files of archived delta commits that placing them by
    /// completion time moves afterwards.
    pub(crate) fn add_pending_compaction_slice(&mut self, instant: &str) {
        self.pending_compaction_instant = Some(instant.to_string());
        if self.file_slices.contains_key(instant) {
            return;
        }
        let mut slice = FileSlice::new_log_only(
            self.file_id.clone(),
            instant.to_string(),
            self.partition_path.clone(),
        );
        if let Some((_, previous)) = self
            .file_slices
            .range_mut::<str, _>((Bound::Unbounded, Bound::Excluded(instant)))
            .next_back()
        {
            let (moved, kept) = std::mem::take(&mut previous.log_files)
                .into_iter()
                .partition(|log_file: &LogFile| {
                    log_file
                        .completion_time
                        .as_deref()
                        .unwrap_or(&log_file.delta_commit_time)
                        >= instant
                });
            previous.log_files = kept;
            slice.log_files = moved;
        }
        self.file_slices.insert(instant.to_string(), slice);
    }

    /// Retrieves a reference to the closest [FileSlice] that was created on or before the given
    /// `timestamp`.
    ///
    /// The timestamp should be a `commit_time` (request/base instant time).
    pub fn get_file_slice_as_of(&self, timestamp: &str) -> Option<&FileSlice> {
        self.file_slices
            .range(..=timestamp.to_string())
            .next_back()
            .map(|(_, fs)| fs)
    }

    /// Retrieves a mutable reference to the closest [FileSlice] that was created on or before the
    /// given `timestamp`.
    ///
    /// The timestamp should be a `commit_time` (request/base instant time).
    pub fn get_file_slice_mut_as_of(&mut self, timestamp: &str) -> Option<&mut FileSlice> {
        self.file_slices
            .range_mut(..=timestamp.to_string())
            .next_back()
            .map(|(_, fs)| fs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::table::partition::EMPTY_PARTITION_PATH;

    /// A log file group whose files are handed over out of order must still form
    /// ONE slice.
    ///
    /// Regression: placement consults the slices already present, so a log file
    /// arriving before an earlier one found nothing to attach to and started a
    /// slice of its own. A directory listing returns files in arbitrary order,
    /// so this happened on real tables: the group split in two, a read as of an
    /// instant picked only the later slice, and every record written by the
    /// earlier log files vanished.
    #[test]
    fn test_add_log_files_out_of_order_forms_one_slice() {
        const FILE_ID: &str = "7483a08a-02f1-4510-bc1d-1317924f4189-0";
        // (requested, completion) of five delta commits appending to one
        // log-only file group.
        let instants = [
            ("20260409030511461", "20260409030516371"),
            ("20260409030518232", "20260409030519484"),
            ("20260409030519923", "20260409030520896"),
            ("20260409030521407", "20260409030522349"),
            ("20260409030522412", "20260409030523365"),
        ];
        let log_file = |requested: &str, completion: &str| {
            let mut lf =
                LogFile::from_str(&format!(".{FILE_ID}_{requested}.log.1_0-16-23")).unwrap();
            lf.completion_time = Some(completion.to_string());
            lf
        };

        // The order a listing happened to return them in: the fourth and fifth
        // first, then the rest.
        let scrambled = [4, 5, 1, 3, 2];
        let log_files: Vec<LogFile> = scrambled
            .iter()
            .map(|&n| {
                let (requested, completion) = instants[n - 1];
                log_file(requested, completion)
            })
            .collect();

        let mut fg = FileGroup::new(FILE_ID.to_string(), EMPTY_PARTITION_PATH.to_string());
        fg.add_log_files(log_files).unwrap();

        assert_eq!(
            fg.file_slices.len(),
            1,
            "log files of one group must form a single slice however they are \
             ordered, got slices keyed {:?}",
            fg.file_slices.keys().collect::<Vec<_>>()
        );
        let slice = fg.file_slices.values().next().unwrap();
        assert_eq!(
            slice.log_files.len(),
            5,
            "the slice must hold every log file"
        );
        assert_eq!(
            slice.base_instant_time(),
            instants[0].0,
            "the slice is created by the EARLIEST log file's instant"
        );

        // The name-taking entry point must give the same guarantee: it is what
        // the metadata table reader and both language bindings call.
        let mut by_name = FileGroup::new(FILE_ID.to_string(), EMPTY_PARTITION_PATH.to_string());
        by_name
            .add_log_files_from_names(
                scrambled
                    .iter()
                    .map(|&n| format!(".{FILE_ID}_{}.log.1_0-16-23", instants[n - 1].0)),
            )
            .unwrap();
        assert_eq!(
            by_name.file_slices.len(),
            1,
            "add_log_files_from_names must order its input too, got slices keyed {:?}",
            by_name.file_slices.keys().collect::<Vec<_>>()
        );
    }

    const ARCHIVED_FILE_ID: &str = "7483a08a-02f1-4510-bc1d-1317924f4189-0";

    fn archived_test_log_file(requested: &str, completion: Option<&str>) -> LogFile {
        let mut lf =
            LogFile::from_str(&format!(".{ARCHIVED_FILE_ID}_{requested}.log.1_0-16-23")).unwrap();
        lf.completion_time = completion.map(str::to_string);
        lf
    }

    /// Only a log file with no completion time, below the archival boundary,
    /// and followed by a slice with a base file may belong to a later slice;
    /// moved there, it leaves the slice it was in.
    #[test]
    fn test_archived_log_files_to_place_and_move() {
        let file_group = |log_files: Vec<LogFile>| {
            let mut fg = FileGroup::new(
                ARCHIVED_FILE_ID.to_string(),
                EMPTY_PARTITION_PATH.to_string(),
            );
            for instant in ["20260101000000100", "20260101000000300"] {
                fg.add_base_file_from_name(&format!("{ARCHIVED_FILE_ID}_0-7-24_{instant}.parquet"))
                    .unwrap();
            }
            fg.add_log_files(log_files).unwrap();
            fg
        };
        let boundary = "20260101000000400";
        let to_place = |fg: &FileGroup, boundary: &str| {
            fg.archived_log_files_to_place(boundary)
                .map(|lf| lf.delta_commit_time.clone())
                .collect::<Vec<_>>()
        };

        let completed = file_group(vec![archived_test_log_file(
            "20260101000000200",
            Some("20260101000000250"),
        )]);
        assert!(to_place(&completed, boundary).is_empty());
        let active = file_group(vec![archived_test_log_file("20260101000000200", None)]);
        assert!(
            to_place(&active, "20260101000000200").is_empty(),
            "an instant at the boundary is not archived"
        );
        let in_latest_slice = file_group(vec![archived_test_log_file("20260101000000350", None)]);
        assert!(to_place(&in_latest_slice, boundary).is_empty());

        let mut archived = file_group(vec![
            archived_test_log_file("20260101000000150", None),
            archived_test_log_file("20260101000000200", None),
        ]);
        assert_eq!(
            to_place(&archived, boundary),
            ["20260101000000150", "20260101000000200"]
        );
        assert_eq!(
            archived.slice_starting_by("20260101000000310"),
            Some("20260101000000300")
        );
        archived.move_log_file(
            &archived_test_log_file("20260101000000200", None),
            "20260101000000300",
        );
        let instants = |slice: &str| {
            archived.file_slices[slice]
                .log_files
                .iter()
                .map(|lf| lf.delta_commit_time.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(instants("20260101000000100"), ["20260101000000150"]);
        assert_eq!(instants("20260101000000300"), ["20260101000000200"]);
    }

    /// A log-only file group with an archived delta commit's log file, which
    /// has no completion time, and an active one's forms one slice starting at
    /// the archived instant. Placed in completion order, the archived one came
    /// last and started a slice of its own, which the active one's hid.
    #[test]
    fn test_add_log_files_with_an_archived_log_forms_one_slice() {
        let mut fg = FileGroup::new(
            ARCHIVED_FILE_ID.to_string(),
            EMPTY_PARTITION_PATH.to_string(),
        );
        fg.add_log_files([
            archived_test_log_file("20260101000000200", Some("20260101000000250")),
            archived_test_log_file("20260101000000100", None),
        ])
        .unwrap();
        assert_eq!(
            fg.file_slices.keys().collect::<Vec<_>>(),
            ["20260101000000100"]
        );
        assert_eq!(fg.file_slices["20260101000000100"].log_files.len(), 2);
    }

    /// Log files completed in another order than requested form one slice
    /// starting at the earliest requested instant, as Java's
    /// `HoodieFileGroup.addLogFiles` starts it.
    #[test]
    fn test_add_log_files_starts_a_log_only_slice_at_the_earliest_instant() {
        let mut fg = FileGroup::new(
            ARCHIVED_FILE_ID.to_string(),
            EMPTY_PARTITION_PATH.to_string(),
        );
        fg.add_log_files([
            archived_test_log_file("20260101000000100", Some("20260101000000400")),
            archived_test_log_file("20260101000000200", Some("20260101000000300")),
        ])
        .unwrap();
        assert_eq!(
            fg.file_slices.keys().collect::<Vec<_>>(),
            ["20260101000000100"]
        );
        assert_eq!(fg.file_slices["20260101000000100"].log_files.len(), 2);
    }

    // ============================================================================
    // FileGroup tests (v6 tables)
    // ============================================================================

    #[test]
    fn load_a_valid_file_group() {
        let mut fg = FileGroup::new(
            "5a226868-2934-4f84-a16f-55124630c68d-0".to_owned(),
            EMPTY_PARTITION_PATH.to_string(),
        );
        let _ = fg.add_base_file_from_name(
            "5a226868-2934-4f84-a16f-55124630c68d-0_0-7-24_20240402144910683.parquet",
        );
        let _ = fg.add_base_file_from_name(
            "5a226868-2934-4f84-a16f-55124630c68d-0_2-10-0_20240402123035233.parquet",
        );
        assert_eq!(fg.file_slices.len(), 2);
        assert_eq!(fg.partition_path, EMPTY_PARTITION_PATH);
        let commit_times: Vec<&str> = fg.file_slices.keys().map(|k| k.as_str()).collect();
        assert_eq!(commit_times, vec!["20240402123035233", "20240402144910683"]);
        assert_eq!(
            fg.get_file_slice_as_of("20240402123035233")
                .unwrap()
                .base_file
                .as_ref()
                .unwrap()
                .commit_time,
            "20240402123035233"
        );
        assert!(fg.get_file_slice_as_of("-1").is_none());
    }

    #[test]
    fn add_base_file_with_same_commit_time_should_fail() {
        let mut fg = FileGroup::new(
            "5a226868-2934-4f84-a16f-55124630c68d-0".to_owned(),
            EMPTY_PARTITION_PATH.to_string(),
        );
        let res1 = fg.add_base_file_from_name(
            "5a226868-2934-4f84-a16f-55124630c68d-0_0-7-24_20240402144910683.parquet",
        );
        assert!(res1.is_ok());
        let res2 = fg.add_base_file_from_name(
            "5a226868-2934-4f84-a16f-55124630c68d-0_2-10-0_20240402144910683.parquet",
        );
        assert!(res2.is_err());
        assert_eq!(
            res2.unwrap_err().to_string(),
            "File group error: Timestamp 20240402144910683 is already present in File Group 5a226868-2934-4f84-a16f-55124630c68d-0"
        );
    }

    /// A pending compaction's slice takes, from the slice before it, the log
    /// files a slice at its instant would have taken when they were placed:
    /// by completion time, or by the instant in the name without one.
    #[test]
    fn test_add_pending_compaction_slice_takes_later_log_files() {
        const FILE_ID: &str = "7483a08a-02f1-4510-bc1d-1317924f4189-0";
        const BASE: &str = "20260101000000100";
        const COMPACTION: &str = "20260101000000300";
        let log_file = |requested: &str, completion: Option<&str>| {
            let mut lf = LogFile::from_str(&format!(".{FILE_ID}_{requested}.log.1_0-1-1")).unwrap();
            lf.completion_time = completion.map(str::to_string);
            lf
        };
        let slice_of = |fg: &FileGroup, requested: &str| {
            fg.file_slices
                .iter()
                .find(|(_, slice)| {
                    slice
                        .log_files
                        .iter()
                        .any(|lf| lf.delta_commit_time == requested)
                })
                .map(|(instant, _)| instant.clone())
                .unwrap()
        };
        let new_group = || {
            let mut fg = FileGroup::new(FILE_ID.to_string(), EMPTY_PARTITION_PATH.to_string());
            fg.add_base_file_from_name(&format!("{FILE_ID}_0-1-1_{BASE}.parquet"))
                .unwrap();
            fg
        };

        // Timeline layout 2: placed by completion time.
        let mut fg = new_group();
        fg.add_log_files([
            log_file("20260101000000200", Some("20260101000000250")),
            log_file("20260101000000250", Some("20260101000000300")),
            log_file("20260101000000280", Some("20260101000000350")),
        ])
        .unwrap();
        fg.add_pending_compaction_slice(COMPACTION);
        assert_eq!(slice_of(&fg, "20260101000000200"), BASE);
        assert_eq!(
            slice_of(&fg, "20260101000000250"),
            COMPACTION,
            "completed at the compaction's instant"
        );
        assert_eq!(slice_of(&fg, "20260101000000280"), COMPACTION);
        assert!(fg.file_slices[COMPACTION].base_file.is_none());

        // Timeline layout 1: no completion time, placed by the instant in the
        // name, which is the slice's base instant or the compaction's.
        let mut fg = new_group();
        fg.add_log_files([log_file(BASE, None), log_file(COMPACTION, None)])
            .unwrap();
        fg.add_pending_compaction_slice(COMPACTION);
        assert_eq!(slice_of(&fg, BASE), BASE);
        assert_eq!(slice_of(&fg, COMPACTION), COMPACTION);

        // A slice already at the instant is left as it is.
        let before: Vec<String> = fg.file_slices.keys().cloned().collect();
        fg.add_pending_compaction_slice(COMPACTION);
        assert_eq!(fg.file_slices.keys().cloned().collect::<Vec<_>>(), before);
        assert_eq!(fg.file_slices[COMPACTION].log_files.len(), 1);

        // No earlier slice: an empty slice at the instant.
        let mut fg = FileGroup::new(FILE_ID.to_string(), EMPTY_PARTITION_PATH.to_string());
        fg.add_pending_compaction_slice(COMPACTION);
        assert_eq!(fg.file_slices.keys().collect::<Vec<_>>(), [COMPACTION]);
        assert!(fg.file_slices[COMPACTION].log_files.is_empty());
    }

    #[test]
    fn test_file_group_display() {
        let file_group = FileGroup::new("group123".to_string(), "part/2023-01-01".to_string());

        let display_string = format!("{file_group}");

        assert_eq!(
            display_string,
            "File Group: partition=part/2023-01-01, id=group123"
        );

        let file_group_no_partition =
            FileGroup::new("group456".to_string(), EMPTY_PARTITION_PATH.to_string());

        let display_string_no_partition = format!("{file_group_no_partition}");

        assert_eq!(
            display_string_no_partition,
            "File Group: partition=, id=group456"
        );
    }

    // ============================================================================
    // FileGroup tests with completion timestamps (v8+ table behavior)
    // ============================================================================

    fn create_base_file_with_completion(
        file_id: &str,
        commit_time: &str,
        completion_time: Option<&str>,
    ) -> BaseFile {
        BaseFile {
            file_id: file_id.to_string(),
            write_token: "0-7-24".to_string(),
            commit_time: commit_time.to_string(),
            completion_time: completion_time.map(|s| s.to_string()),
            extension: "parquet".to_string(),
            file_metadata: None,
        }
    }

    fn create_log_file_with_completion(
        file_id: &str,
        delta_commit_time: &str,
        completion_time: Option<&str>,
        version: u32,
    ) -> LogFile {
        LogFile {
            file_id: file_id.to_string(),
            delta_commit_time: delta_commit_time.to_string(),
            completion_time: completion_time.map(|s| s.to_string()),
            extension: "log".to_string(),
            version,
            write_token: "0-51-115".to_string(),
            file_metadata: None,
        }
    }

    #[test]
    fn test_file_group_add_base_file_with_completion() {
        let mut fg = FileGroup::new("file-id-0".to_string(), EMPTY_PARTITION_PATH.to_string());

        // Add a base file with completion timestamp - should succeed
        let base_file = create_base_file_with_completion(
            "file-id-0",
            "20250113230302428",       // request time
            Some("20250113230310000"), // completion time
        );

        let result = fg.add_base_file(base_file);
        assert!(result.is_ok());
        assert_eq!(fg.file_slices.len(), 1);
        // File slices are keyed by commit_time (request time)
        assert!(fg.file_slices.contains_key("20250113230302428"));
        // Verify we can get the file slice using request timestamp
        let slice = fg.get_file_slice_as_of("20250113230302428").unwrap();
        assert_eq!(
            slice.base_file.as_ref().unwrap().commit_time,
            "20250113230302428"
        );
        assert_eq!(
            slice.base_file.as_ref().unwrap().completion_time,
            Some("20250113230310000".to_string())
        );
    }

    #[test]
    fn test_file_group_log_file_association_by_completion_time() {
        let mut fg = FileGroup::new("file-id-0".to_string(), EMPTY_PARTITION_PATH.to_string());

        // Add two base files with different request and completion times
        // Base file 1: request=t1, completion=t3
        let base1 = create_base_file_with_completion(
            "file-id-0",
            "20250113230100000",       // request time t1
            Some("20250113230300000"), // completion time t3
        );

        // Base file 2: request=t2 (after t1), completion=t4 (after t3)
        let base2 = create_base_file_with_completion(
            "file-id-0",
            "20250113230200000",       // request time t2
            Some("20250113230400000"), // completion time t4
        );

        fg.add_base_file(base1).unwrap();
        fg.add_base_file(base2).unwrap();

        // Test 1: Log with completion time between base1's request and base2's request
        // Log completion time = t1.5 (between t1=request1 and t2=request2)
        // This should go to base1 because t1 is the largest request time <= t1.5
        let log1 = create_log_file_with_completion(
            "file-id-0",
            "20250113230050000",       // request time
            Some("20250113230150000"), // completion time t1.5 (between t1 and t2)
            1,
        );
        fg.add_log_file(log1).unwrap();

        // Test 2: Log with completion time after base2's request
        // This should go to base2 (latest base with request time <= log completion time)
        let log2 = create_log_file_with_completion(
            "file-id-0",
            "20250113230250000",
            Some("20250113230500000"), // completion after base2's request
            1,
        );
        fg.add_log_file(log2).unwrap();

        // Verify: log1 in base1's slice, log2 in base2's slice
        let slice1 = fg.file_slices.get("20250113230100000").unwrap();
        assert_eq!(slice1.log_files.len(), 1);

        let slice2 = fg.file_slices.get("20250113230200000").unwrap();
        assert_eq!(slice2.log_files.len(), 1);
    }

    #[test]
    fn test_file_group_log_file_without_a_preceding_base_file() {
        // A log file that completed before any base file was requested belongs
        // to a slice of its own with no base file. So does one added to a group
        // that has no base file at all -- inserts that went straight to a log.
        // Neither is an error; dropping either loses every record it holds.

        let mut fg1 = FileGroup::new("file-id-0".to_string(), EMPTY_PARTITION_PATH.to_string());
        let base = create_base_file_with_completion(
            "file-id-0",
            "20250113230200000",       // request at t2
            Some("20250113230400000"), // completion at t4
        );
        fg1.add_base_file(base).unwrap();

        let log = create_log_file_with_completion(
            "file-id-0",
            "20250113230050000",
            Some("20250113230100000"), // completion at t1 < t2 (base request time)
            1,
        );
        fg1.add_log_file(log).unwrap();

        let slice = fg1.get_file_slice_as_of("20250113230050000").unwrap();
        assert!(slice.base_file.is_none());
        assert_eq!(slice.log_files.len(), 1);
        // The base file's own slice is untouched.
        assert!(
            fg1.get_file_slice_as_of("20250113230200000")
                .unwrap()
                .base_file
                .is_some()
        );

        let mut fg2 = FileGroup::new("file-id-0".to_string(), EMPTY_PARTITION_PATH.to_string());
        let log = create_log_file_with_completion(
            "file-id-0",
            "20250113230000010",
            Some("20250113230000150"),
            1,
        );
        fg2.add_log_file(log).unwrap();

        let slice = fg2.get_file_slice_as_of("20250113230000010").unwrap();
        assert!(slice.base_file.is_none());
        assert_eq!(slice.file_id(), "file-id-0");
        assert_eq!(slice.base_instant_time(), "20250113230000010");
        assert_eq!(slice.log_files.len(), 1);
    }

    #[test]
    fn test_file_group_multiple_log_files_different_slices() {
        let mut fg = FileGroup::new("file-id-0".to_string(), EMPTY_PARTITION_PATH.to_string());

        // Base1: request at t100
        let base1 = create_base_file_with_completion(
            "file-id-0",
            "20250113230000100",       // request t100
            Some("20250113230000150"), // completion
        );

        // Base2: request at t200
        let base2 = create_base_file_with_completion(
            "file-id-0",
            "20250113230000200",       // request t200
            Some("20250113230000250"), // completion
        );

        // Base3: request at t300
        let base3 = create_base_file_with_completion(
            "file-id-0",
            "20250113230000300",       // request t300
            Some("20250113230000350"), // completion
        );

        fg.add_base_file(base1).unwrap();
        fg.add_base_file(base2).unwrap();
        fg.add_base_file(base3).unwrap();

        // Log with completion at t150 -> should go to base1 (request t100 <= t150 < t200)
        let log1 = create_log_file_with_completion(
            "file-id-0",
            "20250113230000010",
            Some("20250113230000150"),
            1,
        );

        // Log with completion exactly at t200 (base2's request time) -> tests inclusive boundary
        // This should go to base2 because request t200 <= t200 (completion)
        let log2 = create_log_file_with_completion(
            "file-id-0",
            "20250113230000020",
            Some("20250113230000200"), // Exactly equals base2's request time - tests boundary
            1,
        );

        // Log with completion at t350 -> should go to base3 (request t300 <= t350)
        let log3 = create_log_file_with_completion(
            "file-id-0",
            "20250113230000030",
            Some("20250113230000350"),
            1,
        );

        fg.add_log_file(log1).unwrap();
        fg.add_log_file(log2).unwrap(); // Tests inclusive boundary (completion == base request)
        fg.add_log_file(log3).unwrap();

        // File slices are keyed by commit_time (request time)
        // Verify each log went to the correct slice (keyed by request timestamps t100, t200, t300)
        // Note: log2 tests the inclusive boundary case (log.completion == base.request)
        assert_eq!(
            fg.file_slices
                .get("20250113230000100")
                .unwrap()
                .log_files
                .len(),
            1
        );
        assert_eq!(
            fg.file_slices
                .get("20250113230000200")
                .unwrap()
                .log_files
                .len(),
            1
        );
        assert_eq!(
            fg.file_slices
                .get("20250113230000300")
                .unwrap()
                .log_files
                .len(),
            1
        );
    }

    // ============================================================================
    // Error case tests for coverage
    // ============================================================================

    #[test]
    fn test_file_group_merge_different_file_groups_error() {
        let mut fg1 = FileGroup::new("file-id-1".to_string(), "partition1".to_string());
        let fg2 = FileGroup::new("file-id-2".to_string(), "partition1".to_string());

        let result = fg1.merge(&fg2);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Cannot merge different file groups")
        );
    }

    #[test]
    fn test_file_group_merge_same_file_group_inserts_new_slices() {
        let mut fg1 = FileGroup::new("file-id-0".to_string(), "partition1".to_string());
        let base1 = create_base_file_with_completion("file-id-0", "20240101120000000", None);
        fg1.add_base_file(base1).unwrap();

        // Create another file group with same id but different slice
        let mut fg2 = FileGroup::new("file-id-0".to_string(), "partition1".to_string());
        let base2 = create_base_file_with_completion("file-id-0", "20240101130000000", None);
        fg2.add_base_file(base2).unwrap();

        fg1.replaced_instant = Some("20240101140000000".to_string());
        fg2.replaced_instant = Some("20240101150000000".to_string());
        fg2.pending_compaction_instant = Some("20240101160000000".to_string());

        // Merge should add the new slice from fg2 into fg1
        fg1.merge(&fg2).unwrap();
        assert_eq!(fg1.file_slices.len(), 2);
        assert!(fg1.file_slices.contains_key("20240101120000000"));
        assert!(fg1.file_slices.contains_key("20240101130000000"));
        // A flag only fg2 carries is kept; fg1's own wins.
        assert_eq!(
            fg1.pending_compaction_instant.as_deref(),
            Some("20240101160000000")
        );
        assert_eq!(fg1.pending_clustering_instant, None);
        assert_eq!(fg1.replaced_instant.as_deref(), Some("20240101140000000"));
    }

    #[test]
    fn test_file_group_merge_same_slice_merges_log_files() {
        // Create fg1 with base file and log file version 1
        let mut fg1 = FileGroup::new("file-id-0".to_string(), "partition1".to_string());
        let base1 = create_base_file_with_completion("file-id-0", "20240101120000000", None);
        fg1.add_base_file(base1).unwrap();
        let log1 = create_log_file_with_completion("file-id-0", "20240101120000000", None, 1);
        fg1.add_log_file(log1).unwrap();

        // Create fg2 with same base file timestamp but log file version 2
        let mut fg2 = FileGroup::new("file-id-0".to_string(), "partition1".to_string());
        let base2 = create_base_file_with_completion("file-id-0", "20240101120000000", None);
        fg2.add_base_file(base2).unwrap();
        let log2 = create_log_file_with_completion("file-id-0", "20240101120000000", None, 2);
        fg2.add_log_file(log2).unwrap();

        // Merge should merge the file slices, adding log file from fg2 to fg1's slice
        fg1.merge(&fg2).unwrap();
        assert_eq!(fg1.file_slices.len(), 1);
        let slice = fg1.file_slices.get("20240101120000000").unwrap();
        assert_eq!(slice.log_files.len(), 2);
    }

    #[test]
    fn test_file_group_add_base_file_id_mismatch_error() {
        let mut fg = FileGroup::new("file-id-0".to_string(), "partition1".to_string());
        let base_file = create_base_file_with_completion("different-id", "20240101120000000", None);

        let result = fg.add_base_file(base_file);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("does not match File Group ID")
        );
    }

    #[test]
    fn test_file_group_add_log_file_id_mismatch_error() {
        let mut fg = FileGroup::new("file-id-0".to_string(), "partition1".to_string());
        let base = create_base_file_with_completion("file-id-0", "20240101120000000", None);
        fg.add_base_file(base).unwrap();

        let log_file =
            create_log_file_with_completion("different-id", "20240101120000000", None, 1);
        let result = fg.add_log_file(log_file);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("does not match File Group ID")
        );
    }

    #[test]
    fn test_file_group_v6_log_file_no_suitable_slice_error() {
        // V6 table: log file without completion_time
        let mut fg = FileGroup::new("file-id-0".to_string(), "partition1".to_string());
        let base = create_base_file_with_completion("file-id-0", "20240101130000000", None);
        fg.add_base_file(base).unwrap();

        // Log file timestamp is earlier than the base file's commit timestamp,
        // so no slice precedes it. That is a slice of its own with no base
        // file, not an error: dropping it would lose every record it holds.
        let log_file = create_log_file_with_completion("file-id-0", "20240101120000000", None, 1);
        fg.add_log_file(log_file).unwrap();

        let slice = fg.get_file_slice_as_of("20240101120000000").unwrap();
        assert!(
            slice.base_file.is_none(),
            "the log file precedes every base file"
        );
        assert_eq!(slice.file_id(), "file-id-0");
        assert_eq!(slice.base_instant_time(), "20240101120000000");
        assert_eq!(slice.log_files.len(), 1);
    }
}
