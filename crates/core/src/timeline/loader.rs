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
use crate::config::HudiConfigs;
use crate::config::table::BaseFileFormatValue;
use crate::config::table::HudiTableConfig::{ArchiveLogFolder, TimelinePath};
use crate::error::CoreError;
use crate::metadata::HUDI_METADATA_DIR;
use crate::metadata::commit::HoodieCommitMetadata;
use crate::metadata::replace_commit::HoodieReplaceCommitMetadata;
use crate::storage::Storage;
use crate::storage::file_metadata::FileMetadata;
use crate::timeline::instant::{Action, Instant, State};
use crate::timeline::layout_one_archive::visit_layout_one_archive;
use crate::timeline::layout_two_archive::{
    ArchivedRow, classify_archived_row, layout_two_metadata_json, read_layout_two_archive,
    read_layout_two_archived_metadata,
};
use crate::timeline::selector::TimelineSelector;
use apache_avro::types::Value as AvroValue;
use bytes::Bytes;
use log::{debug, warn};
use serde_json::{Map, Value};
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use url::Url;

#[derive(Debug, Clone)]
pub struct TimelineLoader {
    hudi_configs: Arc<HudiConfigs>,
    storage: Arc<Storage>,
    layout: TimelineLayout,
    /// Shared by the loader's clones, so by every clone of a table handle.
    completed_instants: Arc<CompletedInstantFiles>,
}

/// How many completed instant files a loader keeps.
const COMPLETED_INSTANT_FILES_KEPT: usize = 16;

/// A completed instant file over this size is read each time it is needed.
const COMPLETED_INSTANT_FILE_MAX_SIZE: usize = 4 * 1024 * 1024;

/// The contents of the completed layout-2 instant files a loader read last, or
/// was handed by the write that stored them, by path.
///
/// Such a file is created once, under a name that carries its completion
/// time, and is never rewritten, so its contents hold for as long as it is
/// listed.
#[derive(Debug, Default)]
struct CompletedInstantFiles {
    /// Oldest first.
    files: Mutex<VecDeque<(String, Bytes)>>,
}

impl CompletedInstantFiles {
    fn get(&self, path: &str) -> Option<Bytes> {
        let files = self
            .files
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        files
            .iter()
            .find(|(cached, _)| cached == path)
            .map(|(_, bytes)| bytes.clone())
    }

    fn keep(&self, path: String, bytes: Bytes) {
        if bytes.len() > COMPLETED_INSTANT_FILE_MAX_SIZE {
            return;
        }
        let mut files = self
            .files
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if files.iter().any(|(cached, _)| *cached == path) {
            return;
        }
        if files.len() == COMPLETED_INSTANT_FILES_KEPT {
            files.pop_front();
        }
        files.push_back((path, bytes));
    }
}

/// Whether `bytes` are an Avro object container file holding at least one
/// data block, judged without decoding it: the header parses and the file
/// ends with the header's sync marker, which closes every block. A file read
/// before its writer closed it stops short of that marker.
fn ends_a_whole_avro_block(bytes: &[u8]) -> bool {
    /// An Avro `long`: a zigzag-encoded varint.
    fn read_long(bytes: &[u8], pos: &mut usize) -> Option<i64> {
        let mut value: u64 = 0;
        for shift in (0..64).step_by(7) {
            let byte = *bytes.get(*pos)?;
            *pos += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Some((value >> 1) as i64 ^ -((value & 1) as i64));
            }
        }
        None
    }
    if !bytes.starts_with(AVRO_CONTAINER_MAGIC) {
        return false;
    }
    let mut pos = 4;
    // The metadata map: blocks of key and value byte strings, ending with an
    // empty block. A negative count is followed by the block's size.
    loop {
        let Some(count) = read_long(bytes, &mut pos) else {
            return false;
        };
        if count == 0 {
            break;
        }
        if count < 0 && read_long(bytes, &mut pos).is_none() {
            return false;
        }
        for _ in 0..count.unsigned_abs() * 2 {
            let Some(len) = read_long(bytes, &mut pos).and_then(|len| usize::try_from(len).ok())
            else {
                return false;
            };
            match pos.checked_add(len) {
                Some(end) if end <= bytes.len() => pos = end,
                _ => return false,
            }
        }
    }
    match bytes.get(pos..pos + 16) {
        Some(sync) => bytes.len() > pos + 16 && bytes.ends_with(sync),
        None => false,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TimelineLayout {
    V1Active,
    V1Archived,
    V2Active,
    V2Archived,
}

/// The layout-2 active timeline directory, `.hoodie/{timeline_path}`.
pub(crate) fn layout_two_active_timeline_dir(hudi_configs: &HudiConfigs) -> String {
    let timeline_path: String = hudi_configs.get_or_default(TimelinePath).into();
    format!("{HUDI_METADATA_DIR}/{timeline_path}")
}

/// A listing of a directory taken before the table's layout was known, so the
/// layout-2 active timeline loader can reuse it instead of listing again.
#[derive(Debug)]
pub(crate) struct PrelistedTimeline {
    pub(crate) base_url: Arc<Url>,
    pub(crate) dir: String,
    pub(crate) files: Vec<FileMetadata>,
}

/// The layout-1 archived timeline directory: `hoodie.archivelog.folder` under
/// `.hoodie/`, as Java's `HoodieTableMetaClient.getArchivePath` resolves it
/// (HoodieTableMetaClient.java:287 at release-0.14.1). A value that already
/// starts with `.hoodie/`, as this crate's default does, is taken as is.
fn layout_one_archive_dir(hudi_configs: &HudiConfigs) -> String {
    let folder: String = hudi_configs.get_or_default(ArchiveLogFolder).into();
    let folder = folder.trim_matches('/');
    if folder.is_empty() {
        HUDI_METADATA_DIR.to_string()
    } else if folder == HUDI_METADATA_DIR || folder.starts_with(&format!("{HUDI_METADATA_DIR}/")) {
        folder.to_string()
    } else {
        format!("{HUDI_METADATA_DIR}/{folder}")
    }
}

/// Java's layout-1 archive log files are named `.commits_.archive.*`
/// (HoodieArchivedTimeline.java:256 at release-0.14.1).
pub(crate) const LAYOUT_ONE_ARCHIVE_FILE_PREFIX: &str = ".commits_.archive";

/// Java's layout-2 LSM history files: a `_version_` file, `manifest_{N}`
/// snapshots and `{min}_{max}_{level}.parquet` files
/// (LSMTimeline.java:112-118 at release-1.1.1).
const LSM_VERSION_FILE_NAME: &str = "_version_";
const LSM_MANIFEST_FILE_PREFIX: &str = "manifest_";

/// Whether `name` is an LSM history file. The history folder exists from
/// table creation, and an object store can list its marker object as a file.
fn is_lsm_history_file(name: &str) -> bool {
    name == LSM_VERSION_FILE_NAME
        || name.starts_with(LSM_MANIFEST_FILE_PREFIX)
        || BaseFileFormatValue::Parquet.matches_extension(name)
}

/// `(requested time, completion time, pending)` of an active timeline file of
/// any action, or `None` for a file that names no instant.
///
/// Parsed from the name's structure rather than through
/// [`Action`](crate::timeline::instant::Action), which names only some actions:
/// the state is the suffix, and the instant time is what precedes the first
/// `.`, with the completion time timeline layout 2 appends after a `_`.
fn instant_file_times(name: &str) -> Option<(&str, Option<&str>, bool)> {
    if name.starts_with("history/") || name.ends_with(".crc") {
        return None;
    }
    let (timestamp_part, suffix) = name.split_once('.')?;
    let (requested, completion) = match timestamp_part.split_once('_') {
        Some((requested, completion)) => (requested, Some(completion)),
        None => (timestamp_part, None),
    };
    let is_time = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !is_time(requested) || !completion.is_none_or(is_time) {
        return None;
    }
    // Only an exact completed extension can clear a pending instant. A leftover
    // `{ts}.clean.requested.<uuid>` must not expose the clean's metadata update.
    let pending = match suffix {
        "commit" | "deltacommit" | "replacecommit" | "clean" | "rollback" | "restore"
        | "savepoint" | "indexing" | "schemacommit" => false,
        // A bare `{ts}.inflight` is a legacy commit inflight.
        _ if matches!(suffix.rsplit('.').next()?, "requested" | "inflight") => true,
        _ => return None,
    };
    Some((requested, completion, pending))
}

impl TimelineLoader {
    /// Create a new Layout One Active loader
    pub fn new_layout_one_active(hudi_configs: Arc<HudiConfigs>, storage: Arc<Storage>) -> Self {
        Self {
            hudi_configs,
            storage,
            layout: TimelineLayout::V1Active,
            completed_instants: Arc::default(),
        }
    }

    /// Create a new Layout One Archived loader
    pub fn new_layout_one_archived(hudi_configs: Arc<HudiConfigs>, storage: Arc<Storage>) -> Self {
        Self {
            hudi_configs,
            storage,
            layout: TimelineLayout::V1Archived,
            completed_instants: Arc::default(),
        }
    }

    /// Create a new Layout Two Active loader
    pub fn new_layout_two_active(hudi_configs: Arc<HudiConfigs>, storage: Arc<Storage>) -> Self {
        Self {
            hudi_configs,
            storage,
            layout: TimelineLayout::V2Active,
            completed_instants: Arc::default(),
        }
    }

    /// Create a new Layout Two Archived loader
    pub fn new_layout_two_archived(hudi_configs: Arc<HudiConfigs>, storage: Arc<Storage>) -> Self {
        Self {
            hudi_configs,
            storage,
            layout: TimelineLayout::V2Archived,
            completed_instants: Arc::default(),
        }
    }

    /// Returns the storage for this loader.
    #[cfg(test)]
    fn storage(&self) -> &Arc<Storage> {
        &self.storage
    }

    /// Whether this loader reads timeline layout 2, which records completion times.
    pub(crate) fn is_layout_two(&self) -> bool {
        matches!(
            self.layout,
            TimelineLayout::V2Active | TimelineLayout::V2Archived
        )
    }

    /// Check if this is a Layout Two Active loader
    pub(crate) fn is_layout_two_active(&self) -> bool {
        matches!(self.layout, TimelineLayout::V2Active)
    }

    /// Check if this is a Layout Two Archived loader (for testing/assertions)
    #[cfg(test)]
    pub(crate) fn is_layout_two_archived(&self) -> bool {
        matches!(self.layout, TimelineLayout::V2Archived)
    }

    /// Returns the directory for active timeline instants.
    ///
    /// - Layout One (before table version 8): `.hoodie/`
    /// - Layout Two (v8+): `.hoodie/{timeline_path}` (configurable via `hoodie.timeline.path`, default: `timeline`)
    fn get_active_timeline_dir(&self) -> String {
        match self.layout {
            TimelineLayout::V1Active | TimelineLayout::V1Archived => HUDI_METADATA_DIR.to_string(),
            TimelineLayout::V2Active | TimelineLayout::V2Archived => {
                layout_two_active_timeline_dir(&self.hudi_configs)
            }
        }
    }

    /// Returns the directory for archived timeline instants.
    ///
    /// - Layout One (before table version 8): `hoodie.archivelog.folder` under `.hoodie/` (resolves to `.hoodie/archived` by default)
    /// - Layout Two (v8+): `.hoodie/{timeline_path}/{history_path}` (LSM history)
    fn get_archived_timeline_dir(&self) -> String {
        match self.layout {
            TimelineLayout::V1Active | TimelineLayout::V1Archived => {
                layout_one_archive_dir(&self.hudi_configs)
            }
            TimelineLayout::V2Active | TimelineLayout::V2Archived => {
                crate::timeline::lsm_tree::history_dir(&self.hudi_configs)
            }
        }
    }

    /// Returns the appropriate timeline directory based on loader type (active vs archived).
    ///
    /// This is a convenience method that delegates to either `get_active_timeline_dir`
    /// or `get_archived_timeline_dir` depending on the layout.
    pub fn get_timeline_dir(&self) -> String {
        match self.layout {
            TimelineLayout::V1Active | TimelineLayout::V2Active => self.get_active_timeline_dir(),
            TimelineLayout::V1Archived | TimelineLayout::V2Archived => {
                self.get_archived_timeline_dir()
            }
        }
    }

    /// Every instant time that has a `requested` or `inflight` file and no
    /// completed one, for **any** action.
    ///
    /// Deliberately not built on `TimelineSelector`, which resolves the action
    /// through [`Action`](crate::timeline::instant::Action) and so misses actions
    /// such as indexing. Java's `getValidInstantTimestamps`
    /// takes its `datasetPendingInstants` from `filterInflightsAndRequested()`
    /// over the whole active timeline, which includes compaction, clean,
    /// clustering, indexing and savepoint. A metadata delta commit whose data
    /// instant is a `.compaction.inflight` is one Java excludes and a
    /// commit-action-only view admits.
    pub async fn list_pending_instant_times(&self) -> Result<HashSet<String>> {
        let dir = match self.layout {
            TimelineLayout::V1Active => HUDI_METADATA_DIR.to_string(),
            TimelineLayout::V2Active => self.get_timeline_dir(),
            _ => {
                return Err(CoreError::Unsupported(
                    "Pending instants can only be listed from an active timeline.".to_string(),
                ));
            }
        };

        Ok(Self::instant_times(&self.storage.list_files(Some(&dir)).await?).0)
    }

    /// Whether instants have been archived out of the active timeline: the
    /// archived timeline's directory holds an archive file (on layout 1, a
    /// `.commits_.archive.*` log; on layout 2, a file of the LSM history).
    pub(crate) async fn has_archived_instants(&self) -> Result<bool> {
        let layout_one = matches!(
            self.layout,
            TimelineLayout::V1Active | TimelineLayout::V1Archived
        );
        match self
            .storage
            .list_files(Some(&self.get_archived_timeline_dir()))
            .await
        {
            Ok(files) => Ok(files.iter().any(|file| {
                if layout_one {
                    file.name.starts_with(LAYOUT_ONE_ARCHIVE_FILE_PREFIX)
                } else {
                    is_lsm_history_file(&file.name)
                }
            })),
            Err(crate::storage::error::StorageError::ObjectStoreError(
                object_store::Error::NotFound { .. },
            )) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// Pending and completed request times across all actions in one listing.
    pub(crate) fn instant_times(files: &[FileMetadata]) -> (HashSet<String>, HashSet<String>) {
        let mut pending: HashSet<String> = HashSet::new();
        let mut completed: HashSet<String> = HashSet::new();
        for file_info in files {
            let Some((timestamp, _, is_pending)) = instant_file_times(&file_info.name) else {
                continue;
            };
            if is_pending {
                pending.insert(timestamp.to_string());
            } else {
                completed.insert(timestamp.to_string());
            }
        }

        // An instant is listed once per state file it has, so one that completed
        // also has a requested and an inflight file. Pending means it reached no
        // completed state at all.
        pending.retain(|time| !completed.contains(time));
        (pending, completed)
    }

    /// The `pending` instant times, from [`Self::instant_times`], of
    /// the actions that write metadata table index records; `{ts}.inflight`
    /// is a commit's inflight file in both timeline layouts.
    pub(crate) fn pending_write_instant_times(
        files: &[FileMetadata],
        pending: &HashSet<String>,
    ) -> HashSet<String> {
        const WRITES: [&str; 7] = [
            "commit",
            "deltacommit",
            "replacecommit",
            "compaction",
            "clustering",
            "logcompaction",
            "inflight",
        ];
        files
            .iter()
            .filter_map(|file_info| {
                let (timestamp, _, is_pending) = instant_file_times(&file_info.name)?;
                let action = file_info.name.split('.').nth(1)?;
                (is_pending && pending.contains(timestamp) && WRITES.contains(&action))
                    .then(|| timestamp.to_string())
            })
            .collect()
    }

    /// The `pending` instant times of clusterings, ascending. Table version 8
    /// names a clustering's pending files `.clustering`; it completes as a
    /// replacecommit.
    pub(crate) fn pending_clustering_instant_times(
        files: &[FileMetadata],
        pending: &HashSet<String>,
    ) -> Vec<String> {
        let clusterings: std::collections::BTreeSet<String> = files
            .iter()
            .filter_map(|file_info| {
                let (timestamp, _, is_pending) = instant_file_times(&file_info.name)?;
                let action = file_info.name.split('.').nth(1)?;
                (is_pending && pending.contains(timestamp) && action == "clustering")
                    .then(|| timestamp.to_string())
            })
            .collect();
        clusterings.into_iter().collect()
    }

    /// The greatest requested or completion time in a listing of the active
    /// timeline, across every action.
    pub(crate) fn latest_instant_time(files: &[FileMetadata]) -> Option<String> {
        files
            .iter()
            .filter_map(|file_info| instant_file_times(&file_info.name))
            .flat_map(|(requested, completion, _)| std::iter::once(requested).chain(completion))
            .max()
            .map(str::to_string)
    }

    /// One listing of the active timeline directory, every action and state.
    pub(crate) async fn list_active_files(&self) -> Result<Vec<FileMetadata>> {
        let dir = match self.layout {
            TimelineLayout::V1Active => HUDI_METADATA_DIR.to_string(),
            TimelineLayout::V2Active => self.get_timeline_dir(),
            _ => {
                return Err(CoreError::Unsupported(
                    "Loading from this timeline layout is not implemented yet.".to_string(),
                ));
            }
        };
        Ok(self.storage.list_files(Some(&dir)).await?)
    }

    /// [`Self::list_active_files`], taking the layout-2 listing from `prelisted`
    /// when it is of this loader's directory on this loader's storage. Any
    /// other listing is ignored.
    pub(crate) async fn list_active_files_with(
        &self,
        prelisted: Option<PrelistedTimeline>,
    ) -> Result<Vec<FileMetadata>> {
        if let Some(listing) = prelisted
            && matches!(self.layout, TimelineLayout::V2Active)
            && listing.dir == self.get_timeline_dir()
            && listing.base_url == self.storage.base_url
        {
            return Ok(listing.files);
        }
        self.list_active_files().await
    }

    /// The instants `selector` admits from a listing already taken.
    pub(crate) fn instants_from_files(
        files: &[FileMetadata],
        selector: &TimelineSelector,
        desc: bool,
    ) -> Vec<Instant> {
        let mut instants = Vec::new();
        for file_info in files {
            // TODO: make `storage.list_files` api support such filtering, like ignore crc and return files only
            if file_info.name.starts_with("history/") || file_info.name.ends_with(".crc") {
                continue;
            }
            match selector.try_create_instant(file_info.name.as_str()) {
                Ok(instant) => instants.push(instant),
                Err(e) => {
                    debug!("Instant not created from file {file_info:?} due to: {e:?}");
                }
            }
        }

        instants.sort_unstable();
        instants.shrink_to_fit();
        if desc {
            instants.reverse();
        }
        instants
    }

    pub async fn load_instants(
        &self,
        selector: &TimelineSelector,
        desc: bool,
    ) -> Result<Vec<Instant>> {
        let files = self.list_active_files().await?;
        Ok(Self::instants_from_files(&files, selector, desc))
    }

    /// Load archived timeline instants based on selector criteria.
    ///
    /// # Behavior
    ///
    /// - Returns empty Vec if this is an active loader (not an archived loader)
    /// - Attempts to load archived instants, propagating any errors
    ///
    /// Note: This method assumes the archived loader was created only when
    /// `TimelineArchivedReadEnabled` is true. The config check is done in the builder.
    ///
    /// Layout 1 reads the instants out of the `.commits_.archive*` files, one
    /// per archived instant state the selector admits; an instant state archived
    /// twice (a merge leaves the source files behind until it finishes) is
    /// returned once. An archived instant whose action [`Action`] does not name,
    /// such as an indexing, is skipped, and so is one whose time cannot be read,
    /// with a warning, as the active timeline skips such a file.
    ///
    /// Layout 2 reads the completed instants, with their completion times, out
    /// of the current version of the LSM history, skipping alike an action
    /// `Action` does not name and, with a warning, a time the active timeline
    /// could not read either.
    ///
    /// Incremental reads read no archived instants on either layout; see
    /// `Table::refuse_window_predating_active_timeline`, which refuses a window
    /// reaching them rather than letting a query return quietly short.
    ///
    /// # Arguments
    ///
    /// * `selector` - The criteria for selecting instants (actions, states, time range)
    /// * `desc` - If true, return instants in descending order by timestamp
    pub(crate) async fn load_archived_instants(
        &self,
        selector: &TimelineSelector,
        desc: bool,
    ) -> Result<Vec<Instant>> {
        // Early return for active loaders - they don't have archived parts
        match self.layout {
            TimelineLayout::V1Active | TimelineLayout::V2Active => return Ok(Vec::new()),
            _ => {}
        }

        match self.layout {
            TimelineLayout::V1Archived => {
                let mut instants = Vec::new();
                visit_layout_one_archive(
                    &self.hudi_configs,
                    &self.storage,
                    &self.get_archived_timeline_dir(),
                    |entry| {
                        if entry.action.parse::<Action>().is_err() {
                            debug!(
                                "Skipped archived instant {} of unsupported action {}",
                                entry.requested_time, entry.action
                            );
                            return Ok(true);
                        }
                        // The selector rejects an instant it does not select and
                        // one whose time cannot be read alike, so the second is
                        // told apart here, where it can be reported.
                        if let Err(reason) =
                            check_archived_time(&entry.requested_time, selector.timezone())
                        {
                            warn!(
                                "Skipped archived instant {} whose time cannot be read: {reason}",
                                entry.instant_file_name()
                            );
                            return Ok(true);
                        }
                        if let Ok(instant) = selector.try_create_instant(&entry.instant_file_name())
                        {
                            instants.push(instant);
                        }
                        Ok(true)
                    },
                )
                .await?;
                sort_and_dedup(&mut instants);
                if desc {
                    instants.reverse();
                }
                Ok(instants)
            }
            TimelineLayout::V2Archived => {
                let rows =
                    read_layout_two_archive(&self.storage, &self.get_archived_timeline_dir())
                        .await?;
                let mut instants = Vec::new();
                for row in rows {
                    match classify_archived_row(row, selector) {
                        ArchivedRow::Selected(instant) => instants.push(instant),
                        ArchivedRow::NotSelected => {}
                        ArchivedRow::Unsupported(reason) => debug!("{reason}"),
                        ArchivedRow::Unreadable(reason) => warn!("{reason}"),
                    }
                }
                sort_and_dedup(&mut instants);
                if desc {
                    instants.reverse();
                }
                Ok(instants)
            }
            _ => Ok(Vec::new()),
        }
    }

    /// The metadata of an instant on the archived timeline, as JSON with object
    /// keys sorted, or an empty string when the archived entry carries none:
    /// Java gives no content there, and on layout 1 an empty instant file on
    /// the active timeline reads the same.
    ///
    /// On layout 1 it is the archived entry's metadata field that Java's
    /// `ArchivedTimelineV1.getInstantDetails` reads. Archive files are read
    /// newest first and the read stops at the first entry that matches, so a
    /// recently archived instant is found without decoding the older files.
    ///
    /// On layout 2 it is the record in the LSM history entry's `metadata`
    /// payload, which hudi-cli's `show archived commits` renders. The history
    /// files whose name range holds the instant are read first, and every
    /// other file only when those miss it.
    ///
    /// # Errors
    ///
    /// When this is not an archived loader, when the archive cannot be read, or
    /// when no archived entry has the instant's time, action and state.
    pub(crate) async fn load_archived_instant_metadata_as_json(
        &self,
        instant: &Instant,
    ) -> Result<String> {
        let not_archived = || {
            CoreError::Timeline(format!(
                "Instant {} is not on the archived timeline",
                instant.file_name()
            ))
        };
        match self.layout {
            TimelineLayout::V1Archived => {}
            TimelineLayout::V2Archived => {
                // The history holds completed instants only.
                if instant.state != State::Completed {
                    return Err(not_archived());
                }
                let metadata = read_layout_two_archived_metadata(
                    &self.storage,
                    &self.get_archived_timeline_dir(),
                    &instant.requested_time,
                    instant.action.as_ref(),
                )
                .await?
                .ok_or_else(not_archived)?;
                return match metadata {
                    Some(payload) => layout_two_metadata_json(&payload, &instant.file_name()),
                    None => Ok(String::new()),
                };
            }
            TimelineLayout::V1Active | TimelineLayout::V2Active => {
                return Err(CoreError::Unsupported(
                    "Archived instant metadata is read only from an archived timeline.".to_string(),
                ));
            }
        }
        let mut found = None;
        visit_layout_one_archive(
            &self.hudi_configs,
            &self.storage,
            &self.get_archived_timeline_dir(),
            |entry| {
                if entry.requested_time == instant.requested_time
                    && entry.action == instant.action.as_ref()
                    && entry.state == instant.state
                {
                    found = Some(entry);
                    return Ok(false);
                }
                Ok(true)
            },
        )
        .await?;
        let entry = found.ok_or_else(not_archived)?;
        let Some(metadata) = entry.into_metadata_json()? else {
            return Ok(String::new());
        };
        serde_json::to_string(&metadata)
            .map_err(|e| CoreError::Timeline(format!("Failed to serialize metadata to JSON: {e}")))
    }

    /// Load instant metadata from storage and parse based on the layout version.
    ///
    /// Layout Version 1 (before table version 8): JSON format
    /// Layout Version 2 (v8+): Avro format
    ///
    /// Returns the metadata as a JSON Map for uniform processing.
    /// The raw bytes of one instant file.
    ///
    /// `load_instant_metadata` decodes commit metadata; a rollback, restore or
    /// plan is a different Avro record, so its reader needs the bytes rather
    /// than a decoded commit.
    pub(crate) async fn load_instant_bytes(&self, instant: &Instant) -> Result<Vec<u8>> {
        Ok(self.read_instant_file(instant).await?.to_vec())
    }

    /// Whether `instant`'s file can be kept: completed, and named with its
    /// completion time as the layout-2 active timeline names it.
    fn keeps_file_of(&self, instant: &Instant) -> bool {
        matches!(self.layout, TimelineLayout::V2Active)
            && instant.state == State::Completed
            && instant.completion_time.is_some()
    }

    /// The contents of `instant`'s file, read from storage unless kept.
    ///
    /// Read bytes are kept only when they end a whole Avro block: a store can
    /// list a file before its writer has closed it, and a short read kept
    /// would be served in place of the file for as long as it is listed.
    async fn read_instant_file(&self, instant: &Instant) -> Result<Bytes> {
        let path = instant.relative_path_with_base(&self.get_timeline_dir())?;
        if !self.keeps_file_of(instant) {
            return Ok(self.storage.get_file_data(path.as_str()).await?);
        }
        if let Some(bytes) = self.completed_instants.get(&path) {
            return Ok(bytes);
        }
        let bytes = self.storage.get_file_data(path.as_str()).await?;
        if bytes.len() <= COMPLETED_INSTANT_FILE_MAX_SIZE && ends_a_whole_avro_block(&bytes) {
            self.completed_instants.keep(path, bytes.clone());
        }
        Ok(bytes)
    }

    /// Keep the contents a write stored as `instant`'s file, so that reading
    /// the instant back does not fetch them.
    pub(crate) fn keep_written_instant_file(&self, instant: &Instant, bytes: Bytes) -> Result<()> {
        if self.keeps_file_of(instant) {
            let path = instant.relative_path_with_base(&self.get_timeline_dir())?;
            self.completed_instants.keep(path, bytes);
        }
        Ok(())
    }

    pub(crate) async fn load_instant_metadata(
        &self,
        instant: &Instant,
    ) -> Result<Map<String, Value>> {
        let bytes = self.read_instant_file(instant).await?;

        match self.layout {
            TimelineLayout::V1Active | TimelineLayout::V1Archived => {
                // Layout 1: JSON format
                serde_json::from_slice(&bytes).map_err(|e| {
                    CoreError::Timeline(format!("Failed to parse JSON commit metadata: {e}"))
                })
            }
            TimelineLayout::V2Active | TimelineLayout::V2Archived => {
                // Layout 2: Avro format — replace commits use a distinct Java schema.
                if instant.is_replacecommit() {
                    HoodieReplaceCommitMetadata::from_avro_bytes(&bytes)?.to_json_map()
                } else {
                    HoodieCommitMetadata::from_avro_bytes(&bytes)?.to_json_map()
                }
            }
        }
    }

    /// Load the contents of `instant`'s timeline file as a JSON string.
    ///
    /// An inflight or completed commit, delta commit or replace commit is
    /// decoded as commit metadata: layout 1 stores it as JSON and is returned
    /// as is, layout 2 stores it as Avro. Every other instant file Java writes
    /// as Avro (cleans, rollbacks, restores, savepoints, and the plans of
    /// requested replace commits and pending table services, on both layouts)
    /// carries its writer's schema, so it is decoded through that schema rather
    /// than a per-action struct, with every field it holds. A requested or
    /// inflight file with no contents gives an empty string: on both layouts
    /// those are the requested files of commits and delta commits, and the
    /// inflight files of table services (compactions, log compactions,
    /// clusterings, cleans, rollbacks and restores) and of savepoints. An
    /// inflight commit or delta commit is not empty: it holds the commit
    /// metadata the write recorded when it started. A completed file with no
    /// contents is decoded like any other, so on layout 2 it is an error.
    pub(crate) async fn load_instant_metadata_as_json(&self, instant: &Instant) -> Result<String> {
        let bytes = self.read_instant_file(instant).await?;
        if bytes.is_empty() && instant.state != State::Completed {
            return Ok(String::new());
        }
        // Requested commits hold no commit metadata: an empty file, or the
        // requested-replace plan of a replace commit.
        let is_commit_metadata = instant.state != State::Requested
            && matches!(
                instant.action,
                Action::Commit | Action::DeltaCommit | Action::ReplaceCommit
            );
        match self.layout {
            TimelineLayout::V1Active | TimelineLayout::V1Archived => {
                // JSON never starts with the Avro magic, so checking costs no
                // commit file anything.
                if bytes.starts_with(AVRO_CONTAINER_MAGIC) {
                    return avro_container_to_json(instant, &bytes);
                }
                String::from_utf8(bytes.to_vec()).map_err(|e| {
                    CoreError::Timeline(format!("Failed to convert JSON bytes to string: {e}"))
                })
            }
            TimelineLayout::V2Active | TimelineLayout::V2Archived => {
                if !is_commit_metadata {
                    avro_container_to_json(instant, &bytes)
                } else if instant.is_replacecommit() {
                    let metadata = HoodieReplaceCommitMetadata::from_avro_bytes(&bytes)?;
                    serde_json::to_string(&metadata).map_err(|e| {
                        CoreError::Timeline(format!("Failed to serialize metadata to JSON: {e}"))
                    })
                } else {
                    let metadata = HoodieCommitMetadata::from_avro_bytes(&bytes)?;
                    serde_json::to_string(&metadata).map_err(|e| {
                        CoreError::Timeline(format!("Failed to serialize metadata to JSON: {e}"))
                    })
                }
            }
        }
    }
}

/// Whether an archived instant's time can be read as the active timeline reads
/// one. It must be all digits, since anything else in the instant's file name
/// would be rejected by the selector for its form rather than selection. A
/// version-6 metadata table archives 20-digit times (a 17-digit time with an
/// operation suffix), which the date parser, like Java, reads by their prefix.
pub(crate) fn check_archived_time(time: &str, timezone: &str) -> std::result::Result<(), String> {
    if !time.bytes().all(|b| b.is_ascii_digit()) {
        return Err("not all digits".to_string());
    }
    Instant::parse_datetime(time, timezone)
        .map(|_| ())
        .map_err(|e| e.to_string())
}

/// Sort instants by time, state, requested time and action, then drop
/// duplicates; the total order puts equal instants next to each other, which
/// [`Vec::dedup`] needs.
pub(crate) fn sort_and_dedup(instants: &mut Vec<Instant>) {
    instants.sort_unstable_by(|a, b| {
        a.cmp(b)
            .then_with(|| a.requested_time.cmp(&b.requested_time))
            .then_with(|| a.action.as_ref().cmp(b.action.as_ref()))
    });
    instants.dedup();
}

/// The first bytes of an Avro object container file.
const AVRO_CONTAINER_MAGIC: &[u8] = b"Obj\x01";

/// The first record of the Avro object container `bytes`, as JSON.
///
/// Java's `TimelineMetadataUtils.deserializeAvroMetadata` likewise reads one
/// record and ignores any after it. Unions are written as their value, without
/// the branch name, which is how Avro's own `GenericData.toString` renders them.
/// A float that is not finite, which a plan's metrics can hold, is written as
/// the string Java prints for it, since JSON has no such number. The result
/// is the JSON value Java gives, not its text: keys are ordered by name.
fn avro_container_to_json(instant: &Instant, bytes: &[u8]) -> Result<String> {
    let file_name = instant.file_name();
    let mut reader = apache_avro::Reader::new(bytes).map_err(|e| {
        CoreError::Timeline(format!(
            "Instant file {file_name} is not an Avro container: {e}"
        ))
    })?;
    let value = reader
        .next()
        .ok_or_else(|| CoreError::Timeline(format!("Instant file {file_name} holds no record")))?
        .map_err(|e| {
            CoreError::Timeline(format!("Failed to read the record of {file_name}: {e}"))
        })?;
    let json = serde_json::Value::try_from(non_finite_floats_as_strings(value)).map_err(|e| {
        CoreError::Timeline(format!(
            "Failed to convert the record of {file_name} to JSON: {e}"
        ))
    })?;
    serde_json::to_string(&json).map_err(|e| {
        CoreError::Timeline(format!(
            "Failed to serialize the record of {file_name}: {e}"
        ))
    })
}

/// `value` with each NaN or infinite float replaced by Java's name for it.
fn non_finite_floats_as_strings(value: AvroValue) -> AvroValue {
    fn java_name(value: f64) -> String {
        match value {
            v if v.is_nan() => "NaN".to_string(),
            v if v > 0.0 => "Infinity".to_string(),
            _ => "-Infinity".to_string(),
        }
    }
    match value {
        AvroValue::Float(v) if !v.is_finite() => AvroValue::String(java_name(f64::from(v))),
        AvroValue::Double(v) if !v.is_finite() => AvroValue::String(java_name(v)),
        AvroValue::Union(branch, inner) => {
            AvroValue::Union(branch, Box::new(non_finite_floats_as_strings(*inner)))
        }
        AvroValue::Array(items) => AvroValue::Array(
            items
                .into_iter()
                .map(non_finite_floats_as_strings)
                .collect(),
        ),
        AvroValue::Map(entries) => AvroValue::Map(
            entries
                .into_iter()
                .map(|(key, value)| (key, non_finite_floats_as_strings(value)))
                .collect(),
        ),
        AvroValue::Record(fields) => AvroValue::Record(
            fields
                .into_iter()
                .map(|(name, value)| (name, non_finite_floats_as_strings(value)))
                .collect(),
        ),
        value => value,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HudiConfigs;
    use crate::config::table::HudiTableConfig;
    use std::collections::HashMap;

    /// A plan's metrics are doubles, and Java writes NaN and the infinities
    /// there; JSON has no such number, so they are read as Java's names for
    /// them rather than failing the whole instant.
    #[test]
    fn test_avro_container_to_json_writes_non_finite_floats_as_java_names() {
        let schema = apache_avro::Schema::parse_str(
            r#"{"type": "record", "name": "Plan", "fields": [
                {"name": "metrics", "type": {"type": "map", "values": "double"}},
                {"name": "ratio", "type": ["null", "float"]},
                {"name": "size", "type": "double"},
                {"name": "samples", "type": {"type": "array", "items": "double"}},
                {"name": "nested", "type": {"type": "record", "name": "Nested",
                    "fields": [{"name": "score", "type": "double"}]}}
            ]}"#,
        )
        .unwrap();
        let mut record = apache_avro::types::Record::new(&schema).unwrap();
        record.put(
            "metrics",
            AvroValue::Map(HashMap::from([
                ("nan".to_string(), AvroValue::Double(f64::NAN)),
                ("up".to_string(), AvroValue::Double(f64::INFINITY)),
                ("down".to_string(), AvroValue::Double(f64::NEG_INFINITY)),
            ])),
        );
        record.put(
            "ratio",
            AvroValue::Union(1, Box::new(AvroValue::Float(f32::NAN))),
        );
        record.put("size", 1.5f64);
        record.put(
            "samples",
            AvroValue::Array(vec![AvroValue::Double(f64::NAN), AvroValue::Double(2.0)]),
        );
        record.put(
            "nested",
            AvroValue::Record(vec![(
                "score".to_string(),
                AvroValue::Double(f64::INFINITY),
            )]),
        );
        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        writer.append(record).unwrap();
        let bytes = writer.into_inner().unwrap();
        let instant =
            <Instant as std::str::FromStr>::from_str("20240101000000000.compaction.requested")
                .unwrap();

        let json: Value =
            serde_json::from_str(&avro_container_to_json(&instant, &bytes).unwrap()).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "metrics": {"nan": "NaN", "up": "Infinity", "down": "-Infinity"},
                "ratio": "NaN",
                "size": 1.5,
                "samples": ["NaN", 2.0],
                "nested": {"score": "Infinity"}
            })
        );
    }

    /// Java writes only `.commits_.archive.*` logs to the layout-1 archive
    /// folder, so the archived loader takes no instant from an instant-named
    /// file there.
    #[tokio::test]
    async fn test_layout_one_archived_loader_takes_only_archive_logs() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path();
        std::fs::create_dir_all(base.join(".hoodie/archived")).unwrap();
        std::fs::write(base.join(".hoodie/archived/20240101000000000.commit"), "{}").unwrap();
        std::fs::write(base.join(".hoodie/20240301000000000.commit"), "{}").unwrap();

        // The crate's default and Java's `archived`, which every version-6
        // `hoodie.properties` carries, name the same folder.
        for folder in [None, Some("archived")] {
            let mut options = vec![(
                HudiTableConfig::BasePath.as_ref().to_string(),
                format!("file://{}", base.display()),
            )];
            if let Some(folder) = folder {
                options.push((
                    HudiTableConfig::ArchiveLogFolder.as_ref().to_string(),
                    folder.to_string(),
                ));
            }
            assert_no_archived_instants(Arc::new(HudiConfigs::new(options)), folder).await;
        }
    }

    /// A requested or inflight instant file with no contents reads as an
    /// empty string. A completed commit file with no contents, as a damaged
    /// write can leave, is not commit metadata and fails to decode on layout 2.
    #[tokio::test]
    async fn test_empty_instant_file_reads_as_empty_string_only_while_pending() {
        use std::str::FromStr;

        let dir = tempfile::tempdir().unwrap();
        let timeline_dir = dir.path().join(".hoodie/timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        let files = [
            "20240101000000000.deltacommit.requested",
            "20240102000000000.compaction.inflight",
            "20240103000000000_20240103000001000.commit",
        ];
        for file in files {
            std::fs::write(timeline_dir.join(file), "").unwrap();
        }
        let configs = Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath.as_ref().to_string(),
            format!("file://{}", dir.path().display()),
        )]));
        let storage = create_test_storage(configs.clone());
        let loader = TimelineLoader::new_layout_two_active(configs, storage);

        for pending in &files[..2] {
            let instant = Instant::from_str(pending).unwrap();
            let json = loader.load_instant_metadata_as_json(&instant).await;
            assert_eq!(json.unwrap(), "", "{pending}");
        }
        let completed = Instant::from_str(files[2]).unwrap();
        let result = loader.load_instant_metadata_as_json(&completed).await;
        assert!(result.is_err(), "{result:?}");
    }

    async fn assert_no_archived_instants(configs: Arc<HudiConfigs>, folder: Option<&str>) {
        use crate::timeline::selector::TimelineSelector;

        let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();

        // A window covering both instants, so exclusion cannot be an artifact of
        // the range.
        let selector = TimelineSelector::completed_commits_in_range(
            configs.clone(),
            Some("20240101000000000"),
            Some("20240401000000000"),
        )
        .unwrap();
        assert!(
            selector.has_time_filter(),
            "the archived timeline is only consulted for a time-filtered read"
        );

        let archived = TimelineLoader::new_layout_one_archived(configs.clone(), storage.clone());
        let found = archived
            .load_archived_instants(&selector, false)
            .await
            .unwrap();
        assert!(found.is_empty(), "{folder:?}: {found:?}");

        // An ACTIVE loader has no archived part and must return nothing.
        let active = TimelineLoader::new_layout_one_active(configs, storage);
        assert!(
            active
                .load_archived_instants(&selector, false)
                .await
                .unwrap()
                .is_empty(),
            "an active loader must not read the archive folder"
        );
    }

    fn create_test_configs() -> Arc<HudiConfigs> {
        let mut options = HashMap::new();
        options.insert(
            HudiTableConfig::BasePath.as_ref().to_string(),
            "/tmp/test".to_string(),
        );
        Arc::new(HudiConfigs::new(options))
    }

    fn create_test_storage(configs: Arc<HudiConfigs>) -> Arc<Storage> {
        Storage::new(Arc::new(HashMap::new()), configs).unwrap()
    }

    #[test]
    fn test_layout_one_active_directory() {
        let configs = create_test_configs();
        let storage = create_test_storage(configs.clone());
        let loader = TimelineLoader::new_layout_one_active(configs, storage);

        assert_eq!(loader.get_active_timeline_dir(), HUDI_METADATA_DIR);
        assert_eq!(loader.get_timeline_dir(), HUDI_METADATA_DIR);
    }

    #[test]
    fn test_layout_one_archived_directory() {
        let configs = create_test_configs();
        let storage = create_test_storage(configs.clone());
        let loader = TimelineLoader::new_layout_one_archived(configs, storage);

        // Default archived folder
        let expected = ".hoodie/archived";
        assert_eq!(loader.get_archived_timeline_dir(), expected);
        assert_eq!(loader.get_timeline_dir(), expected);
    }

    #[test]
    fn test_layout_two_active_directory() {
        let configs = create_test_configs();
        let storage = create_test_storage(configs.clone());
        let loader = TimelineLoader::new_layout_two_active(configs, storage);

        // Default timeline path
        let expected = format!("{HUDI_METADATA_DIR}/timeline");
        assert_eq!(loader.get_active_timeline_dir(), expected);
        assert_eq!(loader.get_timeline_dir(), expected);
    }

    #[test]
    fn test_layout_two_archived_directory() {
        let configs = create_test_configs();
        let storage = create_test_storage(configs.clone());
        let loader = TimelineLoader::new_layout_two_archived(configs, storage);

        // Default timeline path and history path
        let expected = format!("{HUDI_METADATA_DIR}/timeline/history");
        assert_eq!(loader.get_archived_timeline_dir(), expected);
        assert_eq!(loader.get_timeline_dir(), expected);
    }

    #[test]
    fn test_custom_archive_folder() {
        let mut options = HashMap::new();
        options.insert(
            HudiTableConfig::BasePath.as_ref().to_string(),
            "/tmp/test".to_string(),
        );
        options.insert(
            HudiTableConfig::ArchiveLogFolder.as_ref().to_string(),
            ".hoodie/custom_archive".to_string(),
        );
        let configs = Arc::new(HudiConfigs::new(options));
        let storage = create_test_storage(configs.clone());
        let loader = TimelineLoader::new_layout_one_archived(configs, storage);

        assert_eq!(loader.get_archived_timeline_dir(), ".hoodie/custom_archive");
    }

    #[test]
    fn test_check_archived_time_reads_what_the_active_timeline_reads() {
        // Seconds, milliseconds, and a metadata table's operation suffix.
        for time in [
            "20240101000000",
            "20240101000000000",
            "20240101000000000001",
        ] {
            assert_eq!(check_archived_time(time, "UTC"), Ok(()), "{time}");
        }
        // A valid date followed by what the date parser ignores, and digits that
        // are neither a date nor epoch milliseconds in range.
        for time in ["20240101000000_x", "99999999999999999"] {
            assert!(check_archived_time(time, "UTC").is_err(), "{time}");
        }
    }

    /// A name an object store lists for the history folder's own marker
    /// object, or any other stray file, is not an LSM timeline file.
    #[test]
    fn test_lsm_history_file_names() {
        for name in [
            "_version_",
            "manifest_3",
            "20240101000000000_20240102000000000_0.parquet",
        ] {
            assert!(is_lsm_history_file(name), "{name}");
        }
        for name in ["history", "_SUCCESS", "manifest", "version"] {
            assert!(!is_lsm_history_file(name), "{name}");
        }
    }

    /// Java writes `hoodie.archivelog.folder` relative to `.hoodie/`
    /// (`archived` in every version-6 `hoodie.properties`).
    #[test]
    fn test_layout_one_archive_folder_resolves_under_the_meta_folder() {
        for (folder, expected) in [
            ("archived", ".hoodie/archived"),
            ("/archived/", ".hoodie/archived"),
            (".hoodie/custom_archive", ".hoodie/custom_archive"),
            ("", ".hoodie"),
        ] {
            let configs = HudiConfigs::new([(
                HudiTableConfig::ArchiveLogFolder.as_ref().to_string(),
                folder.to_string(),
            )]);
            assert_eq!(layout_one_archive_dir(&configs), expected, "{folder:?}");
        }
    }

    #[test]
    fn test_custom_timeline_paths() {
        let mut options = HashMap::new();
        options.insert(
            HudiTableConfig::BasePath.as_ref().to_string(),
            "/tmp/test".to_string(),
        );
        options.insert(
            HudiTableConfig::TimelinePath.as_ref().to_string(),
            "custom_timeline".to_string(),
        );
        options.insert(
            HudiTableConfig::TimelineHistoryPath.as_ref().to_string(),
            "custom_history".to_string(),
        );
        let configs = Arc::new(HudiConfigs::new(options));
        let storage = create_test_storage(configs.clone());

        let loader = TimelineLoader::new_layout_two_active(configs.clone(), storage.clone());
        assert_eq!(
            loader.get_active_timeline_dir(),
            format!("{HUDI_METADATA_DIR}/custom_timeline")
        );

        let archived_loader = TimelineLoader::new_layout_two_archived(configs, storage);
        assert_eq!(
            archived_loader.get_archived_timeline_dir(),
            format!("{HUDI_METADATA_DIR}/custom_timeline/custom_history")
        );
    }

    /// A layout-2 loader over a counting store, with one completed and one
    /// requested instant file in its timeline.
    fn commit_file() -> Vec<u8> {
        HoodieCommitMetadata::default().to_avro_bytes().unwrap()
    }

    fn counted_layout_two_loader(
        dir: &std::path::Path,
    ) -> (
        TimelineLoader,
        Arc<crate::storage::counting::RequestCounts>,
        Instant,
        Instant,
    ) {
        use std::str::FromStr;
        std::fs::create_dir_all(dir.join(".hoodie/timeline")).unwrap();
        let completed = Instant::from_str("20240101000000000_20240101000001000.commit").unwrap();
        let requested = Instant::from_str("20240102000000000.commit.requested").unwrap();
        let timeline = dir.join(".hoodie/timeline");
        std::fs::write(timeline.join(completed.file_name()), commit_file()).unwrap();
        std::fs::write(timeline.join(requested.file_name()), "v1").unwrap();
        let base_url = Url::from_directory_path(dir).unwrap();
        let (storage, counts) =
            crate::storage::counting::CountingObjectStore::local_storage(base_url.clone());
        let configs = Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath.as_ref().to_string(),
            base_url.to_string(),
        )]));
        let loader = TimelineLoader::new_layout_two_active(configs, storage);
        (loader, counts, completed, requested)
    }

    #[tokio::test]
    async fn test_load_instant_bytes_reads_a_completed_instant_once() {
        let dir = tempfile::tempdir().unwrap();
        let (loader, counts, completed, requested) = counted_layout_two_loader(dir.path());
        let written = std::fs::read(
            dir.path()
                .join(".hoodie/timeline")
                .join(completed.file_name()),
        )
        .unwrap();

        for _ in 0..3 {
            assert!(loader.load_instant_bytes(&completed).await.unwrap() == written);
        }
        assert_eq!(counts.gets(), 1);
        // A clone shares what the loader has read.
        let clone = loader.clone();
        assert!(clone.load_instant_bytes(&completed).await.unwrap() == written);
        assert_eq!(counts.gets(), 1);

        // A pending instant's file may be replaced, so it is read every time.
        for expected in ["v1", "v2"] {
            let path = dir
                .path()
                .join(".hoodie/timeline")
                .join(requested.file_name());
            std::fs::write(path, expected).unwrap();
            assert_eq!(
                loader.load_instant_bytes(&requested).await.unwrap(),
                expected.as_bytes()
            );
        }
        assert_eq!(counts.gets(), 3);
    }

    /// A completed instant file read before its writer finished, empty, as a
    /// bare header or cut short, is not kept: once the file is whole, the
    /// same loader reads it from storage and keeps it then.
    #[tokio::test]
    async fn test_a_partial_completed_instant_file_is_not_kept() {
        let dir = tempfile::tempdir().unwrap();
        let (loader, counts, completed, _) = counted_layout_two_loader(dir.path());
        let path = dir
            .path()
            .join(".hoodie/timeline")
            .join(completed.file_name());
        let whole = commit_file();
        let schema = apache_avro::Schema::parse_str(r#""string""#).unwrap();
        let header = apache_avro::Writer::new(&schema, Vec::new())
            .into_inner()
            .unwrap();
        let partial: [&[u8]; 4] = [
            &[],
            &header,
            &whole[..whole.len() / 2],
            &whole[..whole.len() - 1],
        ];
        for (i, bytes) in partial.into_iter().enumerate() {
            std::fs::write(&path, bytes).unwrap();
            assert!(
                loader.load_instant_metadata(&completed).await.is_err(),
                "{i}"
            );
            assert!(
                loader.load_instant_bytes(&completed).await.unwrap() == bytes,
                "{i}"
            );
        }
        assert_eq!(counts.gets(), 8);

        std::fs::write(&path, &whole).unwrap();
        for _ in 0..2 {
            loader.load_instant_metadata(&completed).await.unwrap();
        }
        assert_eq!(counts.gets(), 9);
    }

    #[tokio::test]
    async fn test_keep_written_instant_file_serves_the_read_back() {
        use std::str::FromStr;
        let dir = tempfile::tempdir().unwrap();
        let (loader, counts, _, requested) = counted_layout_two_loader(dir.path());

        let written = Instant::from_str("20240103000000000_20240103000001000.commit").unwrap();
        loader
            .keep_written_instant_file(&written, Bytes::from_static(b"written"))
            .unwrap();
        assert_eq!(
            loader.load_instant_bytes(&written).await.unwrap(),
            b"written"
        );
        assert_eq!(counts.gets(), 0);

        // Only a completed instant is kept.
        loader
            .keep_written_instant_file(&requested, Bytes::from_static(b"kept?"))
            .unwrap();
        assert_eq!(loader.load_instant_bytes(&requested).await.unwrap(), b"v1");
        assert_eq!(counts.gets(), 1);
    }

    #[tokio::test]
    async fn test_completed_instant_files_keep_the_newest_and_skip_large_ones() {
        let files = CompletedInstantFiles::default();
        for i in 0..=COMPLETED_INSTANT_FILES_KEPT {
            files.keep(format!("instant-{i}"), Bytes::from(vec![i as u8]));
        }
        assert!(files.get("instant-0").is_none());
        assert_eq!(files.get("instant-1").unwrap().as_ref(), [1]);
        let newest = format!("instant-{COMPLETED_INSTANT_FILES_KEPT}");
        assert!(files.get(&newest).is_some());

        files.keep(
            "large".to_string(),
            Bytes::from(vec![0; COMPLETED_INSTANT_FILE_MAX_SIZE + 1]),
        );
        assert!(files.get("large").is_none());
        assert!(files.get(&newest).is_some());
    }

    #[test]
    fn test_layout_type_checks() {
        let configs = create_test_configs();
        let storage = create_test_storage(configs.clone());

        let v2_active = TimelineLoader::new_layout_two_active(configs.clone(), storage.clone());
        assert!(v2_active.is_layout_two_active());
        assert!(!v2_active.is_layout_two_archived());

        let v2_archived = TimelineLoader::new_layout_two_archived(configs, storage);
        assert!(!v2_archived.is_layout_two_active());
        assert!(v2_archived.is_layout_two_archived());
    }

    #[test]
    fn test_storage_access() {
        let configs = create_test_configs();
        let storage = create_test_storage(configs.clone());
        let storage_ptr = Arc::as_ptr(&storage);

        let loader = TimelineLoader::new_layout_one_active(configs, storage);

        // Verify storage is accessible and is the same instance
        assert_eq!(Arc::as_ptr(loader.storage()), storage_ptr);
    }

    /// Every action counts toward pending, and only instants with no completed
    /// file at all.
    ///
    /// Layout v1, where each instant is a plain `{ts}.{action}[.{state}]` file
    /// under `.hoodie`. The actions here are deliberately ones
    /// [`Action`](crate::timeline::instant::Action) cannot represent — a
    /// selector-based listing drops them before anything can count them, which
    /// is the whole reason this method parses file names itself.
    #[tokio::test]
    async fn pending_instants_span_every_action_and_exclude_the_completed() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path();
        std::fs::create_dir_all(base.join(".hoodie")).unwrap();

        for name in [
            "hoodie.properties",
            "20240101000000002.clean.requested.9ac2",
            "20240101000000002.clean.inflight.tmp",
            "20240101000000008.unknown",
            // Pending across multiple actions, including indexing.
            "20240101000000001.compaction.inflight",
            "20240101000000002.clean.requested",
            "20240101000000003.indexing.inflight",
            "20240101000000004.deltacommit.requested",
            // A legacy bare inflight, which means a commit.
            "20240101000000005.inflight",
            // Completed, and so not pending -- even though it also has the
            // requested and inflight files every completed instant leaves.
            "20240101000000006.commit",
            "20240101000000006.commit.inflight",
            "20240101000000006.commit.requested",
            // A completed clean, likewise not pending.
            "20240101000000007.clean",
            "20240101000000007.clean.requested",
        ] {
            std::fs::write(base.join(".hoodie").join(name), "{}").unwrap();
        }

        let configs = Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath.as_ref().to_string(),
            format!("file://{}", base.display()),
        )]));
        let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        let loader = TimelineLoader::new_layout_one_active(configs, storage);

        let files = loader.list_active_files().await.unwrap();
        let (pending, completed) = TimelineLoader::instant_times(&files);
        assert_eq!(
            completed,
            HashSet::from([
                "20240101000000006".to_string(),
                "20240101000000007".to_string()
            ])
        );
        assert_eq!(
            pending,
            [
                "20240101000000001",
                "20240101000000002",
                "20240101000000003",
                "20240101000000004",
                "20240101000000005",
            ]
            .into_iter()
            .map(str::to_string)
            .collect::<HashSet<String>>()
        );
    }

    /// Layout 2 appends the completion time to a completed instant's name, so
    /// the instant time is what precedes the `_`. Reading the whole
    /// `{ts}_{completionTs}` as the instant time would leave the completed
    /// instant's own requested file counted as pending forever.
    #[tokio::test]
    async fn a_layout_two_completed_instant_cancels_its_pending_files() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path();
        std::fs::create_dir_all(base.join(".hoodie/timeline")).unwrap();

        for name in [
            "20240101000000001_20240101000000009.deltacommit",
            "20240101000000001.deltacommit.inflight",
            "20240101000000001.deltacommit.requested",
            "20240101000000002.compaction.inflight",
            "20240101000000002_bad.commit",
            "20240101000000002_20240101000000010.commit.tmp",
        ] {
            std::fs::write(base.join(".hoodie/timeline").join(name), "{}").unwrap();
        }

        let configs = Arc::new(HudiConfigs::new([
            (
                HudiTableConfig::BasePath.as_ref().to_string(),
                format!("file://{}", base.display()),
            ),
            (
                HudiTableConfig::TimelineLayoutVersion.as_ref().to_string(),
                "2".to_string(),
            ),
        ]));
        let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        let loader = TimelineLoader::new_layout_two_active(configs, storage);

        let pending = loader.list_pending_instant_times().await.unwrap();
        assert_eq!(
            pending,
            ["20240101000000002"]
                .into_iter()
                .map(str::to_string)
                .collect::<HashSet<String>>(),
            "the completed delta commit must cancel its own requested/inflight files"
        );
    }
}
