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

//! The archived timeline of timeline layout 1, which tables before version 8
//! use: `.commits_.archive.*` log files under `.hoodie/<hoodie.archivelog.folder>`,
//! whose Avro data blocks hold one `HoodieArchivedMetaEntry` per instant state.
//!
//! Read the way Java's `ArchivedTimelineLoaderV1` and `ArchivedTimelineV1` read it.

use crate::Result;
use crate::config::HudiConfigs;
use crate::error::CoreError;
use crate::file_group::log_file::content::decode_avro_data_block_values;
use crate::file_group::log_file::log_block::BlockType;
use crate::file_group::log_file::reader::LogFileReader;
use crate::storage::Storage;
use crate::timeline::instant::State;
use crate::timeline::loader::LAYOUT_ONE_ARCHIVE_FILE_PREFIX;
use apache_avro::types::Value;
use log::{debug, warn};
use std::sync::Arc;

/// The plan Java writes before merging small archive files into one, naming the
/// merged file. A merge that failed leaves that file incomplete, and Java skips
/// it when it cannot be read.
const MERGE_ARCHIVE_PLAN_FILE: &str = "mergeArchivePlan";

/// How much of an archive file's block content its header walk keeps in hand,
/// so blocks beyond it are read one at a time rather than held together.
const ARCHIVE_FILE_RESIDENT_BUDGET: u64 = 16 * 1024 * 1024;

/// One archived instant state: a `HoodieArchivedMetaEntry` record.
#[derive(Debug)]
pub(crate) struct ArchivedEntry {
    pub(crate) requested_time: String,
    pub(crate) action: String,
    pub(crate) state: State,
    fields: Vec<(String, Value)>,
}

impl ArchivedEntry {
    /// The entry a record holds, or `None` for one in a state this crate does
    /// not model (Java's `NIL`).
    fn from_record(record: Value) -> Result<Option<Self>> {
        let Value::Record(fields) = record else {
            return Err(CoreError::Timeline(format!(
                "Archived timeline entry is not a record: {record:?}"
            )));
        };
        let requested_time = string_field(&fields, "commitTime")
            .ok_or_else(|| CoreError::Timeline("Archived timeline entry has no commitTime".into()))?
            .to_string();
        let action = string_field(&fields, "actionType")
            .ok_or_else(|| {
                CoreError::Timeline(format!(
                    "Archived timeline entry {requested_time} has no actionType"
                ))
            })?
            .to_string();
        // An entry written before the state was recorded is a completed one.
        let state = match string_field(&fields, "actionState") {
            None | Some("COMPLETED") => State::Completed,
            Some("REQUESTED") => State::Requested,
            Some("INFLIGHT") => State::Inflight,
            Some("NIL") => {
                debug!("Skipped archived entry {requested_time} {action} in state NIL");
                return Ok(None);
            }
            Some(other) => {
                return Err(CoreError::Timeline(format!(
                    "Archived timeline entry {requested_time} {action} has unknown state {other}"
                )));
            }
        };
        Ok(Some(Self {
            requested_time,
            action,
            state,
            fields,
        }))
    }

    /// The name of the active timeline file this entry's instant had, which is
    /// how a [`TimelineSelector`](crate::timeline::selector::TimelineSelector)
    /// takes instants.
    pub(crate) fn instant_file_name(&self) -> String {
        match self.state {
            State::Completed => format!("{}.{}", self.requested_time, self.action),
            _ => format!(
                "{}.{}.{}",
                self.requested_time,
                self.action,
                self.state.as_ref()
            ),
        }
    }

    /// The entry's metadata as JSON, `None` when it carries none.
    ///
    /// The field per action is Java's `ArchivedTimelineV1.getMetadataKey`. Java
    /// renders it with Avro's `GenericRecord.toString` after resolving it to its
    /// own reader schema; this renders it with the writer's schema, so fields a
    /// later schema added are absent rather than defaulted. Object keys are
    /// sorted, bytes become arrays of numbers, and a NaN or infinite number
    /// becomes the string Java prints for it. A compaction plan, which Java
    /// keeps as Avro bytes, is rendered as JSON too.
    pub(crate) fn into_metadata_json(self) -> Result<Option<serde_json::Value>> {
        let key = match self.action.as_str() {
            "clean" => "hoodieCleanMetadata",
            "commit" | "deltacommit" => "hoodieCommitMetadata",
            "rollback" => "hoodieRollbackMetadata",
            "savepoint" => "hoodieSavePointMetadata",
            "compaction" | "logcompaction" => "hoodieCompactionPlan",
            "replacecommit" if self.state == State::Requested => "hoodieRequestedReplaceMetadata",
            "replacecommit" => "hoodieReplaceCommitMetadata",
            "indexing" => "hoodieIndexCommitMetadata",
            _ => return Ok(None),
        };
        let Some(value) = self
            .fields
            .into_iter()
            .find_map(|(name, value)| (name == key).then_some(value))
        else {
            return Ok(None);
        };
        if matches!(&value, Value::Null)
            || matches!(&value, Value::Union(_, inner) if **inner == Value::Null)
        {
            return Ok(None);
        }
        let mut value = value;
        non_finite_as_string(&mut value);
        serde_json::Value::try_from(value).map(Some).map_err(|e| {
            CoreError::Timeline(format!(
                "Failed to render {key} of archived instant {} {} as JSON: {e}",
                self.requested_time, self.action
            ))
        })
    }
}

/// Replace each NaN or infinite number in `value` with the string Java's
/// `Double.toString` gives it, since JSON has no such numbers.
fn non_finite_as_string(value: &mut Value) {
    let non_finite = match value {
        Value::Double(d) if !d.is_finite() => Some(*d),
        Value::Float(f) if !f.is_finite() => Some(f64::from(*f)),
        _ => None,
    };
    if let Some(n) = non_finite {
        let text = if n.is_nan() {
            "NaN"
        } else if n > 0.0 {
            "Infinity"
        } else {
            "-Infinity"
        };
        *value = Value::String(text.to_string());
        return;
    }
    match value {
        Value::Union(_, inner) => non_finite_as_string(inner),
        Value::Array(items) => items.iter_mut().for_each(non_finite_as_string),
        Value::Map(entries) => entries.values_mut().for_each(non_finite_as_string),
        Value::Record(fields) => fields
            .iter_mut()
            .for_each(|(_, field)| non_finite_as_string(field)),
        _ => {}
    }
}

/// A string field of a record, through its `["null", "string"]` union.
fn string_field<'a>(fields: &'a [(String, Value)], name: &str) -> Option<&'a str> {
    let (_, value) = fields.iter().find(|(field, _)| field == name)?;
    match value {
        Value::String(s) => Some(s),
        Value::Union(_, inner) => match inner.as_ref() {
            Value::String(s) => Some(s),
            _ => None,
        },
        _ => None,
    }
}

/// The version a Java archive file name `.commits_.archive.<version>_<write token>`
/// carries, by which Java's `ArchiveFileVersionComparator` orders the files: 0
/// when the name carries none, or one that overflows Java's `int`.
fn archive_file_version(name: &str) -> i32 {
    name.strip_prefix(LAYOUT_ONE_ARCHIVE_FILE_PREFIX)
        .and_then(|rest| rest.strip_prefix('.'))
        .map(|rest| {
            let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
            rest[..digits].parse().unwrap_or(0)
        })
        .unwrap_or(0)
}

/// Archive file names in the order Java reads them: highest version first. An
/// archival run appends to the newest file or rolls over to a new version, so
/// short of a merge of small files (whose output takes a new version) newer
/// files hold newer instants, and a lookup of a recently archived instant
/// stops after the files that hold it. An entry in two files is a merge's copy
/// of itself, so the order never changes which copy is read. Names of one
/// version keep their listed (name) order, as Java's stable sort keeps them.
fn sort_newest_first(names: &mut [String]) {
    names.sort_by(|a, b| {
        archive_file_version(b)
            .cmp(&archive_file_version(a))
            .then_with(|| a.cmp(b))
    });
}

/// Visit every entry of the layout-1 archive in `dir`, newest file first (see
/// [`sort_newest_first`]), until `visit` returns `false`.
///
/// Only `.commits_.archive*` files are read, so a folder shared with other files
/// (the active timeline's own, when the folder resolves to `.hoodie`) is never
/// read as archive. A file that is empty holds no entries. As in Java, blocks
/// other than Avro data blocks are skipped, which includes a corrupt block the
/// log reader recovered from; a file that cannot be read fails the read, unless
/// it is the incomplete output of a merge the merge plan names.
pub(crate) async fn visit_layout_one_archive(
    hudi_configs: &Arc<HudiConfigs>,
    storage: &Arc<Storage>,
    dir: &str,
    mut visit: impl FnMut(ArchivedEntry) -> Result<bool>,
) -> Result<()> {
    let mut names: Vec<String> = storage
        .list_files(Some(dir))
        .await?
        .into_iter()
        .map(|file| file.name)
        .filter(|name| name.starts_with(LAYOUT_ONE_ARCHIVE_FILE_PREFIX))
        .collect();
    sort_newest_first(&mut names);

    for name in names {
        let path = format!("{dir}/{name}");
        match read_archive_file(hudi_configs, storage, &path, &mut visit).await {
            Ok(Ok(true)) => {}
            Ok(Ok(false)) => return Ok(()),
            Ok(Err(visit_error)) => return Err(visit_error),
            Err(e) if is_incomplete_merge_output(storage, dir, &name).await => {
                warn!("Skipped archive file {path} that an unfinished merge left: {e}");
            }
            Err(e) => {
                return Err(CoreError::Timeline(format!(
                    "Failed to read archive file {path}: {e}"
                )));
            }
        }
    }
    Ok(())
}

/// Visit the entries of one archive file block by block, so only one block's
/// decoded entries are held at a time. The outer error is a failure to read the
/// file; the inner result is what `visit` returned, `false` to stop.
async fn read_archive_file(
    hudi_configs: &Arc<HudiConfigs>,
    storage: &Arc<Storage>,
    path: &str,
    visit: &mut impl FnMut(ArchivedEntry) -> Result<bool>,
) -> Result<Result<bool>> {
    let mut reader =
        LogFileReader::new_streaming(hudi_configs.clone(), storage.clone(), path).await?;
    let mut budget = ARCHIVE_FILE_RESIDENT_BUDGET;
    let blocks = reader.read_all_blocks_metadata_only(&mut budget).await?;
    for mut block in blocks {
        if block.block_type != BlockType::AvroData {
            debug!(
                "Skipped a {:?} block in archive file {path}",
                block.block_type
            );
            continue;
        }
        let content = block.take_content_bytes().await?;
        let mut entries = Vec::new();
        for record in decode_avro_data_block_values(&content, &block.format_version, &block.header)?
        {
            entries.extend(ArchivedEntry::from_record(record)?);
        }
        for entry in entries {
            match visit(entry) {
                Ok(true) => {}
                stop_or_error => return Ok(stop_or_error),
            }
        }
    }
    Ok(Ok(true))
}

/// Whether `name` is the merged file the archive folder's merge plan names. Any
/// failure to read the plan answers no, so the file's own error is reported.
async fn is_incomplete_merge_output(storage: &Storage, dir: &str, name: &str) -> bool {
    let Ok(bytes) = storage
        .get_file_data(&format!("{dir}/{MERGE_ARCHIVE_PLAN_FILE}"))
        .await
    else {
        return false;
    };
    let Ok(mut records) = apache_avro::Reader::new(bytes.as_ref()) else {
        return false;
    };
    let Some(Ok(Value::Record(fields))) = records.next() else {
        return false;
    };
    string_field(&fields, "mergedArchiveFileName")
        .is_some_and(|merged| !merged.is_empty() && merged.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::internal::HudiInternalConfig::TimelineArchivedReadEnabled;
    use crate::config::table::HudiTableConfig;
    use crate::timeline::Timeline;
    use crate::timeline::instant::Instant;
    use crate::timeline::loader::TimelineLoader;
    use crate::timeline::selector::TimelineSelector;
    use serde_json::Value as Json;
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::str::FromStr;

    /// Java-written archive files of a table-version-6 MOR table (delta commits,
    /// a replace commit, a compaction completing as a commit) and COW table (two
    /// cleans), with what Java's `ArchivedTimelineV1` reads from them. Java keeps
    /// a compaction plan as Avro bytes (`metadata_avro_bytes`); its `metadata`
    /// is what Java prints for those bytes decoded as a `HoodieCompactionPlan`
    /// (`HoodieAvroUtils.bytesToAvro(bytes, HoodieCompactionPlan.getClassSchema())`,
    /// printed by Hudi 1.1.1).
    fn fixture_dir() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/timeline/layout_one_archive")
    }

    fn fixture_file(name: &str) -> Vec<u8> {
        std::fs::read(fixture_dir().join(name)).unwrap()
    }

    /// An active timeline commit file, long enough that reading it as a log
    /// file fails rather than reads as empty.
    const ACTIVE_COMMIT: &[u8] =
        br#"{"partitionToWriteStats":{},"compacted":false,"extraMetadata":{}}"#;

    const MOR_FILES: [&str; 2] = [
        "mor/.commits_.archive.2_1-0-1",
        "mor/.commits_.archive.4_1-0-1",
    ];
    const COW_FILE: &str = "cow/.commits_.archive.3_1-0-1";

    #[derive(Debug)]
    struct JavaEntry {
        archive: String,
        key: (String, String, State),
        /// `None` for an entry with no metadata.
        metadata: Option<Json>,
    }

    fn java_entries(archive: Option<&str>) -> Vec<JavaEntry> {
        let golden: Json =
            serde_json::from_slice(&fixture_file("java_archived_timeline.json")).unwrap();
        golden
            .as_array()
            .unwrap()
            .iter()
            .map(|row| {
                let state = match row["state"].as_str().unwrap() {
                    "REQUESTED" => State::Requested,
                    "INFLIGHT" => State::Inflight,
                    "COMPLETED" => State::Completed,
                    other => panic!("state {other}"),
                };
                JavaEntry {
                    archive: row["archive"].as_str().unwrap().to_string(),
                    key: (
                        row["requested_time"].as_str().unwrap().to_string(),
                        row["action"].as_str().unwrap().to_string(),
                        state,
                    ),
                    metadata: row.get("metadata").cloned().filter(|m| !m.is_null()),
                }
            })
            .filter(|entry| archive.is_none_or(|a| a == entry.archive))
            .collect()
    }

    fn sorted_keys<'a>(
        keys: impl Iterator<Item = &'a (String, String, State)>,
    ) -> Vec<(String, String, State)> {
        let mut keys: Vec<_> = keys.cloned().collect();
        keys.sort();
        keys
    }

    fn key_of(instant: &Instant) -> (String, String, State) {
        (
            instant.requested_time.clone(),
            instant.action.as_ref().to_string(),
            instant.state.clone(),
        )
    }

    /// A table directory holding `files` (relative path, bytes).
    fn table_with(files: &[(&str, Vec<u8>)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        for (path, bytes) in files {
            let path = dir.path().join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, bytes).unwrap();
        }
        dir
    }

    fn configs_for(dir: &tempfile::TempDir, extra: &[(&str, &str)]) -> Arc<HudiConfigs> {
        let mut options = vec![(
            HudiTableConfig::BasePath.as_ref().to_string(),
            format!("file://{}", dir.path().display()),
        )];
        options.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        Arc::new(HudiConfigs::new(options))
    }

    fn archived_loader(configs: &Arc<HudiConfigs>) -> TimelineLoader {
        let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        TimelineLoader::new_layout_one_archived(configs.clone(), storage)
    }

    fn every_instant(configs: &Arc<HudiConfigs>) -> TimelineSelector {
        TimelineSelector::actions_in_range(&[], &[], configs.clone(), None, None).unwrap()
    }

    fn all_fixture_files(dir: &str) -> Vec<(String, Vec<u8>)> {
        MOR_FILES
            .iter()
            .chain([&COW_FILE])
            .map(|f| {
                let name = Path::new(f).file_name().unwrap().to_str().unwrap();
                (format!("{dir}/{name}"), fixture_file(f))
            })
            .collect()
    }

    /// Asserts the loader returns exactly Java's entries, each with Java's metadata.
    async fn assert_matches_java(
        loader: &TimelineLoader,
        selector: &TimelineSelector,
        java: &[JavaEntry],
    ) {
        let instants = loader
            .load_archived_instants(selector, false)
            .await
            .unwrap();
        assert_eq!(
            sorted_keys(instants.iter().map(key_of).collect::<Vec<_>>().iter()),
            sorted_keys(java.iter().map(|e| &e.key)),
        );
        for instant in &instants {
            let expected = java.iter().find(|e| e.key == key_of(instant)).unwrap();
            let json = loader
                .load_archived_instant_metadata_as_json(instant)
                .await
                .unwrap();
            match &expected.metadata {
                Some(metadata) => assert_eq!(
                    serde_json::from_str::<Json>(&json).unwrap(),
                    *metadata,
                    "metadata of {:?}",
                    expected.key
                ),
                // Java gives no content, as an empty active instant file reads.
                None => assert_eq!(json, "", "metadata of {:?}", expected.key),
            }
        }
    }

    #[tokio::test]
    async fn test_load_archived_instants_matches_java_in_every_archive_folder() {
        // The crate's default, what a 0.x writer declares, what a 1.x writer
        // declares on a version-6 table.
        for (folder, dir) in [
            (None, ".hoodie/archived"),
            (Some("archived"), ".hoodie/archived"),
            (Some("history"), ".hoodie/history"),
        ] {
            let mut files = all_fixture_files(dir);
            // Neither is an archive file, so neither may be read as one.
            files.push((
                format!("{dir}/20230101000000000.commit"),
                ACTIVE_COMMIT.to_vec(),
            ));
            files.push((
                ".hoodie/20240101000000000.commit".to_string(),
                ACTIVE_COMMIT.to_vec(),
            ));
            let files: Vec<(&str, Vec<u8>)> =
                files.iter().map(|(p, b)| (p.as_str(), b.clone())).collect();
            let table = table_with(&files);
            let extra: Vec<(&str, &str)> = folder
                .map(|f| vec![(HudiTableConfig::ArchiveLogFolder.as_ref(), f)])
                .unwrap_or_default();
            let configs = configs_for(&table, &extra);
            assert_matches_java(
                &archived_loader(&configs),
                &every_instant(&configs),
                &java_entries(None),
            )
            .await;

            // An active loader has no archived part.
            let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
            let active = TimelineLoader::new_layout_one_active(configs.clone(), storage);
            assert!(
                active
                    .load_archived_instants(&every_instant(&configs), false)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
    }

    /// An empty `hoodie.archivelog.folder` resolves to `.hoodie` itself, where
    /// the active timeline's instant files must not come back as archived ones.
    #[tokio::test]
    async fn test_archive_in_the_meta_folder_returns_no_active_instants() {
        let mut files = all_fixture_files(".hoodie");
        for name in [
            "20250101000000000.commit.requested",
            "20250101000000000.inflight",
            "20250101000000000.commit",
        ] {
            files.push((format!(".hoodie/{name}"), ACTIVE_COMMIT.to_vec()));
        }
        let files: Vec<(&str, Vec<u8>)> =
            files.iter().map(|(p, b)| (p.as_str(), b.clone())).collect();
        let table = table_with(&files);
        let configs = configs_for(&table, &[(HudiTableConfig::ArchiveLogFolder.as_ref(), "")]);
        assert_matches_java(
            &archived_loader(&configs),
            &every_instant(&configs),
            &java_entries(None),
        )
        .await;
    }

    #[test]
    fn test_archive_file_version_reads_as_java_does() {
        assert_eq!(archive_file_version(".commits_.archive.12_1-0-1"), 12);
        assert_eq!(archive_file_version(".commits_.archive.2"), 2);
        assert_eq!(archive_file_version(".commits_.archive"), 0);
        assert_eq!(archive_file_version(".commits_.archiveX"), 0);
        assert_eq!(archive_file_version(".commits_.archive._1-0-1"), 0);
        // Java's `Integer.parseInt` fails past `int`, and the version reads as 0.
        assert_eq!(
            archive_file_version(".commits_.archive.2147483647_1"),
            i32::MAX
        );
        assert_eq!(archive_file_version(".commits_.archive.2147483648_1"), 0);
    }

    #[test]
    fn test_sort_newest_first_orders_as_java_comparator() {
        let mut names: Vec<String> = [
            ".commits_.archive.2_1-0-1",
            ".commits_.archive.10_1-0-1",
            ".commits_.archive",
            ".commits_.archive.10_0-0-1",
            ".commits_.archive.9_1-0-1",
            ".commits_.archive.99999999999_1-0-1",
        ]
        .map(String::from)
        .to_vec();
        sort_newest_first(&mut names);
        assert_eq!(
            names,
            [
                // Versions descending; one version's files by name.
                ".commits_.archive.10_0-0-1",
                ".commits_.archive.10_1-0-1",
                ".commits_.archive.9_1-0-1",
                ".commits_.archive.2_1-0-1",
                // No version, or one past Java's `int`: version 0, by name.
                ".commits_.archive",
                ".commits_.archive.99999999999_1-0-1",
            ]
        );
    }

    /// The lookup reads the newest file first and stops at the entry, so an
    /// older file it never needed cannot fail it; an entry only the older file
    /// holds still reaches it, and its error.
    #[tokio::test]
    async fn test_metadata_lookup_stops_at_the_newest_file_holding_the_entry() {
        let table = table_with(&[
            (
                ".hoodie/archived/.commits_.archive.1_1-0-1",
                b"not a log file".to_vec(),
            ),
            (
                ".hoodie/archived/.commits_.archive.2_1-0-1",
                fixture_file(COW_FILE),
            ),
        ]);
        let configs = configs_for(&table, &[]);
        let loader = archived_loader(&configs);
        for entry in java_entries(Some("cow")) {
            let (time, action, state) = &entry.key;
            let file_name = match state {
                State::Completed => format!("{time}.{action}"),
                _ => format!("{time}.{action}.{}", state.as_ref()),
            };
            let instant = Instant::from_str(&file_name).unwrap();
            let json = loader
                .load_archived_instant_metadata_as_json(&instant)
                .await
                .unwrap();
            assert_eq!(
                entry.metadata,
                (!json.is_empty()).then(|| serde_json::from_str(&json).unwrap()),
                "{file_name}"
            );
        }
        let not_in_newer = Instant::from_str("20200101000000000.commit").unwrap();
        let err = loader
            .load_archived_instant_metadata_as_json(&not_in_newer)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(".commits_.archive.1_1-0-1") && err.contains("Invalid magic"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_missing_or_empty_archive_has_no_instants() {
        let missing = table_with(&[(".hoodie/hoodie.properties", Vec::new())]);
        let empty = table_with(&[(".hoodie/archived/.commits_.archive.1_1-0-1", Vec::new())]);
        for table in [missing, empty] {
            let configs = configs_for(&table, &[]);
            let found = archived_loader(&configs)
                .load_archived_instants(&every_instant(&configs), false)
                .await
                .unwrap();
            assert!(found.is_empty(), "{found:?}");
        }
    }

    /// A file a writer stopped in the middle of: its last block is corrupt, and
    /// the blocks before it are still read, as Java reads them.
    #[tokio::test]
    async fn test_truncated_last_block_is_skipped() {
        let mut bytes = fixture_file(COW_FILE);
        let complete = bytes.len();
        bytes.extend_from_slice(&fixture_file(MOR_FILES[0])[..200]);
        assert!(bytes.len() > complete);
        let table = table_with(&[(".hoodie/archived/.commits_.archive.1_1-0-1", bytes)]);
        let configs = configs_for(&table, &[]);
        assert_matches_java(
            &archived_loader(&configs),
            &every_instant(&configs),
            &java_entries(Some("cow")),
        )
        .await;
    }

    /// The offset of an Avro data block's record count: after the magic, the
    /// block length, the format version, the block type, the header and the
    /// content length.
    fn record_count_offset(file: &[u8]) -> usize {
        let be32 = |at: usize| u32::from_be_bytes(file[at..at + 4].try_into().unwrap()) as usize;
        let mut pos = 6 + 8 + 4 + 4;
        let entries = be32(pos);
        pos += 4;
        for _ in 0..entries {
            pos += 4;
            pos += 4 + be32(pos);
        }
        pos + 8 + 4
    }

    #[tokio::test]
    async fn test_unreadable_archive_file_fails_the_read() {
        let mut more_records = fixture_file(COW_FILE);
        let at = record_count_offset(&more_records);
        let count = u32::from_be_bytes(more_records[at..at + 4].try_into().unwrap());
        assert_eq!(count, 6, "the COW fixture holds six entries");
        more_records[at..at + 4].copy_from_slice(&(count + 1).to_be_bytes());
        for (bytes, symptom) in [
            (b"not a log file".to_vec(), "Invalid magic"),
            (more_records, "failed to fill whole buffer"),
        ] {
            let table = table_with(&[
                (
                    ".hoodie/archived/.commits_.archive.1_1-0-1",
                    fixture_file(MOR_FILES[0]),
                ),
                (".hoodie/archived/.commits_.archive.2_1-0-1", bytes),
            ]);
            let configs = configs_for(&table, &[]);
            let err = archived_loader(&configs)
                .load_archived_instants(&every_instant(&configs), false)
                .await
                .unwrap_err()
                .to_string();
            assert!(
                err.contains(".hoodie/archived/.commits_.archive.2_1-0-1") && err.contains(symptom),
                "{err}"
            );
        }
    }

    /// Hudi 0.10.1 and earlier stamp an Avro data block version 1, with the same
    /// layout as later versions (version, record count, records), and Java still
    /// reads such archive files. Version 0 was never written with a record count
    /// and stays refused.
    #[tokio::test]
    async fn test_archive_block_version_1_reads_as_java_does() {
        let mut bytes = fixture_file(COW_FILE);
        let at = record_count_offset(&bytes) - 4;
        let version = u32::from_be_bytes(bytes[at..at + 4].try_into().unwrap());
        assert_eq!(version, 3, "the COW fixture's first block is version 3");
        for (rewritten, readable) in [(1u32, true), (0, false)] {
            bytes[at..at + 4].copy_from_slice(&rewritten.to_be_bytes());
            let table =
                table_with(&[(".hoodie/archived/.commits_.archive.1_1-0-1", bytes.clone())]);
            let configs = configs_for(&table, &[]);
            let loader = archived_loader(&configs);
            if readable {
                assert_matches_java(
                    &loader,
                    &every_instant(&configs),
                    &java_entries(Some("cow")),
                )
                .await;
            } else {
                let err = loader
                    .load_archived_instants(&every_instant(&configs), false)
                    .await
                    .unwrap_err()
                    .to_string();
                assert!(err.contains("Avro data block version V0"), "{err}");
            }
        }
    }

    /// A merge plan, as Java's archiver writes it before merging small archive
    /// files, naming `merged`.
    fn merge_plan(merged: &str) -> Vec<u8> {
        let schema = apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"HoodieMergeArchiveFilePlan","namespace":"org.apache.hudi.avro.model",
                "fields":[{"name":"version","type":["int","null"],"default":1},
                          {"name":"candidate","type":["null",{"type":"array","items":"string"}],"default":null},
                          {"name":"mergedArchiveFileName","type":["null","string"],"default":null}]}"#,
        )
        .unwrap();
        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        writer
            .append(Value::Record(vec![
                ("version".into(), Value::Union(0, Box::new(Value::Int(1)))),
                ("candidate".into(), Value::Union(0, Box::new(Value::Null))),
                (
                    "mergedArchiveFileName".into(),
                    Value::Union(1, Box::new(Value::String(merged.into()))),
                ),
            ]))
            .unwrap();
        writer.into_inner().unwrap()
    }

    #[tokio::test]
    async fn test_incomplete_merge_output_is_skipped_only_when_the_plan_names_it() {
        let broken = ".commits_.archive.3_1-0-1";
        for (named, readable) in [(broken, true), (".commits_.archive.9_1-0-1", false)] {
            let table = table_with(&[
                (
                    ".hoodie/archived/.commits_.archive.1_1-0-1",
                    fixture_file(COW_FILE),
                ),
                (
                    &format!(".hoodie/archived/{broken}"),
                    b"not a log file".to_vec(),
                ),
                (".hoodie/archived/mergeArchivePlan", merge_plan(named)),
            ]);
            let configs = configs_for(&table, &[]);
            let loader = archived_loader(&configs);
            if readable {
                assert_matches_java(
                    &loader,
                    &every_instant(&configs),
                    &java_entries(Some("cow")),
                )
                .await;
            } else {
                let err = loader
                    .load_archived_instants(&every_instant(&configs), false)
                    .await
                    .unwrap_err();
                assert!(err.to_string().contains(broken), "{err}");
            }
        }
    }

    /// A merge leaves its source files in place until it finishes, so the same
    /// entry can be in two files; Java keeps one, as a set of instants.
    #[tokio::test]
    async fn test_entry_archived_twice_is_returned_once() {
        let table = table_with(&[
            (
                ".hoodie/archived/.commits_.archive.1_1-0-1",
                fixture_file(COW_FILE),
            ),
            (
                ".hoodie/archived/.commits_.archive.2_1-0-1",
                fixture_file(COW_FILE),
            ),
        ]);
        let configs = configs_for(&table, &[]);
        let found = archived_loader(&configs)
            .load_archived_instants(&every_instant(&configs), false)
            .await
            .unwrap();
        assert_eq!(found.iter().map(key_of).collect::<Vec<_>>(), {
            let mut keys: Vec<_> = java_entries(Some("cow"))
                .into_iter()
                .map(|e| e.key)
                .collect();
            keys.sort_by(|a, b| a.0.cmp(&b.0).then(a.2.cmp(&b.2)));
            keys
        });
    }

    fn entry_record(commit_time: Option<&str>, action_state: Option<&str>) -> Value {
        let optional = |value: Option<&str>| match value {
            Some(v) => Value::Union(1, Box::new(Value::String(v.into()))),
            None => Value::Union(0, Box::new(Value::Null)),
        };
        Value::Record(vec![
            ("commitTime".into(), optional(commit_time)),
            ("actionType".into(), optional(Some("commit"))),
            ("actionState".into(), optional(action_state)),
        ])
    }

    #[test]
    fn test_entry_state_follows_java() {
        let state = |action_state| {
            ArchivedEntry::from_record(entry_record(Some("20240101000000000"), action_state))
                .map(|entry| entry.map(|e| e.state))
        };
        // Written before the state was recorded: completed.
        assert_eq!(state(None).unwrap(), Some(State::Completed));
        assert_eq!(state(Some("COMPLETED")).unwrap(), Some(State::Completed));
        assert_eq!(state(Some("REQUESTED")).unwrap(), Some(State::Requested));
        assert_eq!(state(Some("INFLIGHT")).unwrap(), Some(State::Inflight));
        assert_eq!(state(Some("NIL")).unwrap(), None);
        assert!(
            state(Some("DONE"))
                .unwrap_err()
                .to_string()
                .contains("unknown state DONE")
        );

        let err = ArchivedEntry::from_record(entry_record(None, None)).unwrap_err();
        assert!(err.to_string().contains("no commitTime"), "{err}");
        assert!(ArchivedEntry::from_record(Value::Null).is_err());
    }

    #[test]
    fn test_entry_without_metadata_field_or_with_unknown_action_has_none() {
        let entry = ArchivedEntry::from_record(entry_record(Some("20240101000000000"), None))
            .unwrap()
            .unwrap();
        assert_eq!(entry.instant_file_name(), "20240101000000000.commit");
        assert_eq!(entry.into_metadata_json().unwrap(), None);
    }

    #[tokio::test]
    async fn test_selector_bounds_archived_instants() {
        let files = all_fixture_files(".hoodie/archived");
        let files: Vec<(&str, Vec<u8>)> =
            files.iter().map(|(p, b)| (p.as_str(), b.clone())).collect();
        let table = table_with(&files);
        let configs = configs_for(&table, &[]);
        let java = java_entries(Some("mor"));
        let mut completed_deltas: Vec<&str> = java
            .iter()
            .filter(|e| e.key.1 == "deltacommit" && e.key.2 == State::Completed)
            .map(|e| e.key.0.as_str())
            .collect();
        completed_deltas.sort();
        assert_eq!(completed_deltas.len(), 3);
        // From the first delta commit up to, not including, the last one.
        let selector = TimelineSelector::completed_deltacommits_in_range(
            configs.clone(),
            Some(completed_deltas[0]),
            Some(completed_deltas[2]),
        )
        .unwrap();
        let found = archived_loader(&configs)
            .load_archived_instants(&selector, true)
            .await
            .unwrap();
        let times: Vec<&str> = found.iter().map(|i| i.requested_time.as_str()).collect();
        assert_eq!(times, vec![completed_deltas[1], completed_deltas[0]]);
        assert!(
            found
                .iter()
                .all(|i| i.state == State::Completed && i.action.as_ref() == "deltacommit")
        );
    }

    #[tokio::test]
    async fn test_metadata_of_an_instant_not_archived_is_an_error() {
        let table = table_with(&[(
            ".hoodie/archived/.commits_.archive.1_1-0-1",
            fixture_file(COW_FILE),
        )]);
        let configs = configs_for(&table, &[]);
        let instant = Instant::from_str("20200101000000000.commit").unwrap();
        let err = archived_loader(&configs)
            .load_archived_instant_metadata_as_json(&instant)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("20200101000000000.commit is not on the archived timeline"),
            "{err}"
        );
    }

    async fn timeline_for(
        table: &tempfile::TempDir,
        table_version: &str,
        archived: &str,
    ) -> Result<Timeline> {
        let configs = configs_for(
            table,
            &[
                (HudiTableConfig::TableVersion.as_ref(), table_version),
                (HudiTableConfig::ArchiveLogFolder.as_ref(), "history"),
                (TimelineArchivedReadEnabled.as_ref(), archived),
            ],
        );
        let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        Timeline::new_from_storage(configs, storage, None).await
    }

    #[tokio::test]
    async fn test_timeline_lists_archived_instants_and_their_metadata() {
        let java = java_entries(Some("mor"));
        let archived_delta = java
            .iter()
            .find(|e| e.key.1 == "deltacommit" && e.key.2 == State::Completed)
            .unwrap();
        let active_on_both = format!(".hoodie/{}.deltacommit", archived_delta.key.0);
        let mut files = all_fixture_files(".hoodie/history");
        files.push((
            ".hoodie/20991231000000000.commit".to_string(),
            br#"{"active":true}"#.to_vec(),
        ));
        let files: Vec<(&str, Vec<u8>)> =
            files.iter().map(|(p, b)| (p.as_str(), b.clone())).collect();
        let table = table_with(&files);

        // Off by default: nothing archived is read.
        let off = timeline_for(&table, "6", "false").await.unwrap();
        let err = off
            .get_archived_instants(false)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("hoodie.internal.timeline.archived.enabled"),
            "{err}"
        );
        let window = TimelineSelector::completed_actions_in_range(
            &[],
            off.hudi_configs.clone(),
            Some("20000101000000000"),
            Some("20991231235959999"),
        )
        .unwrap();
        let times = |instants: Vec<Instant>| {
            instants
                .into_iter()
                .map(|i| i.requested_time)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            times(off.load_instants(&window, false).await.unwrap()),
            vec!["20991231000000000"]
        );

        let on = timeline_for(&table, "6", "true").await.unwrap();
        let all = java_entries(None);
        let listed = on.get_archived_instants(false).await.unwrap();
        assert_eq!(
            sorted_keys(listed.iter().map(key_of).collect::<Vec<_>>().iter()),
            sorted_keys(all.iter().map(|e| &e.key))
        );
        assert!(listed.windows(2).all(|w| w[0] <= w[1]), "sorted ascending");
        // A time-filtered load merges the archived instants in.
        let merged = times(on.load_instants(&window, false).await.unwrap());
        assert_eq!(
            merged.len(),
            all.iter().filter(|e| e.key.2 == State::Completed).count() + 1
        );

        let instant = listed
            .iter()
            .find(|i| key_of(i) == archived_delta.key)
            .unwrap();
        let json: Json =
            serde_json::from_str(&on.get_instant_metadata_in_json(instant).await.unwrap()).unwrap();
        assert_eq!(Some(json), archived_delta.metadata);
        // An archived entry with no metadata reads as an empty string, as an
        // empty active instant file does.
        let bare = java.iter().find(|e| e.metadata.is_none()).unwrap();
        let bare = listed.iter().find(|i| key_of(i) == bare.key).unwrap();
        assert_eq!(on.get_instant_metadata_in_json(bare).await.unwrap(), "");

        // An instant still on the active timeline is read from there.
        std::fs::write(table.path().join(&active_on_both), br#"{"active":true}"#).unwrap();
        assert_eq!(
            on.get_instant_metadata_in_json(instant).await.unwrap(),
            r#"{"active":true}"#
        );

        // An instant on both sides is listed once by a time-filtered load.
        let on_both = timeline_for(&table, "6", "true").await.unwrap();
        assert_eq!(
            times(on_both.load_instants(&window, false).await.unwrap()),
            merged
        );

        // Neither active nor archived: both reasons are given.
        let nowhere = Instant::from_str("20200101000000000.commit").unwrap();
        let err = on
            .get_instant_metadata_in_json(&nowhere)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("on the archived timeline") && err.contains("on the active timeline"),
            "{err}"
        );
    }

    /// While archival removes a requested instant, it is on both timelines and
    /// its active file can be empty. Its metadata reads as an empty string from
    /// that file, and still does once the file is gone and the archived entry,
    /// which holds no metadata, serves it.
    #[tokio::test]
    async fn test_empty_requested_instant_on_both_timelines_reads_as_empty() {
        let requested = java_entries(Some("mor"))
            .into_iter()
            .find(|e| {
                e.key.1 == "deltacommit" && e.key.2 == State::Requested && e.metadata.is_none()
            })
            .unwrap();
        let mut files = all_fixture_files(".hoodie/history");
        let active_file = format!(".hoodie/{}.deltacommit.requested", requested.key.0);
        files.push((active_file.clone(), Vec::new()));
        let files: Vec<(&str, Vec<u8>)> =
            files.iter().map(|(p, b)| (p.as_str(), b.clone())).collect();
        let table = table_with(&files);

        let timeline = timeline_for(&table, "6", "true").await.unwrap();
        let listed = timeline.get_archived_instants(false).await.unwrap();
        let instant = listed.iter().find(|i| key_of(i) == requested.key).unwrap();
        assert_eq!(
            instant.file_name(),
            active_file.trim_start_matches(".hoodie/")
        );

        // On both timelines: read from the empty active file.
        assert_eq!(
            timeline
                .active_loader
                .load_instant_metadata_as_json(instant)
                .await
                .unwrap(),
            ""
        );
        assert_eq!(
            timeline
                .get_instant_metadata_in_json(instant)
                .await
                .unwrap(),
            ""
        );

        // Archival has removed the active file: read from the archived entry.
        std::fs::remove_file(table.path().join(&active_file)).unwrap();
        assert!(
            timeline
                .active_loader
                .load_instant_metadata_as_json(instant)
                .await
                .is_err()
        );
        assert_eq!(
            timeline
                .get_instant_metadata_in_json(instant)
                .await
                .unwrap(),
            ""
        );
    }

    /// A window that selects only commit actions and starts at or above the
    /// earliest active commit reads only the active timeline, so an archive
    /// file it cannot read does not fail it; a window that can reach an
    /// archived instant still reads the archive, and fails on that file.
    #[tokio::test]
    async fn test_time_filtered_load_reads_the_archive_only_when_it_can_hold_the_window() {
        use crate::timeline::instant::Action;

        let broken = ".hoodie/history/.commits_.archive.1_1-0-1";
        let table_of = |active: &[&str]| {
            let mut files = vec![(broken.to_string(), b"not a log file".to_vec())];
            files.extend(
                active
                    .iter()
                    .map(|name| (format!(".hoodie/{name}"), ACTIVE_COMMIT.to_vec())),
            );
            let files: Vec<(&str, Vec<u8>)> =
                files.iter().map(|(p, b)| (p.as_str(), b.clone())).collect();
            table_with(&files)
        };
        // Whether the load read the archive, which it cannot read.
        async fn reads_archive(
            timeline: &Timeline,
            actions: &[Action],
            start: Option<&str>,
            end: Option<&str>,
        ) -> bool {
            let selector = TimelineSelector::actions_in_range(
                actions,
                &[State::Completed],
                timeline.hudi_configs.clone(),
                start,
                end,
            )
            .unwrap();
            match timeline.load_instants(&selector, false).await {
                Ok(instants) => {
                    assert!(!instants.is_empty(), "{start:?}..{end:?}");
                    false
                }
                Err(e) => {
                    assert!(e.to_string().contains(".commits_.archive.1_1-0-1"), "{e}");
                    true
                }
            }
        }
        let commits = &[Action::Commit];
        let cleans = &[Action::Clean];

        // Commits are bounded by the earliest active one. Cleans have no bound:
        // one that completes late can sort below cleans already archived.
        let active = [
            "20250101000000123.commit",
            "20250201000000123.clean",
            "20250301000000000.commit",
        ];
        let table = table_of(&active);
        let timeline = timeline_for(&table, "6", "true").await.unwrap();
        for (actions, start, end, expected) in [
            (&commits[..], Some("20250101000000123"), None, false),
            (
                commits,
                Some("20250201000000000"),
                Some("20991231000000000"),
                false,
            ),
            (commits, Some("20250101000000122"), None, true),
            (commits, None, Some("20991231000000000"), true),
            (cleans, Some("20250201000000123"), None, true),
            (&[Action::Rollback], Some("20250301000000000"), None, true),
            (
                &[Action::Commit, Action::Clean],
                Some("20250301000000000"),
                None,
                true,
            ),
            // A restore has no bound, and no actions selects restores too.
            (&[], Some("20250201000000123"), None, true),
            (
                &[Action::Restore, Action::Commit],
                Some("20250201000000123"),
                None,
                true,
            ),
        ] {
            assert_eq!(
                reads_archive(&timeline, actions, start, end).await,
                expected,
                "{actions:?} from {start:?} to {end:?}"
            );
        }

        // The bound comes from the listing the load reads, not the one the
        // timeline opened with: once another writer archives the earliest
        // commit, a window above it can find the archived copy only there.
        std::fs::remove_file(table.path().join(".hoodie/20250101000000123.commit")).unwrap();
        assert!(reads_archive(&timeline, commits, Some("20250201000000000"), None).await);

        // A savepoint lets archival move commits above the one it holds.
        let mut with_savepoint = active.to_vec();
        with_savepoint.push("20250101000000123.savepoint");
        let table = table_of(&with_savepoint);
        let timeline = timeline_for(&table, "6", "true").await.unwrap();
        assert!(reads_archive(&timeline, commits, Some("20250201000000000"), None).await);

        // An instant building a metadata table partition sorts first whenever
        // it is from, so it does not bound what archival has moved.
        let table = table_of(&[
            "00000000000000000.deltacommit.requested",
            "20250301000000123.commit",
        ]);
        let timeline = timeline_for(&table, "6", "true").await.unwrap();
        assert!(reads_archive(&timeline, commits, Some("20250201000000000"), None).await);
        assert!(!reads_archive(&timeline, commits, Some("20250301000000123"), None).await);

        // A 17-digit bound ending in 000 sorts as the 14-digit time below it
        // does, and a metadata table's 20-digit bound sorts above its 17-digit
        // base, which is below it; so only a start above the bound's
        // millisecond skips the archive.
        for (bound, below) in [
            ("20250101000000000", "20241231235959999"),
            ("20250101000000123001", "20250101000000050"),
        ] {
            let table = table_of(&[&format!("{bound}.deltacommit")]);
            let timeline = timeline_for(&table, "6", "true").await.unwrap();
            let deltas = &[Action::DeltaCommit];
            let millisecond = &bound[..17];
            for start in [below, millisecond] {
                let selector = TimelineSelector::actions_in_range(
                    deltas,
                    &[State::Completed],
                    timeline.hudi_configs.clone(),
                    Some(start),
                    None,
                )
                .unwrap();
                let err = timeline.load_instants(&selector, false).await.unwrap_err();
                assert!(
                    err.to_string().contains(".commits_.archive.1_1-0-1"),
                    "{bound} {start}: {err}"
                );
            }
            let next = (millisecond.parse::<u64>().unwrap() + 1).to_string();
            let selector = TimelineSelector::actions_in_range(
                deltas,
                &[State::Completed],
                timeline.hudi_configs.clone(),
                Some(&next),
                None,
            )
            .unwrap();
            assert!(
                timeline
                    .load_instants(&selector, false)
                    .await
                    .unwrap()
                    .is_empty(),
                "{bound}"
            );
        }
    }

    #[test]
    fn test_non_finite_metadata_numbers_render_as_java_prints_them() {
        let entry = ArchivedEntry {
            requested_time: "20240101000000000".into(),
            action: "commit".into(),
            state: State::Completed,
            fields: vec![(
                "hoodieCommitMetadata".into(),
                Value::Union(
                    1,
                    Box::new(Value::Record(vec![
                        ("nan".into(), Value::Double(f64::NAN)),
                        (
                            "metrics".into(),
                            Value::Map(HashMap::from([
                                ("up".into(), Value::Double(f64::INFINITY)),
                                ("down".into(), Value::Float(f32::NEG_INFINITY)),
                                ("finite".into(), Value::Double(1.5)),
                            ])),
                        ),
                        (
                            "list".into(),
                            Value::Array(vec![Value::Union(1, Box::new(Value::Double(f64::NAN)))]),
                        ),
                    ])),
                ),
            )],
        };
        assert_eq!(
            entry.into_metadata_json().unwrap(),
            Some(serde_json::json!({
                "nan": "NaN",
                "metrics": {"up": "Infinity", "down": "-Infinity", "finite": 1.5},
                "list": ["NaN"],
            }))
        );
    }

    #[tokio::test]
    async fn test_archived_instant_with_an_unreadable_time_is_skipped() {
        let time = java_entries(Some("cow"))[0].key.0.clone();
        let file = fixture_file(COW_FILE);
        let at = file
            .windows(time.len())
            .position(|w| w == time.as_bytes())
            .unwrap();
        let mut broken = file.clone();
        broken[at..at + time.len()].copy_from_slice(&b"not-a-timestamp!!"[..time.len()]);
        let table = table_with(&[(".hoodie/archived/.commits_.archive.1_1-0-1", broken)]);
        let configs = configs_for(&table, &[]);
        let found = archived_loader(&configs)
            .load_archived_instants(&every_instant(&configs), false)
            .await
            .unwrap();
        // Only the entry whose time was overwritten is dropped.
        let mut expected: Vec<_> = java_entries(Some("cow"))
            .into_iter()
            .map(|e| e.key)
            .collect();
        let dropped = expected.iter().position(|k| k.0 == time).unwrap();
        expected.remove(dropped);
        assert_eq!(
            sorted_keys(found.iter().map(key_of).collect::<Vec<_>>().iter()),
            sorted_keys(expected.iter())
        );
    }

    #[tokio::test]
    async fn test_timeline_refuses_the_archived_timeline_of_layout_two() {
        let table = table_with(&[(".hoodie/timeline/history/_version_", b"1".to_vec())]);
        let timeline = timeline_for(&table, "8", "true").await.unwrap();
        let err = timeline
            .get_archived_instants(false)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("timeline layout 2 is not implemented yet"),
            "{err}"
        );
    }
}
