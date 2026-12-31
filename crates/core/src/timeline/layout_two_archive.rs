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

//! The archived timeline of timeline layout 2 (table version 8 and above): the
//! LSM history Java's `ArchivedTimelineV2` reads, Parquet files of
//! `HoodieLSMTimelineInstant` records, one per completed instant.

use crate::Result;
use crate::error::CoreError;
use crate::storage::Storage;
use crate::timeline::instant::{Action, Instant};
use crate::timeline::loader::{check_archived_time, first_avro_record_to_json};
use crate::timeline::lsm_tree::{
    HistoryColumns, HistoryRow, LsmFileEntry, files_holding, read_current_history,
    read_history_file,
};
use crate::timeline::selector::TimelineSelector;
use crate::util::concurrency::{TIMELINE_READ_CONCURRENCY, bounded_in_order};

/// The first bytes of an Avro data file.
const AVRO_FILE_MAGIC: &[u8] = b"Obj\x01";

/// Every instant the current version of the history in `history_dir` holds,
/// with its action but not its metadata. No history holds none.
pub(crate) async fn read_layout_two_archive(
    storage: &Storage,
    history_dir: &str,
) -> Result<Vec<HistoryRow>> {
    read_current_history(storage, history_dir, |manifest| async move {
        let files: Vec<&LsmFileEntry> = manifest.files.iter().collect();
        rows_in(storage, history_dir, &files, HistoryColumns::Instants, None).await
    })
    .await
}

/// The serialized metadata of the archived instant with this requested time
/// and action: `None` when the history does not hold the instant, `Some(None)`
/// when it was archived without metadata.
///
/// The history files whose name range holds the instant are read first, and
/// the others only when those miss it: a name with its newer instant first,
/// as the upgrade from layout 1 can write, counts as holding every instant,
/// but an ordered name can still leave out instants its file holds, when the
/// upgrade copied unsorted rows or Java compacted such files.
pub(crate) async fn read_layout_two_archived_metadata(
    storage: &Storage,
    history_dir: &str,
    requested_time: &str,
    action: &str,
) -> Result<Option<Option<Vec<u8>>>> {
    read_current_history(storage, history_dir, |manifest| async move {
        let holding = files_holding(&manifest, requested_time);
        let others: Vec<&LsmFileEntry> = manifest
            .files
            .iter()
            .filter(|entry| !holding.iter().any(|held| std::ptr::eq(*held, *entry)))
            .collect();
        for files in [holding, others] {
            let found = rows_in(
                storage,
                history_dir,
                &files,
                HistoryColumns::Metadata,
                Some(requested_time),
            )
            .await?
            .into_iter()
            .find(|row| row.action.as_deref() == Some(action));
            if let Some(row) = found {
                return Ok(Some(row.metadata));
            }
        }
        Ok(None)
    })
    .await
}

/// What a history row is to a read of archived instants.
#[derive(Debug, PartialEq)]
pub(crate) enum ArchivedRow {
    /// The completed instant the row records, which the selector admits.
    Selected(Instant),
    /// An instant the selector does not admit.
    NotSelected,
    /// A row of an action [`Action`] does not name, such as `indexing`, which
    /// is skipped as on timeline layout 1.
    Unsupported(String),
    /// A row the active timeline could not read either: no action, or a time
    /// that is not one it takes. Skipped with a warning.
    Unreadable(String),
}

/// Classify one history row for `selector`.
pub(crate) fn classify_archived_row(row: HistoryRow, selector: &TimelineSelector) -> ArchivedRow {
    let Some(action) = row.action else {
        return ArchivedRow::Unreadable(format!(
            "Skipped archived instant {} that records no action",
            row.requested_time
        ));
    };
    let file_name = format!("{}_{}.{action}", row.requested_time, row.completion_time);
    if action.parse::<Action>().is_err() {
        return ArchivedRow::Unsupported(format!(
            "Skipped archived instant {file_name} of unsupported action"
        ));
    }
    for time in [&row.requested_time, &row.completion_time] {
        if let Err(reason) = check_layout_two_archived_time(time, selector.timezone()) {
            return ArchivedRow::Unreadable(format!(
                "Skipped archived instant {file_name} whose time cannot be read: {reason}"
            ));
        }
    }
    // With the action and both times checked, the selector rejects only an
    // instant it does not select.
    match selector.try_create_instant(&file_name) {
        Ok(instant) => ArchivedRow::Selected(instant),
        Err(_) => ArchivedRow::NotSelected,
    }
}

/// Whether a time of a layout-2 archived instant can be read as the active
/// timeline reads one: 14 or 17 digits, the forms the selector takes in a
/// completed instant's file name, that the date parser reads.
fn check_layout_two_archived_time(time: &str, timezone: &str) -> std::result::Result<(), String> {
    if !matches!(time.len(), 14 | 17) || !time.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("{time} is not 14 or 17 digits"));
    }
    check_archived_time(time, timezone)
}

async fn rows_in(
    storage: &Storage,
    history_dir: &str,
    files: &[&LsmFileEntry],
    columns: HistoryColumns,
    only: Option<&str>,
) -> Result<Vec<HistoryRow>> {
    let per_file = bounded_in_order(files, TIMELINE_READ_CONCURRENCY, |entry| {
        read_history_file(storage, history_dir, entry, columns, only)
    })
    .await?;
    Ok(per_file.into_iter().flatten().collect())
}

/// An archived instant's serialized metadata as JSON. Java archives the bytes of
/// the completed instant's file, an Avro data file carrying its writer's schema,
/// so this renders the record it holds as the active timeline renders a clean,
/// rollback, restore or savepoint file. hudi-cli decodes a commit, clean,
/// rollback or replace commit with the schema of the Hudi it runs, so a payload
/// an older Hudi wrote lacks the default-filled fields it shows. An empty
/// payload, or one holding no record, reads as an empty string.
///
/// Hudi 1.0.x, upgrading a table from version 6, copied the archived metadata
/// it held as Avro records without their schema. Hudi 1.1.0 is the first to
/// write a data file there. Such an entry is listed but its metadata is not
/// readable, in Java either, and fails here with an error that says so.
pub(crate) fn layout_two_metadata_json(payload: &[u8], instant: &Instant) -> Result<String> {
    if payload.is_empty() {
        return Ok(String::new());
    }
    if !payload.starts_with(AVRO_FILE_MAGIC) {
        return Err(CoreError::Timeline(format!(
            "The archived metadata of {} is not an Avro container, so it cannot be read. \
             Upgrading a table from version 6 with Hudi 1.0.x archives metadata without its \
             schema",
            instant.file_name()
        )));
    }
    Ok(first_avro_record_to_json(instant, payload)?.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HudiConfigs;
    use crate::config::internal::HudiInternalConfig::TimelineArchivedReadEnabled;
    use crate::config::table::HudiTableConfig;
    use crate::timeline::Timeline;
    use crate::timeline::instant::State;
    use crate::timeline::loader::TimelineLoader;
    use crate::timeline::lsm_tree::lsm_instant_schema;
    use arrow_array::{ArrayRef, BinaryArray, Int32Array, RecordBatch, StringArray};
    use hudi_test::{SampleTable, TableFormat};
    use serde_json::Value as Json;
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::str::FromStr;
    use std::sync::Arc;

    const HISTORY: &str = ".hoodie/timeline/history";

    fn fixture_dir() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/timeline/layout_two_archive")
    }

    #[derive(Debug, serde::Deserialize)]
    struct JavaEntry {
        history: String,
        requested_time: String,
        completion_time: String,
        action: String,
        metadata: Option<Json>,
    }

    /// What Java's `ArchivedTimelineV2` lists and hudi-cli's `show archived
    /// commits` renders for the fixture histories.
    fn java_entries(history: &str) -> Vec<JavaEntry> {
        let golden = std::fs::read(fixture_dir().join("java_archived_timeline.json")).unwrap();
        let entries: Vec<JavaEntry> = serde_json::from_slice(&golden).unwrap();
        entries
            .into_iter()
            .filter(|e| e.history == history)
            .collect()
    }

    fn copy_dir(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }

    fn table_with_history(history: &str) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        copy_dir(
            &fixture_dir().join(history).join("history"),
            &dir.path().join(HISTORY),
        );
        dir
    }

    fn configs_for(dir: &tempfile::TempDir) -> Arc<HudiConfigs> {
        Arc::new(HudiConfigs::new([
            (
                HudiTableConfig::BasePath.as_ref().to_string(),
                format!("file://{}", dir.path().display()),
            ),
            (
                HudiTableConfig::TableVersion.as_ref().to_string(),
                "8".to_string(),
            ),
        ]))
    }

    fn archived_loader(configs: &Arc<HudiConfigs>) -> TimelineLoader {
        let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        TimelineLoader::new_layout_two_archived(configs.clone(), storage)
    }

    fn every_instant(configs: &Arc<HudiConfigs>) -> TimelineSelector {
        TimelineSelector::actions_in_range(&[], &[], configs.clone(), None, None).unwrap()
    }

    fn key(instant: &Instant) -> (String, String, String) {
        (
            instant.requested_time.clone(),
            instant.completion_time.clone().unwrap_or_default(),
            instant.action.as_ref().to_string(),
        )
    }

    /// Requested time, completion time, action and metadata payload.
    type Row<'a> = (&'a str, Option<&'a str>, Option<&'a str>, Option<&'a [u8]>);

    /// A history file of `rows`, as Java's `HoodieLSMTimelineInstant` lays
    /// them out.
    fn history_file(rows: &[Row<'_>]) -> Vec<u8> {
        let schema = lsm_instant_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(BinaryArray::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>; rows.len()])),
                Arc::new(Int32Array::from(vec![1; rows.len()])),
            ],
        )
        .unwrap();
        let mut bytes = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        bytes
    }

    /// Publish `files` as version 1 of a history in a new table.
    fn table_with_files(files: &[(&str, Vec<u8>)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let history = dir.path().join(HISTORY);
        std::fs::create_dir_all(&history).unwrap();
        let mut entries = Vec::new();
        for (name, bytes) in files {
            std::fs::write(history.join(name), bytes).unwrap();
            entries.push(serde_json::json!({"fileName": name, "fileLen": bytes.len()}));
        }
        std::fs::write(
            history.join("manifest_1"),
            serde_json::json!({ "files": entries }).to_string(),
        )
        .unwrap();
        std::fs::write(history.join("_version_"), "1").unwrap();
        dir
    }

    /// An Avro data file holding one record, as Java serializes a payload.
    fn avro_payload(value: f64) -> Vec<u8> {
        let schema = apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"Payload","fields":[{"name":"ratio","type":"double"}]}"#,
        )
        .unwrap();
        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        let mut record = apache_avro::types::Record::new(&schema).unwrap();
        record.put("ratio", value);
        writer.append(record).unwrap();
        writer.into_inner().unwrap()
    }

    #[tokio::test]
    async fn test_archived_instants_and_metadata_match_java() {
        for history in ["v9_mor", "v8_mor_mdt"] {
            let java = java_entries(history);
            let table = table_with_history(history);
            let configs = configs_for(&table);
            let loader = archived_loader(&configs);
            let found = loader
                .load_archived_instants(&every_instant(&configs), false)
                .await
                .unwrap();
            assert_eq!(
                found.iter().map(key).collect::<Vec<_>>(),
                java.iter()
                    .map(|e| (
                        e.requested_time.clone(),
                        e.completion_time.clone(),
                        e.action.clone()
                    ))
                    .collect::<Vec<_>>(),
                "{history}"
            );
            assert!(found.iter().all(|i| i.state == State::Completed));
            for (instant, entry) in found.iter().zip(&java) {
                let json = loader
                    .load_archived_instant_metadata_as_json(instant)
                    .await
                    .unwrap();
                let json: Option<Json> =
                    (!json.is_empty()).then(|| serde_json::from_str(&json).unwrap());
                assert_eq!(json, entry.metadata, "{history} {}", instant.file_name());
            }
        }
    }

    #[tokio::test]
    async fn test_selector_bounds_archived_instants() {
        let java = java_entries("v9_mor");
        let table = table_with_history("v9_mor");
        let configs = configs_for(&table);
        let (start, end) = (&java[3].requested_time, &java[8].requested_time);
        let selector = TimelineSelector::actions_in_range(
            &[],
            &[],
            configs.clone(),
            Some(start.as_str()),
            Some(end.as_str()),
        )
        .unwrap();
        let found = archived_loader(&configs)
            .load_archived_instants(&selector, true)
            .await
            .unwrap();
        let mut expected: Vec<_> = java
            .iter()
            // The selector admits `[start, end)` of requested times.
            .filter(|e| &e.requested_time >= start && &e.requested_time < end)
            .map(|e| e.requested_time.clone())
            .collect();
        expected.reverse();
        assert!(!expected.is_empty());
        assert_eq!(
            found
                .iter()
                .map(|i| i.requested_time.clone())
                .collect::<Vec<_>>(),
            expected
        );
    }

    #[tokio::test]
    async fn test_rows_the_active_timeline_could_not_read_are_skipped() {
        let table = table_with_files(&[
            (
                "20240101000000000_20240103000000000_0.parquet",
                history_file(&[
                    (
                        "20240101000000000",
                        Some("20240101000000500"),
                        Some("commit"),
                        None,
                    ),
                    // No completion time: completed at its requested time.
                    ("20240101000001000", None, Some("deltacommit"), None),
                    (
                        "20240101000002000",
                        Some("20240101000002500"),
                        Some("indexing"),
                        None,
                    ),
                    ("20240101000003000", Some("20240101000003500"), None, None),
                    (
                        "20240101000004000",
                        Some("not-a-time"),
                        Some("commit"),
                        None,
                    ),
                    (
                        "2024010100000500000",
                        Some("20240101000005500"),
                        Some("commit"),
                        None,
                    ),
                ]),
            ),
            // The same instant in a second file, as a level merge leaves it.
            (
                "20240101000000000_20240101000000000_1.parquet",
                history_file(&[(
                    "20240101000000000",
                    Some("20240101000000500"),
                    Some("commit"),
                    None,
                )]),
            ),
        ]);
        let configs = configs_for(&table);
        let found = archived_loader(&configs)
            .load_archived_instants(&every_instant(&configs), false)
            .await
            .unwrap();
        assert_eq!(
            found.iter().map(key).collect::<Vec<_>>(),
            vec![
                (
                    "20240101000000000".to_string(),
                    "20240101000000500".to_string(),
                    "commit".to_string()
                ),
                (
                    "20240101000001000".to_string(),
                    "20240101000001000".to_string(),
                    "deltacommit".to_string()
                ),
            ]
        );
    }

    #[tokio::test]
    async fn test_metadata_reads_the_files_holding_the_instant_first() {
        let payload = avro_payload(f64::NAN);
        let table = table_with_files(&[
            (
                "20240101000000000_20240101000001000_0.parquet",
                history_file(&[
                    (
                        "20240101000000000",
                        Some("20240101000000500"),
                        Some("commit"),
                        Some(&payload),
                    ),
                    (
                        "20240101000001000",
                        Some("20240101000001500"),
                        Some("commit"),
                        None,
                    ),
                ]),
            ),
            (
                "20240101000002000_20240101000003000_0.parquet",
                history_file(&[(
                    "20240101000002000",
                    Some("20240101000002500"),
                    Some("clean"),
                    Some(b"not avro"),
                )]),
            ),
            // Unreadable, and outside every instant read below.
            (
                "20240201000000000_20240201000000000_0.parquet",
                b"not parquet".to_vec(),
            ),
        ]);
        let configs = configs_for(&table);
        let loader = archived_loader(&configs);
        let read = |name: &str| {
            let instant = Instant::from_str(name).unwrap();
            let loader = &loader;
            async move {
                loader
                    .load_archived_instant_metadata_as_json(&instant)
                    .await
            }
        };
        assert_eq!(
            read("20240101000000000_20240101000000500.commit")
                .await
                .unwrap(),
            r#"{"ratio":"NaN"}"#
        );
        // Archived without metadata.
        assert_eq!(
            read("20240101000001000_20240101000001500.commit")
                .await
                .unwrap(),
            ""
        );
        let err = read("20240101000002000_20240101000002500.clean")
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("The metadata of 20240101000002000_20240101000002500.clean"),
            "{err}"
        );
        // The history holds completed instants only, so no file is read.
        let err = read("20240101000000000.commit.inflight")
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("is not on the archived timeline"), "{err}");
        // A miss in the holding files reads every other file, as does listing,
        // so the unreadable one fails both.
        let unreadable = "read LSM file 20240201000000000_20240201000000000_0.parquet";
        let err = read("20240101000005000_20240101000005500.commit")
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains(unreadable), "{err}");
        let err = loader
            .load_archived_instants(&every_instant(&configs), false)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains(unreadable), "{err}");
        std::fs::remove_file(
            table
                .path()
                .join(HISTORY)
                .join("20240201000000000_20240201000000000_0.parquet"),
        )
        .unwrap();
        let history = table.path().join(HISTORY);
        let files: Vec<_> = [
            "20240101000000000_20240101000001000_0.parquet",
            "20240101000002000_20240101000003000_0.parquet",
        ]
        .iter()
        .map(|name| {
            let len = std::fs::metadata(history.join(name)).unwrap().len();
            serde_json::json!({"fileName": name, "fileLen": len})
        })
        .collect();
        std::fs::write(
            history.join("manifest_1"),
            serde_json::json!({ "files": files }).to_string(),
        )
        .unwrap();
        for missing in [
            "20240101000000000_20240101000000500.deltacommit",
            "20240101000005000_20240101000005500.commit",
        ] {
            let err = read(missing).await.unwrap_err().to_string();
            assert!(
                err.contains("is not on the archived timeline"),
                "{missing}: {err}"
            );
        }
    }

    #[test]
    fn test_classify_archived_row_follows_what_the_active_timeline_reads() {
        let configs = Arc::new(HudiConfigs::new([(
            HudiTableConfig::TableVersion.as_ref().to_string(),
            "8".to_string(),
        )]));
        let every = every_instant(&configs);
        let row = |requested: &str, completion: &str, action: Option<&str>| HistoryRow {
            requested_time: requested.to_string(),
            completion_time: completion.to_string(),
            action: action.map(str::to_string),
            metadata: None,
        };
        let class = |row: HistoryRow, selector: &TimelineSelector| match classify_archived_row(
            row, selector,
        ) {
            ArchivedRow::Selected(i) => format!("selected {}", i.file_name()),
            ArchivedRow::NotSelected => "not selected".to_string(),
            ArchivedRow::Unsupported(_) => "unsupported".to_string(),
            ArchivedRow::Unreadable(reason) => format!("unreadable: {reason}"),
        };
        assert_eq!(
            class(
                row("20240101000000", "20240101000001000", Some("commit")),
                &every
            ),
            "selected 20240101000000_20240101000001000.commit"
        );
        assert_eq!(
            class(
                row("20240101000000000", "20240101000000000", Some("savepoint")),
                &every
            ),
            "selected 20240101000000000_20240101000000000.savepoint"
        );
        assert_eq!(
            class(
                row("20240101000000000", "20240101000000000", Some("indexing")),
                &every
            ),
            "unsupported"
        );
        for (requested, completion, action, reason) in [
            (
                "20240101000000000",
                "20240101000000000",
                None,
                "records no action",
            ),
            (
                "20240101000000000_x",
                "20240101000000000",
                Some("commit"),
                "not 14 or 17 digits",
            ),
            (
                "20240101000000000",
                "2024010100000000001",
                Some("commit"),
                "not 14 or 17 digits",
            ),
            // A sign the epoch-milliseconds fallback of the date parser accepts.
            (
                "+2024010100000",
                "20240101000000000",
                Some("commit"),
                "not 14 or 17 digits",
            ),
            (
                "20240101000000000",
                "99999999999999999",
                Some("commit"),
                "cannot be read",
            ),
        ] {
            let got = class(row(requested, completion, action), &every);
            assert!(
                got.starts_with("unreadable") && got.contains(reason),
                "{requested} {completion}: {got}"
            );
        }
        let later = TimelineSelector::actions_in_range(
            &[],
            &[],
            configs.clone(),
            Some("20250101000000000"),
            None,
        )
        .unwrap();
        assert_eq!(
            class(
                row("20240101000000000", "20240101000000500", Some("commit")),
                &later
            ),
            "not selected"
        );
    }

    #[tokio::test]
    async fn test_metadata_is_found_in_a_file_named_newer_instant_first() {
        // As the upgrade from layout 1 names a batch spanning two legacy
        // archive files: newer file's first instant, older file's last. Such a
        // name counts as holding every instant.
        let table = table_with_files(&[(
            "20240105000000000_20240102000000000_0.parquet",
            history_file(&[
                (
                    "20240105000000000",
                    Some("20240105000000500"),
                    Some("commit"),
                    None,
                ),
                (
                    "20240103000000000",
                    Some("20240103000000500"),
                    Some("commit"),
                    Some(&avro_payload(2.0)),
                ),
            ]),
        )]);
        let configs = configs_for(&table);
        let instant = Instant::from_str("20240103000000000_20240103000000500.commit").unwrap();
        assert_eq!(
            archived_loader(&configs)
                .load_archived_instant_metadata_as_json(&instant)
                .await
                .unwrap(),
            r#"{"ratio":2.0}"#
        );
    }

    #[tokio::test]
    async fn test_metadata_is_found_in_a_file_whose_ordered_name_leaves_it_out() {
        // Only the fallback over the files not named for the instant finds it.
        let table = table_with_files(&[(
            "20240101000000000_20240102000000000_0.parquet",
            history_file(&[
                (
                    "20240101000000000",
                    Some("20240101000000500"),
                    Some("commit"),
                    None,
                ),
                (
                    "20240103000000000",
                    Some("20240103000000500"),
                    Some("commit"),
                    Some(&avro_payload(3.0)),
                ),
            ]),
        )]);
        let configs = configs_for(&table);
        let instant = Instant::from_str("20240103000000000_20240103000000500.commit").unwrap();
        assert_eq!(
            archived_loader(&configs)
                .load_archived_instant_metadata_as_json(&instant)
                .await
                .unwrap(),
            r#"{"ratio":3.0}"#
        );
    }

    #[tokio::test]
    async fn test_history_file_without_action_column_fails_the_listing() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("instantTime", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new("completionTime", arrow_schema::DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["20240101000000000"])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("20240101000000500")])),
            ],
        )
        .unwrap();
        let mut bytes = Vec::new();
        let mut writer = parquet::arrow::ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let table = table_with_files(&[("20240101000000000_20240101000000000_0.parquet", bytes)]);
        let configs = configs_for(&table);
        let err = archived_loader(&configs)
            .load_archived_instants(&every_instant(&configs), false)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("has no 'action' column"), "{err}");
    }

    #[tokio::test]
    async fn test_time_filtered_load_merges_the_archive_once() {
        let java = java_entries("v9_mor");
        let table = table_with_history("v9_mor");
        // The last archived instant is also on the active timeline, as it is
        // while archival removes it, and one newer instant is active only.
        let last = java.last().unwrap();
        let timeline_dir = table.path().join(".hoodie/timeline");
        for name in [
            format!(
                "{}_{}.{}",
                last.requested_time, last.completion_time, last.action
            ),
            "20991231000000000_20991231000000500.commit".to_string(),
        ] {
            std::fs::write(timeline_dir.join(name), b"").unwrap();
        }
        let configs = Arc::new(HudiConfigs::new([
            (
                HudiTableConfig::BasePath.as_ref().to_string(),
                format!("file://{}", table.path().display()),
            ),
            (
                HudiTableConfig::TableVersion.as_ref().to_string(),
                "9".to_string(),
            ),
            (
                TimelineArchivedReadEnabled.as_ref().to_string(),
                "true".to_string(),
            ),
        ]));
        let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        let timeline = Timeline::new_from_storage(configs.clone(), storage, None)
            .await
            .unwrap();
        let start = &java[1].requested_time;
        let window = TimelineSelector::actions_in_range(
            &[],
            &[],
            configs,
            Some(start.as_str()),
            Some("21000101000000000"),
        )
        .unwrap();
        let mut expected: Vec<_> = java[1..].iter().map(|e| e.requested_time.clone()).collect();
        expected.push("20991231000000000".to_string());
        assert_eq!(
            timeline
                .load_instants(&window, false)
                .await
                .unwrap()
                .iter()
                .map(|i| i.requested_time.clone())
                .collect::<Vec<_>>(),
            expected
        );
    }

    #[test]
    fn test_metadata_payload_renders_its_record() {
        let instant = Instant::from_str("20240101000000000_20240101000000500.clean").unwrap();
        assert_eq!(layout_two_metadata_json(&[], &instant).unwrap(), "");
        assert_eq!(
            layout_two_metadata_json(&avro_payload(1.5), &instant).unwrap(),
            r#"{"ratio":1.5}"#
        );
        let schema = apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"Payload","fields":[{"name":"ratio","type":"double"}]}"#,
        )
        .unwrap();
        let no_record = apache_avro::Writer::new(&schema, Vec::new())
            .into_inner()
            .unwrap();
        assert_eq!(layout_two_metadata_json(&no_record, &instant).unwrap(), "");
    }

    /// An upgrade from table version 6 by Hudi 1.0.x stored archived metadata
    /// as a record without its schema: the instant is listed, and reading its
    /// metadata names the cause.
    #[tokio::test]
    async fn test_metadata_archived_without_its_schema_is_listed_but_not_readable() {
        let schema = apache_avro::Schema::parse_str(
            r#"{"type":"record","name":"Payload","fields":[{"name":"ratio","type":"double"}]}"#,
        )
        .unwrap();
        let mut record = apache_avro::types::Record::new(&schema).unwrap();
        record.put("ratio", 1.5);
        let bare = apache_avro::to_avro_datum(&schema, record).unwrap();
        let table = table_with_files(&[(
            "20240101000000000_20240101000000000_0.parquet",
            history_file(&[(
                "20240101000000000",
                Some("20240101000000500"),
                Some("clean"),
                Some(&bare),
            )]),
        )]);
        let configs = configs_for(&table);
        let loader = archived_loader(&configs);
        let instants = loader
            .load_archived_instants(&every_instant(&configs), false)
            .await
            .unwrap();
        assert_eq!(
            instants.iter().map(key).collect::<Vec<_>>(),
            [(
                "20240101000000000".to_string(),
                "20240101000000500".to_string(),
                "clean".to_string()
            )]
        );
        let err = loader
            .load_archived_instant_metadata_as_json(&instants[0])
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("20240101000000000_20240101000000500.clean is not an Avro container")
                && err.contains("Hudi 1.0.x"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_missing_history_has_no_archived_instants() {
        let table = tempfile::tempdir().unwrap();
        let configs = configs_for(&table);
        assert!(
            archived_loader(&configs)
                .load_archived_instants(&every_instant(&configs), false)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn test_timeline_lists_archived_instants_and_their_metadata() {
        let java = java_entries("v9_mor");
        let table = table_with_history("v9_mor");
        let timeline_for = |archived: &str| {
            let configs = Arc::new(HudiConfigs::new([
                (
                    HudiTableConfig::BasePath.as_ref().to_string(),
                    format!("file://{}", table.path().display()),
                ),
                (
                    HudiTableConfig::TableVersion.as_ref().to_string(),
                    "9".to_string(),
                ),
                (
                    TimelineArchivedReadEnabled.as_ref().to_string(),
                    archived.to_string(),
                ),
            ]));
            async move {
                let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
                Timeline::new_from_storage(configs, storage, None)
                    .await
                    .unwrap()
            }
        };
        let off = timeline_for("false").await;
        assert!(off.get_archived_instants(false).await.is_err());

        let on = timeline_for("true").await;
        let listed = on.get_archived_instants(true).await.unwrap();
        let mut expected: Vec<_> = java.iter().map(|e| e.requested_time.clone()).collect();
        expected.reverse();
        assert_eq!(
            listed
                .iter()
                .map(|i| i.requested_time.clone())
                .collect::<Vec<_>>(),
            expected
        );
        // Not on the active timeline, so read from the archive.
        let entry = java.iter().find(|e| e.action == "clean").unwrap();
        let instant = listed
            .iter()
            .find(|i| i.requested_time == entry.requested_time)
            .unwrap();
        let json: Json =
            serde_json::from_str(&on.get_instant_metadata_in_json(instant).await.unwrap()).unwrap();
        assert_eq!(Some(json), entry.metadata);
    }

    /// A timeline of `table` that reads its archive.
    async fn archived_timeline(table: &tempfile::TempDir, version: &str) -> Timeline {
        let configs = Arc::new(HudiConfigs::new([
            (
                HudiTableConfig::BasePath.as_ref().to_string(),
                format!("file://{}", table.path().display()),
            ),
            (
                HudiTableConfig::TableVersion.as_ref().to_string(),
                version.to_string(),
            ),
            (
                TimelineArchivedReadEnabled.as_ref().to_string(),
                "true".to_string(),
            ),
        ]));
        let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        Timeline::new_from_storage(configs, storage, None)
            .await
            .unwrap()
    }

    /// The archived instant named `file` reads as `java` both while its file,
    /// holding `bytes`, is still on the active timeline and once it is gone.
    async fn assert_reads_as_java_on_both_timelines_and_archived_only(
        table: &tempfile::TempDir,
        version: &str,
        file: &str,
        bytes: &[u8],
        java: &Json,
    ) {
        let active_file = table.path().join(".hoodie/timeline").join(file);
        std::fs::write(&active_file, bytes).unwrap();
        let mut read = Vec::new();
        for on_both in [true, false] {
            if !on_both {
                std::fs::remove_file(&active_file).unwrap();
            }
            // A new timeline each time, as the loader keeps files it has read.
            let timeline = archived_timeline(table, version).await;
            let archived = timeline.get_archived_instants(false).await.unwrap();
            let instant = archived.iter().find(|i| i.file_name() == file).unwrap();
            let active = timeline
                .active_loader
                .load_instant_metadata_as_json(instant)
                .await;
            assert_eq!(active.is_ok(), on_both, "v{version} {file}");
            let json = timeline
                .get_instant_metadata_in_json(instant)
                .await
                .unwrap();
            assert_eq!(
                &serde_json::from_str::<Json>(&json).unwrap(),
                java,
                "v{version} {file}, on both timelines: {on_both}"
            );
            read.push(json);
        }
        assert_eq!(read[0], read[1], "v{version} {file}");
    }

    /// While archival removes a clean, rollback, restore or savepoint, it is on
    /// both timelines and is read from its active file, whose bytes Java
    /// archives as they are, so it reads the same before and after.
    #[tokio::test]
    async fn test_table_service_metadata_reads_the_same_on_both_timelines_and_archived_only() {
        let format = TableFormat::MorAvro;
        let source = PathBuf::from(SampleTable::V9TableServices.path(format));
        let gold =
            Path::new(&SampleTable::V9TableServices.gold_timeline_dir(format)).join("files.jsonl");
        // The completed instants Java read: file name, bytes and metadata.
        let completed: Vec<(String, Vec<u8>, Json)> = std::fs::read_to_string(gold)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Json>(line).unwrap())
            .filter(|java| java["file"].as_str().unwrap().contains('_'))
            .map(|java| {
                let file = java["file"].as_str().unwrap().to_string();
                let bytes = std::fs::read(source.join(".hoodie/timeline").join(&file)).unwrap();
                let metadata = serde_json::from_str(java["body"].as_str().unwrap()).unwrap();
                (file, bytes, metadata)
            })
            .collect();
        // The whole timeline archived: the savepoint shares its requested time
        // with the delta commit it saves.
        let instants: Vec<Instant> = completed
            .iter()
            .map(|(file, _, _)| Instant::from_str(file).unwrap())
            .collect();
        let rows: Vec<Row> = instants
            .iter()
            .zip(&completed)
            .map(|(instant, (_, bytes, _))| {
                (
                    instant.requested_time.as_str(),
                    instant.completion_time.as_deref(),
                    Some(instant.action.as_ref()),
                    Some(bytes.as_slice()),
                )
            })
            .collect();
        let times = || instants.iter().map(|i| i.requested_time.as_str());
        let name = format!(
            "{}_{}_0.parquet",
            times().min().unwrap(),
            times().max().unwrap()
        );
        let table = table_with_files(&[(name.as_str(), history_file(&rows))]);

        for version in ["8", "9"] {
            for action in ["clean", "rollback", "restore", "savepoint"] {
                let (file, bytes, java) = completed
                    .iter()
                    .find(|(file, _, _)| file.ends_with(&format!(".{action}")))
                    .unwrap();
                assert_reads_as_java_on_both_timelines_and_archived_only(
                    &table, version, file, bytes, java,
                )
                .await;
            }
        }
    }

    /// The same for the cleans in a history Java archived.
    #[tokio::test]
    async fn test_java_archived_clean_reads_the_same_on_both_timelines_and_archived_only() {
        let table = table_with_history("v9_mor");
        let storage = Storage::new(Arc::new(HashMap::new()), configs_for(&table)).unwrap();
        let cleans: Vec<_> = java_entries("v9_mor")
            .into_iter()
            .filter(|e| e.action == "clean")
            .collect();
        assert!(!cleans.is_empty());
        for clean in cleans {
            let payload = read_layout_two_archived_metadata(
                &storage,
                HISTORY,
                &clean.requested_time,
                "clean",
            )
            .await
            .unwrap()
            .unwrap()
            .unwrap();
            let file = format!("{}_{}.clean", clean.requested_time, clean.completion_time);
            assert_reads_as_java_on_both_timelines_and_archived_only(
                &table,
                "9",
                &file,
                &payload,
                &clean.metadata.unwrap(),
            )
            .await;
        }
    }
}
