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
//! What hudi-rs reads for each supported table version and table type: table
//! properties, the active timeline, file slices and the metadata table. One
//! Spark-written fixture per (version, type) pair.

use std::collections::HashSet;
use std::path::Path;

use hudi_core::config::error::ConfigError;
use hudi_core::config::table::HudiTableConfig;
use hudi_core::error::{CoreError, Result};
use hudi_core::table::partition::PartitionPruner;
use hudi_core::table::{
    READABLE_TABLE_VERSIONS, ReadOptions, Table, is_table_version_readable, read_table_version,
};
use hudi_test::{QuickstartTripsTable, SampleTable, TableFormat};

struct Case {
    path: String,
    version: isize,
    table_type: &'static str,
    has_log_files: bool,
    reads_metadata_table: bool,
}

fn cases() -> Vec<Case> {
    vec![
        Case {
            path: SampleTable::V6Nonpartitioned.path(TableFormat::Cow),
            version: 6,
            table_type: "COPY_ON_WRITE",
            has_log_files: false,
            reads_metadata_table: false,
        },
        Case {
            path: SampleTable::V6Nonpartitioned.path(TableFormat::MorParquet),
            version: 6,
            table_type: "MERGE_ON_READ",
            has_log_files: true,
            reads_metadata_table: false,
        },
        Case {
            path: SampleTable::V8Nonpartitioned.path(TableFormat::Cow),
            version: 8,
            table_type: "COPY_ON_WRITE",
            has_log_files: false,
            reads_metadata_table: false,
        },
        Case {
            path: SampleTable::V8TxnsSimpleMeta.path(TableFormat::Cow),
            version: 8,
            table_type: "COPY_ON_WRITE",
            has_log_files: false,
            reads_metadata_table: true,
        },
        Case {
            path: QuickstartTripsTable::V8Trips8I3U1D.path(TableFormat::MorAvro),
            version: 8,
            table_type: "MERGE_ON_READ",
            has_log_files: true,
            reads_metadata_table: true,
        },
        Case {
            path: SampleTable::V9TxnsSimpleMeta.path(TableFormat::Cow),
            version: 9,
            table_type: "COPY_ON_WRITE",
            has_log_files: false,
            reads_metadata_table: true,
        },
        Case {
            path: SampleTable::V9TimebasedkeygenNonhivestyle.path(TableFormat::MorAvro),
            version: 9,
            table_type: "MERGE_ON_READ",
            has_log_files: true,
            reads_metadata_table: true,
        },
    ]
}

#[test]
fn test_supported_table_versions_are_6_8_and_9() {
    assert_eq!(READABLE_TABLE_VERSIONS, &[6, 8, 9]);
    for version in [0, 5, 7, 10, 11] {
        assert!(!is_table_version_readable(version), "version {version}");
    }
}

#[tokio::test]
async fn test_table_version_matrix_reads_each_area() -> Result<()> {
    for case in cases() {
        let ctx = format!("v{} {}", case.version, case.table_type);

        // Table properties.
        assert_eq!(
            read_table_version(&case.path, empty()).await?,
            case.version,
            "{ctx}"
        );
        assert!(is_table_version_readable(case.version), "{ctx}");
        let table = Table::new(&case.path).await?;
        let options = table.hudi_options();
        assert_eq!(
            options[HudiTableConfig::TableVersion.as_ref()],
            case.version.to_string(),
            "{ctx}"
        );
        assert_eq!(table.table_type(), case.table_type, "{ctx}");
        let layout = if case.version >= 8 { "2" } else { "1" };
        assert_eq!(
            options[HudiTableConfig::TimelineLayoutVersion.as_ref()],
            layout,
            "{ctx}"
        );

        // Active timeline: instant file names and completion time follow the layout.
        let timeline = table.get_timeline();
        let instants = if table.is_mor() {
            timeline.get_completed_deltacommits(false).await?
        } else {
            timeline.get_completed_commits(false).await?
        };
        assert!(!instants.is_empty(), "{ctx}: no completed instants");
        let timeline_dir = if case.version >= 8 {
            ".hoodie/timeline"
        } else {
            ".hoodie"
        };
        for instant in &instants {
            assert_eq!(
                instant.completion_time.is_some(),
                case.version >= 8,
                "{ctx}: completion time of {}",
                instant.requested_time
            );
            let file = instant.relative_path_with_base(timeline_dir)?;
            assert!(
                Path::new(&case.path).join(&file).is_file(),
                "{ctx}: {file} is not on storage"
            );
        }

        // File slices, with log files on merge-on-read.
        let slices = table.get_file_slices(&ReadOptions::new()).await?;
        assert!(!slices.is_empty(), "{ctx}: no file slices");
        assert_eq!(
            slices.iter().any(|s| s.has_log_file()),
            case.has_log_files,
            "{ctx}: log files"
        );

        // Metadata table: read on version 8 and later when the table has one.
        // Its files partition must list exactly the committed base and log
        // files a direct walk of the table directory finds, and every file the
        // slices hold must be one of them.
        assert_eq!(
            table.is_metadata_table_enabled(),
            case.reads_metadata_table,
            "{ctx}: metadata table"
        );
        let on_storage = committed_data_files_on_storage(Path::new(&case.path), timeline_dir)?;
        for slice in &slices {
            let names = slice
                .base_file
                .iter()
                .map(|f| f.file_name())
                .chain(slice.log_files.iter().map(|f| f.file_name()));
            for name in names {
                assert!(
                    on_storage.contains(&name),
                    "{ctx}: {name} is not on storage"
                );
            }
        }
        if case.reads_metadata_table {
            let partition_schema = table.get_partition_schema().await?;
            let pruner = PartitionPruner::new(&[], &partition_schema, &table.hudi_configs)?;
            let records = table.read_metadata_table_files_partition(&pruner).await?;
            let listed: HashSet<String> = records
                .values()
                .filter(|r| !r.is_all_partitions())
                .flat_map(|r| r.active_file_names())
                .map(str::to_string)
                .collect();
            assert_eq!(
                listed.iter().any(|f| is_log_file(f)),
                case.has_log_files,
                "{ctx}: log files in the metadata table"
            );
            let mut missing: Vec<_> = on_storage.difference(&listed).collect();
            let mut extra: Vec<_> = listed.difference(&on_storage).collect();
            missing.sort();
            extra.sort();
            assert!(
                missing.is_empty() && extra.is_empty(),
                "{ctx}: metadata table listing differs from storage; \
                 on storage only: {missing:?}, in the metadata table only: {extra:?}"
            );
        }
    }
    Ok(())
}

/// A table of a version hudi-rs cannot open still reports its version, and
/// opening it fails with an error naming that version.
#[tokio::test]
async fn test_unsupported_table_version_is_read_but_not_opened() -> Result<()> {
    let source = SampleTable::V9TxnsSimpleMeta.path(TableFormat::Cow);
    let dir = tempfile::tempdir()?;
    copy_dir(Path::new(&source), dir.path())?;
    let properties = dir.path().join(".hoodie/hoodie.properties");
    let text = std::fs::read_to_string(&properties)?;
    assert!(text.contains("hoodie.table.version=9"));
    std::fs::write(
        &properties,
        text.replace("hoodie.table.version=9", "hoodie.table.version=10"),
    )?;
    let base_uri = dir.path().to_str().unwrap();

    let version = read_table_version(base_uri, empty()).await?;
    assert_eq!(version, 10);
    assert!(!is_table_version_readable(version));

    // A version passed as an option does not mask the table's own.
    let version = read_table_version(base_uri, [("hoodie.table.version", "9")]).await?;
    assert_eq!(version, 10);

    match Table::new(base_uri).await {
        Err(CoreError::Unsupported(msg)) => {
            assert!(msg.contains("Found: 10"), "{msg}");
        }
        Err(e) => panic!("expected Unsupported, got {e}"),
        Ok(_) => panic!("a version 10 table must not open"),
    }
    Ok(())
}

#[tokio::test]
async fn test_read_table_version_missing_or_malformed_fails() -> Result<()> {
    let source = SampleTable::V9TxnsSimpleMeta.path(TableFormat::Cow);
    let dir = tempfile::tempdir()?;
    copy_dir(Path::new(&source), dir.path())?;
    let properties = dir.path().join(".hoodie/hoodie.properties");
    let text = std::fs::read_to_string(&properties)?;
    let base_uri = dir.path().to_str().unwrap();

    std::fs::write(
        &properties,
        text.replace("hoodie.table.version=9", "hoodie.table.version=abc"),
    )?;
    let err = read_table_version(base_uri, empty()).await.unwrap_err();
    assert!(
        matches!(&err, CoreError::Config(ConfigError::ParseInt(_, value, _)) if value == "abc"),
        "{err}"
    );

    let without: String = text
        .lines()
        .filter(|l| !l.starts_with("hoodie.table.version="))
        .map(|l| format!("{l}\n"))
        .collect();
    std::fs::write(&properties, without)?;
    let err = read_table_version(base_uri, empty()).await.unwrap_err();
    assert!(
        matches!(&err, CoreError::Config(ConfigError::NotFound(key)) if key == "hoodie.table.version"),
        "{err}"
    );
    Ok(())
}

#[tokio::test]
async fn test_read_table_version_without_table_fails_as_table_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let err = read_table_version(base_uri, empty()).await.unwrap_err();
    assert!(matches!(err, CoreError::TableNotFound(_)), "{err}");

    // A backup without the file is a table-config update in progress, which
    // `Table::new` does not report as a missing table either.
    std::fs::create_dir_all(dir.path().join(".hoodie")).unwrap();
    std::fs::write(dir.path().join(".hoodie/hoodie.properties.backup"), "").unwrap();
    let err = read_table_version(base_uri, empty()).await.unwrap_err();
    assert!(matches!(err, CoreError::Storage(_)), "{err}");
}

/// Base and log files under `base` (outside `.hoodie`) whose instant is
/// committed: completed on the active timeline, or older than every instant on
/// it (archived). Read from the directory itself, not through hudi-rs, so it
/// is independent of the file listing under test. A completed instant file is
/// `<requested>.<action>` on layout 1 and `<requested>_<completed>.<action>`
/// on layout 2; pending ones end in `.requested` or `.inflight`.
fn committed_data_files_on_storage(
    base: &Path,
    timeline_dir: &str,
) -> std::io::Result<HashSet<String>> {
    let mut completed = HashSet::new();
    let mut earliest: Option<String> = None;
    for entry in std::fs::read_dir(base.join(timeline_dir))? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some((stem, suffix)) = name.split_once('.') else {
            continue;
        };
        let requested = stem.split('_').next().unwrap_or(stem).to_string();
        if requested.is_empty() || !requested.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        if earliest.as_ref().is_none_or(|e| &requested < e) {
            earliest = Some(requested.clone());
        }
        if !suffix.ends_with("requested") && !suffix.ends_with("inflight") {
            completed.insert(requested);
        }
    }
    let mut files = HashSet::new();
    collect_data_files(base, &mut files)?;
    Ok(files
        .into_iter()
        .filter(|name| {
            let instant = file_instant(name);
            completed.contains(instant) || earliest.as_deref().is_some_and(|e| instant < e)
        })
        .collect())
}

fn collect_data_files(dir: &Path, files: &mut HashSet<String>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if entry.file_type()?.is_dir() {
            if name != ".hoodie" {
                collect_data_files(&entry.path(), files)?;
            }
        } else if is_log_file(&name) || (name.ends_with(".parquet") && !name.starts_with('.')) {
            files.insert(name);
        }
    }
    Ok(())
}

fn is_log_file(name: &str) -> bool {
    name.starts_with('.') && name.contains(".log.") && !name.ends_with(".crc")
}

/// The instant in a data file name: `<fileId>_<token>_<instant>.parquet` for a
/// base file, `.<fileId>_<instant>.log.<version>_<token>` for a log file.
fn file_instant(name: &str) -> &str {
    let stem = if is_log_file(name) {
        &name[1..name.find(".log.").unwrap()]
    } else {
        name.split('.').next().unwrap()
    };
    stem.rsplit('_').next().unwrap()
}

fn empty() -> [(&'static str, &'static str); 0] {
    []
}

fn copy_dir(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let target = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}
