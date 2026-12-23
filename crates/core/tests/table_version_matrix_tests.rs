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

        // Metadata table: read on version 8 and later when the table has one,
        // where it lists the same base files the slices hold.
        assert_eq!(
            table.is_metadata_table_enabled(),
            case.reads_metadata_table,
            "{ctx}: metadata table"
        );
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
            for slice in &slices {
                if let Some(base_file) = &slice.base_file {
                    assert!(
                        listed.contains(&base_file.file_name()),
                        "{ctx}: {} is not in the metadata table",
                        base_file.file_name()
                    );
                }
            }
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
