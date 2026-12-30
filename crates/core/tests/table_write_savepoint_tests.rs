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
//! Savepoints: what one pins, when one is refused, their lifecycle, and
//! archival stopping at them.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::error::CoreError;
use hudi_core::metadata::rollback::{HoodieInstantInfo, HoodieRollbackPlan};
use hudi_core::metadata::savepoint::SavepointMetadata;
use hudi_core::table::{ReadOptions, SavepointOptions, Table};
use hudi_test::SampleTable;
use tempfile::tempdir;

fn batch(rows: &[(&str, &str, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|(_, city, _)| *city).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|(_, _, value)| *value).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

async fn create(dir: &Path, table_type: TableTypeValue, options: &[(&str, &str)]) -> Table {
    let mut builder = Table::create(dir.to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"]);
    for (key, value) in options {
        builder = builder.with_option(*key, *value);
    }
    builder.create().await.unwrap()
}

/// The savepoint file of `instant` on disk, decoded.
fn savepoint_on_disk(dir: &Path, instant: &str) -> SavepointMetadata {
    let timeline = dir.join(".hoodie/timeline");
    let name = std::fs::read_dir(&timeline)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .find(|n| n.starts_with(&format!("{instant}_")) && n.ends_with(".savepoint"))
        .unwrap_or_else(|| panic!("no completed savepoint of {instant}"));
    SavepointMetadata::from_avro_bytes(&std::fs::read(timeline.join(name)).unwrap()).unwrap()
}

fn pinned(metadata: &SavepointMetadata) -> BTreeMap<String, BTreeSet<String>> {
    metadata
        .partition_metadata
        .iter()
        .map(|(partition, files)| {
            assert_eq!(&files.partition_path, partition);
            (
                partition.clone(),
                files.savepoint_data_file.iter().cloned().collect(),
            )
        })
        .collect()
}

/// The instant a data file name carries: `{id}_{token}_{instant}.parquet`
/// or `.{id}_{instant}.log.{version}_{token}`.
fn file_id_and_instant(name: &str) -> (String, String) {
    if let Some(stem) = name.strip_suffix(".parquet") {
        let id = stem.split('_').next().unwrap().to_string();
        (id, stem.rsplit('_').next().unwrap().to_string())
    } else {
        let stem = name.trim_start_matches('.');
        let (id, rest) = stem.split_once('_').unwrap();
        (
            id.to_string(),
            rest.split(".log.").next().unwrap().to_string(),
        )
    }
}

/// The files of the latest slice at or before `instant` of every file group
/// on disk, as Java's `getLatestFileSlicesBeforeOrOn` plans it: the slice
/// with the newest start at or before `instant`, where a slice starts at its
/// base file or, before any base file, at its first log file, with every log
/// file up to the next slice's start. Later log files of that slice count,
/// since Java bounds the slice and not its logs.
fn latest_slices_on_disk(dir: &Path, instant: &str) -> BTreeMap<String, BTreeSet<String>> {
    let mut by_partition: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().to_string();
        if entry.path().is_dir() {
            if !name.starts_with('.') {
                let files = std::fs::read_dir(entry.path())
                    .unwrap()
                    .map(|f| f.unwrap().file_name().to_string_lossy().to_string());
                by_partition.entry(name).or_default().extend(files);
            }
        } else {
            by_partition.entry(String::new()).or_default().push(name);
        }
    }
    let mut pinned = BTreeMap::new();
    for (partition, names) in by_partition {
        let mut groups: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
        for name in names {
            if name.ends_with(".parquet") || name.contains(".log.") {
                let (id, file_instant) = file_id_and_instant(&name);
                groups.entry(id).or_default().push((file_instant, name));
            }
        }
        let mut files = BTreeSet::new();
        for group in groups.values() {
            let is_base = |name: &str| name.ends_with(".parquet");
            let mut starts: BTreeSet<&str> = group
                .iter()
                .filter(|(_, name)| is_base(name))
                .map(|(t, _)| t.as_str())
                .collect();
            if let Some((first_log, _)) = group.iter().filter(|(_, name)| !is_base(name)).min()
                && starts
                    .first()
                    .is_none_or(|first| first_log.as_str() < *first)
            {
                starts.insert(first_log.as_str());
            }
            let Some(start) = starts.range(..=instant).next_back().copied() else {
                continue;
            };
            let next = starts.range(start..).nth(1).copied();
            files.extend(
                group
                    .iter()
                    .filter(|(t, name)| {
                        if is_base(name) {
                            t.as_str() == start
                        } else {
                            t.as_str() >= start && next.is_none_or(|next| t.as_str() < next)
                        }
                    })
                    .map(|(_, name)| name.clone()),
            );
        }
        if !files.is_empty() {
            pinned.insert(partition, files);
        }
    }
    pinned
}

async fn ids(table: &Table, options: ReadOptions) -> Vec<(String, i64)> {
    let mut rows = Vec::new();
    for batch in table.read(&options).await.unwrap() {
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        rows.extend((0..batch.num_rows()).map(|i| (ids.value(i).to_string(), values.value(i))));
    }
    rows.sort();
    rows
}

fn savepoint_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join(".hoodie/timeline"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.contains(".savepoint"))
        .collect();
    names.sort();
    names
}

fn invalid_message(result: Result<impl std::fmt::Debug, CoreError>) -> String {
    match result {
        Err(CoreError::InvalidValue(message)) => message,
        other => panic!("expected InvalidValue, got {other:?}"),
    }
}

/// A savepoint pins the latest file slice of every file group, base and log
/// files alike, lists on any handle, and changes no read.
#[tokio::test]
async fn test_create_savepoint_pins_the_latest_slices() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = create(dir.path(), table_type.clone(), &[]).await;
        table
            .append([batch(&[("a", "sf", 1), ("b", "nyc", 2)])])
            .await
            .unwrap();
        let latest = table
            .upsert([batch(&[("a", "sf", 10), ("c", "sf", 3)])])
            .await
            .unwrap()
            .requested_time
            .unwrap();
        let savepoint = table
            .create_savepoint(SavepointOptions {
                user: Some("alice".to_string()),
                comments: Some("latest".to_string()),
            })
            .await
            .unwrap();
        assert_eq!(savepoint.requested_time, latest, "{table_type:?}");
        assert_eq!(savepoint.user, "alice");
        assert_eq!(savepoint.comments, "latest");
        assert!(savepoint.completion_time.as_deref() > Some(latest.as_str()));

        let files = pinned(&savepoint_on_disk(dir.path(), &latest));
        assert_eq!(
            files,
            latest_slices_on_disk(dir.path(), &latest),
            "{table_type:?}"
        );
        let has_logs = files.values().flatten().any(|name| name.contains(".log."));
        assert_eq!(has_logs, table_type == TableTypeValue::MergeOnRead);

        for handle in [
            &table,
            &Table::new(dir.path().to_str().unwrap()).await.unwrap(),
        ] {
            assert_eq!(handle.savepoints().await.unwrap(), vec![savepoint.clone()]);
        }
        assert_eq!(
            ids(&table, ReadOptions::new()).await,
            vec![("a".into(), 10), ("b".into(), 2), ("c".into(), 3)]
        );
    }
}

/// After a compaction, a savepoint pins the slice on the compacted base file
/// and none of the files it replaced.
#[tokio::test]
async fn test_create_savepoint_after_compaction() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::MergeOnRead, &[]).await;
    table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    table.upsert([batch(&[("a", "sf", 2)])]).await.unwrap();
    let compaction = table.compact().await.unwrap().requested_time.unwrap();
    let latest = table.upsert([batch(&[("a", "sf", 3)])]).await.unwrap();
    let latest = latest.requested_time.unwrap();
    table
        .create_savepoint(SavepointOptions::default())
        .await
        .unwrap();
    let files = pinned(&savepoint_on_disk(dir.path(), &latest));
    let instants: BTreeSet<String> = files
        .values()
        .flatten()
        .map(|name| file_id_and_instant(name).1)
        .collect();
    assert_eq!(instants, BTreeSet::from([compaction, latest]), "{files:?}");
}

/// A savepoint leaves out the file groups that an overwrite replaced.
#[tokio::test]
async fn test_create_savepoint_after_overwrite() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    table
        .append([batch(&[("a", "sf", 1), ("b", "nyc", 2)])])
        .await
        .unwrap();
    let latest = table.overwrite([batch(&[("c", "sf", 3)])]).await.unwrap();
    let latest = latest.requested_time.unwrap();
    table
        .create_savepoint(SavepointOptions::default())
        .await
        .unwrap();
    let files = pinned(&savepoint_on_disk(dir.path(), &latest));
    let instants: BTreeSet<String> = files
        .values()
        .flatten()
        .map(|name| file_id_and_instant(name).1)
        .collect();
    assert_eq!(instants, BTreeSet::from([latest]), "{files:?}");
}

/// The list is the same whether the plan reads the metadata table's `files`
/// partition or lists storage, on both table versions this crate writes, and a
/// non-partitioned table keys it by "".
#[tokio::test]
async fn test_create_savepoint_with_and_without_a_metadata_table() {
    for (version, metadata_table) in [(8, true), (8, false), (9, true), (9, false)] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .with_table_version(version)
            .with_metadata_table_enabled(metadata_table)
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[("a", "sf", 1), ("b", "nyc", 2)])])
            .await
            .unwrap();
        table.upsert([batch(&[("a", "sf", 10)])]).await.unwrap();
        assert_eq!(dir.path().join(".hoodie/metadata").exists(), metadata_table);
        let savepoint = table
            .create_savepoint(SavepointOptions::default())
            .await
            .unwrap();
        let latest = &savepoint.requested_time;
        let files = pinned(&savepoint_on_disk(dir.path(), latest));
        assert_eq!(files, latest_slices_on_disk(dir.path(), latest));
        assert_eq!(files.keys().collect::<Vec<_>>(), vec![""]);
    }
}

/// A table with no commit and a commit that has a savepoint are refused, and
/// a refusal writes nothing.
#[tokio::test]
async fn test_create_savepoint_refused_without_a_commit_or_twice() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    assert!(matches!(
        table.create_savepoint(SavepointOptions::default()).await,
        Err(CoreError::TimelineNoCommit)
    ));
    table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    table
        .create_savepoint(SavepointOptions::default())
        .await
        .unwrap();
    let message = invalid_message(table.create_savepoint(SavepointOptions::default()).await);
    assert!(message.contains("already has a savepoint"), "{message}");
    let timeline = dir.path().join(".hoodie/timeline");

    // Without a completion time in its name, as on timeline layout 1.
    let [inflight, completed] = savepoint_files(dir.path()).try_into().unwrap();
    let (requested_time, _) = completed.split_once('_').unwrap();
    let legacy = format!("{requested_time}.savepoint");
    std::fs::rename(timeline.join(&completed), timeline.join(&legacy)).unwrap();
    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let message = invalid_message(table.create_savepoint(SavepointOptions::default()).await);
    assert!(message.contains("already has a savepoint"), "{message}");
    assert_eq!(savepoint_files(dir.path()), [legacy, inflight]);
    table.delete_savepoint(requested_time).await.unwrap();
    assert!(savepoint_files(dir.path()).is_empty());
}

/// A subdirectory of a partition does not leave the partition's files out of
/// the savepoint of a table without a metadata table.
#[tokio::test]
async fn test_create_savepoint_lists_a_partition_with_a_subdirectory() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_metadata_table_enabled(false)
        .create()
        .await
        .unwrap();
    table
        .append([batch(&[("a", "sf", 1), ("b", "nyc", 2)])])
        .await
        .unwrap();
    let subdirectory = dir.path().join("city=sf/notes");
    std::fs::create_dir(&subdirectory).unwrap();
    std::fs::write(subdirectory.join("readme.txt"), b"").unwrap();
    let savepoint = table
        .create_savepoint(SavepointOptions::default())
        .await
        .unwrap();
    let files = pinned(&savepoint_on_disk(dir.path(), &savepoint.requested_time));
    assert!(files.keys().eq(["city=nyc", "city=sf"]), "{files:?}");
}

/// A write requested before the commit is part of that version once it
/// completes, and the savepoint would not pin its files. A compaction only
/// rewrites the slices that are pinned.
#[tokio::test]
async fn test_create_savepoint_refused_while_an_earlier_write_is_pending() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let first = table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    let first = first.requested_time.unwrap();
    let second = table.append([batch(&[("b", "sf", 2)])]).await.unwrap();
    let second = second.requested_time.unwrap();
    let timeline = dir.path().join(".hoodie/timeline");
    let between = format!("{:017}", first.parse::<u64>().unwrap() + 1);
    assert!(between < second);
    let after = "29990101000000001";
    for (instant, action, refuses) in [
        (&*between, "commit", true),
        (&*between, "deltacommit", true),
        (&*between, "replacecommit", true),
        (&*between, "clustering", true),
        (&*between, "compaction", false),
        (&*between, "logcompaction", false),
        (after, "commit", false),
    ] {
        let requested = timeline.join(format!("{instant}.{action}.requested"));
        std::fs::write(&requested, b"").unwrap();
        let result = table.create_savepoint(SavepointOptions::default()).await;
        if refuses {
            let message = invalid_message(result);
            assert!(
                message.contains(instant) && message.contains("has not completed"),
                "{action}: {message}"
            );
            assert!(savepoint_files(dir.path()).is_empty(), "{action}");
        } else {
            assert_eq!(result.unwrap().requested_time, second, "{action}");
            table.delete_savepoint(&second).await.unwrap();
        }
        std::fs::remove_file(requested).unwrap();
    }
}

/// Java rolls back no commit that has a savepoint, so a pending rollback or
/// restore of the commit could not finish. One of an earlier commit, archived or
/// not, can delete files the savepoint lists. One of a failed write cannot.
#[tokio::test]
async fn test_create_savepoint_refused_while_a_rollback_of_the_commit_is_pending() {
    use apache_avro::types::{Record, Value};
    let restore_plan = |instant: &str| {
        let schema = apache_avro::Schema::parse_str(
            r#"{"type": "record", "name": "HoodieRestorePlan", "fields": [
                {"name": "instantsToRollback", "type": {"type": "array", "items":
                 {"type": "record", "name": "HoodieInstantInfo", "fields": [
                  {"name": "commitTime", "type": "string"},
                  {"name": "action", "type": "string"}]}}},
                {"name": "version", "type": ["int", "null"]}]}"#,
        )
        .unwrap();
        let instant = Value::Record(vec![
            ("commitTime".into(), Value::from(instant)),
            ("action".into(), Value::from("commit")),
        ]);
        let mut plan = Record::new(&schema).unwrap();
        plan.put("instantsToRollback", Value::Array(vec![instant]));
        plan.put("version", Value::Union(0, Box::new(Value::Int(2))));
        let mut writer = apache_avro::Writer::new(&schema, Vec::new());
        writer.append(plan).unwrap();
        writer.into_inner().unwrap()
    };
    let rollback_plan = |instant: &str| {
        HoodieRollbackPlan {
            instant_to_rollback: Some(HoodieInstantInfo {
                commit_time: instant.to_string(),
                action: "commit".to_string(),
            }),
            rollback_requests: Some(vec![]),
            version: Some(1),
        }
        .to_avro_bytes()
        .unwrap()
    };

    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let first = table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    let first = first.requested_time.unwrap();
    let second = table.append([batch(&[("b", "sf", 2)])]).await.unwrap();
    let second = second.requested_time.unwrap();
    let failed = format!("{:017}", first.parse::<u64>().unwrap() + 1);
    assert!(failed < second);
    let timeline = dir.path().join(".hoodie/timeline");
    for (action, plan) in [
        ("rollback", &rollback_plan as &dyn Fn(&str) -> Vec<u8>),
        ("restore", &restore_plan),
    ] {
        let requested = timeline.join(format!("29990101000000001.{action}.requested"));
        for undone in ["20200101000000000", &first, &second] {
            std::fs::write(&requested, plan(undone)).unwrap();
            let message =
                invalid_message(table.create_savepoint(SavepointOptions::default()).await);
            assert!(
                message.contains(&format!("undoes commit {undone} has not completed")),
                "{action}: {message}"
            );
            assert!(savepoint_files(dir.path()).is_empty(), "{action}");
        }

        std::fs::write(&requested, plan(&failed)).unwrap();
        let created = table
            .create_savepoint(SavepointOptions::default())
            .await
            .unwrap();
        assert_eq!(created.requested_time, second, "{action}");
        table.delete_savepoint(&second).await.unwrap();

        // An empty plan, as a crash can leave one.
        std::fs::write(&requested, b"").unwrap();
        let created = table.create_savepoint(SavepointOptions::default()).await;
        if action == "rollback" {
            created.unwrap();
            table.delete_savepoint(&second).await.unwrap();
        } else {
            let error = created.unwrap_err().to_string();
            let file = requested.file_name().unwrap().to_string_lossy();
            assert!(error.contains(&*file), "{error}");
        }
        std::fs::remove_file(requested).unwrap();
    }
}

/// Savepoints are written under the in-process lock only, so a table set up for
/// concurrent writers is refused.
#[tokio::test]
async fn test_savepoint_refused_with_concurrent_writers() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let commit = table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    let commit = commit.requested_time.unwrap();
    let mut table = Table::new_with_options(
        dir.path().to_str().unwrap(),
        [(
            "hoodie.write.concurrency.mode",
            "OPTIMISTIC_CONCURRENCY_CONTROL",
        )],
    )
    .await
    .unwrap();
    let created = table.create_savepoint(SavepointOptions::default()).await;
    assert!(
        matches!(created, Err(CoreError::Unsupported(_))),
        "{created:?}"
    );
    let deleted = table.delete_savepoint(&commit).await;
    assert!(
        matches!(deleted, Err(CoreError::Unsupported(_))),
        "{deleted:?}"
    );
}

/// Only one base file format is listed, so a savepoint would miss the files of
/// the others.
#[tokio::test]
async fn test_savepoint_refused_with_multiple_base_file_formats() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    let properties = dir.path().join(".hoodie/hoodie.properties");
    let key = "hoodie.table.multiple.base.file.formats.enable";
    let kept: String = std::fs::read_to_string(&properties)
        .unwrap()
        .lines()
        .filter(|line| !line.starts_with(key))
        .map(|line| format!("{line}\n"))
        .collect();
    std::fs::write(&properties, format!("{kept}{key}=true\n")).unwrap();
    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let created = table.create_savepoint(SavepointOptions::default()).await;
    assert!(
        matches!(created, Err(CoreError::Unsupported(_))),
        "{created:?}"
    );
}

/// The first commit left active while later ones are archived, as Java leaves a
/// savepointed one with `hoodie.archive.beyond.savepoint=true`: files of the
/// archived commits are not listed, so a savepoint would miss them.
#[tokio::test]
async fn test_savepoint_refused_when_commits_are_archived_after_an_active_one() {
    let dir = tempdir().unwrap();
    let options = [
        ("hoodie.keep.min.commits", "2"),
        ("hoodie.keep.max.commits", "3"),
        ("hoodie.metadata.compact.max.delta.commits", "2"),
    ];
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, &options).await;
    let first = table.append([batch(&[("k0", "sf", 0)])]).await.unwrap();
    let first = first.requested_time.unwrap();
    let timeline = dir.path().join(".hoodie/timeline");
    let of_first = || -> Vec<(std::path::PathBuf, Vec<u8>)> {
        std::fs::read_dir(&timeline)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|path| {
                let name = path.file_name().unwrap().to_string_lossy();
                name.starts_with(first.as_str())
            })
            .map(|path| (path.clone(), std::fs::read(path).unwrap()))
            .collect()
    };
    let kept = of_first();
    for i in 1..10 {
        table
            .append([batch(&[(&format!("k{i}"), "sf", i)])])
            .await
            .unwrap();
    }
    assert!(of_first().is_empty(), "the first commit is archived");
    let savepoint = table.create_savepoint(SavepointOptions::default()).await;
    let savepoint = savepoint.expect("archival from the oldest commit leaves no gap");
    table
        .delete_savepoint(&savepoint.requested_time)
        .await
        .unwrap();
    for (path, bytes) in kept {
        std::fs::write(path, bytes).unwrap();
    }
    let created = table.create_savepoint(SavepointOptions::default()).await;
    assert!(
        matches!(&created, Err(CoreError::Unsupported(m)) if m.contains(&first)),
        "{created:?}"
    );
}

/// Delete removes both files; the commit can be savepointed again, and a
/// second delete fails.
#[tokio::test]
async fn test_delete_savepoint_then_recreate() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let commit = table
        .append([batch(&[("a", "sf", 1)])])
        .await
        .unwrap()
        .requested_time
        .unwrap();
    table
        .create_savepoint(SavepointOptions::default())
        .await
        .unwrap();
    table.delete_savepoint(&commit).await.unwrap();
    assert!(table.savepoints().await.unwrap().is_empty());
    let timeline = dir.path().join(".hoodie/timeline");
    assert!(std::fs::read_dir(&timeline).unwrap().all(|e| {
        !e.unwrap()
            .file_name()
            .to_string_lossy()
            .contains("savepoint")
    }));
    let message = invalid_message(table.delete_savepoint(&commit).await);
    assert!(message.contains("No savepoint"), "{message}");

    let again = table
        .create_savepoint(SavepointOptions::default())
        .await
        .unwrap();
    assert_eq!(again.requested_time, commit);
    assert_eq!(table.savepoints().await.unwrap(), vec![again]);
}

/// A create that crashed between its two puts left an inflight file only;
/// it pins nothing, is not listed, and the next create redoes it.
#[tokio::test]
async fn test_create_savepoint_recovers_inflight_leftover() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let commit = table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    let commit = commit.requested_time.unwrap();
    let timeline = dir.path().join(".hoodie/timeline");
    std::fs::write(timeline.join(format!("{commit}.savepoint.inflight")), b"").unwrap();
    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert!(table.savepoints().await.unwrap().is_empty());
    let savepoint = table
        .create_savepoint(SavepointOptions::default())
        .await
        .unwrap();
    assert_eq!(savepoint.requested_time, commit);
    assert_eq!(table.savepoints().await.unwrap(), vec![savepoint]);
    table.append([batch(&[("b", "sf", 2)])]).await.unwrap();
    assert_eq!(ids(&table, ReadOptions::new()).await.len(), 2);
}

/// A delete that crashed after the completed file left an inflight file only,
/// and the next delete removes it.
#[tokio::test]
async fn test_delete_savepoint_finishes_a_crashed_delete() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let commit = table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    let commit = commit.requested_time.unwrap();
    let timeline = dir.path().join(".hoodie/timeline");
    let inflight = timeline.join(format!("{commit}.savepoint.inflight"));
    std::fs::write(&inflight, b"").unwrap();
    table.delete_savepoint(&commit).await.unwrap();
    assert!(!inflight.exists());
    let message = invalid_message(table.delete_savepoint(&commit).await);
    assert!(message.contains("No savepoint"), "{message}");
}

/// Archival stops at a hudi-rs savepoint and keeps its instant active, and
/// the commits archived below it still read as committed.
#[tokio::test]
async fn test_archival_stops_at_hudi_rs_savepoint() {
    let dir = tempdir().unwrap();
    let mut table = create(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        &[
            ("hoodie.keep.min.commits", "2"),
            ("hoodie.keep.max.commits", "3"),
            ("hoodie.metadata.compact.max.delta.commits", "2"),
        ],
    )
    .await;
    let mut commits = Vec::new();
    for i in 0..2 {
        commits.push(
            table
                .append([batch(&[(&format!("k{i}"), "sf", i)])])
                .await
                .unwrap()
                .requested_time
                .unwrap(),
        );
    }
    let savepointed = commits[1].clone();
    table
        .create_savepoint(SavepointOptions::default())
        .await
        .unwrap();
    for i in 2..10 {
        table
            .append([batch(&[(&format!("k{i}"), "sf", i)])])
            .await
            .unwrap();
    }
    let names: Vec<String> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    assert!(
        !names
            .iter()
            .any(|n| n.starts_with(&format!("{}_", commits[0])) && n.ends_with(".commit")),
        "the commit below the savepoint is archived: {names:?}"
    );
    assert!(
        names
            .iter()
            .any(|n| n.starts_with(&format!("{savepointed}_")) && n.ends_with(".commit")),
        "the savepointed commit stays active: {names:?}"
    );
    assert_eq!(table.savepoints().await.unwrap().len(), 1);
    let reopened = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(ids(&reopened, ReadOptions::new()).await.len(), 10);
}

/// A table version this writer does not write is refused, and its
/// savepoints still list.
#[tokio::test]
async fn test_savepoint_refused_on_table_version_6() {
    let path = SampleTable::V6Nonpartitioned.path_to_cow_fresh();
    let mut table = Table::new(&path).await.unwrap();
    assert!(table.savepoints().await.unwrap().is_empty());
    let result = table.create_savepoint(SavepointOptions::default()).await;
    assert!(
        matches!(result, Err(CoreError::Unsupported(_))),
        "{result:?}"
    );
    let result = table.delete_savepoint("20240418173551906").await;
    assert!(
        matches!(result, Err(CoreError::Unsupported(_))),
        "{result:?}"
    );
}

/// A savepoint Spark wrote lists on both timeline layouts, with a completion
/// time only where the layout records one. An inflight one is not listed, and
/// one that cannot be read fails the listing by name.
#[tokio::test]
async fn test_lists_spark_savepoints_on_both_timeline_layouts() {
    let bytes = include_bytes!("data/savepoint/java_1_2_1.savepoint");
    let completion = "20991231000000000";
    for (path, timeline, layout_two) in [
        (
            SampleTable::V9TxnsSimpleNometa.path_to_cow_fresh(),
            ".hoodie/timeline",
            true,
        ),
        (
            SampleTable::V6Nonpartitioned.path_to_cow_fresh(),
            ".hoodie",
            false,
        ),
    ] {
        let timeline = Path::new(&path).join(timeline);
        let table = Table::new(&path).await.unwrap();
        assert!(table.savepoints().await.unwrap().is_empty());
        let mut commits: Vec<String> = std::fs::read_dir(&timeline)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.ends_with(".commit"))
            .map(|name| name[..17].to_string())
            .collect();
        commits.sort();
        let (first, last) = (&commits[0], &commits[commits.len() - 1]);
        assert_ne!(first, last);
        let name = |instant: &str| match layout_two {
            true => format!("{instant}_{completion}.savepoint"),
            false => format!("{instant}.savepoint"),
        };
        std::fs::write(timeline.join(name(first)), bytes).unwrap();
        std::fs::write(timeline.join(format!("{last}.savepoint.inflight")), b"").unwrap();

        let table = Table::new(&path).await.unwrap();
        let savepoints = table.savepoints().await.unwrap();
        assert_eq!(savepoints.len(), 1, "{path}");
        assert_eq!(&savepoints[0].requested_time, first);
        assert_eq!(
            savepoints[0].completion_time.as_deref(),
            layout_two.then_some(completion)
        );
        assert_eq!(savepoints[0].user, "spark_user");
        assert_eq!(savepoints[0].comments, "tag=from_spark");
        assert!(savepoints[0].created_at_millis > 0);

        std::fs::write(timeline.join(name(last)), b"not avro").unwrap();
        let table = Table::new(&path).await.unwrap();
        let error = table.savepoints().await.unwrap_err();
        assert!(matches!(error, CoreError::Timeline(_)), "{error:?}");
        assert!(error.to_string().contains(&name(last)), "{error}");
    }
}
