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

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, BooleanArray, Int32Array, Int64Array, StringArray, StructArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use hudi_core::config::error::ConfigError;
use hudi_core::config::read::HudiReadConfig;
use hudi_core::config::table::{HudiTableConfig, TableTypeValue};
use hudi_core::error::CoreError;
use hudi_core::index::{HoodieIndex, HoodieKey, SimpleIndex};
use hudi_core::metadata::commit::HoodieCommitMetadata;
use hudi_core::table::partition::PartitionPruner;
use hudi_core::table::{QueryType, ReadOptions, Table, UpsertOptions};
use tempfile::tempdir;

fn sample_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
            Arc::new(Int64Array::from(vec![1, 2, 3])),
        ],
    )
    .unwrap()
}

fn batch(rows: Vec<(&str, i64)>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|(_, value)| *value).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn ordered_batch(rows: Vec<(&str, i64, i64)>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
        Field::new("event_time", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|(_, value, _)| *value).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter()
                    .map(|(_, _, event_time)| *event_time)
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn partitioned_batch(rows: Vec<(&str, &str, i64)>) -> RecordBatch {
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

fn rows_by_id(batches: &[RecordBatch]) -> Vec<(String, i64)> {
    let mut rows = batches
        .iter()
        .flat_map(|batch| {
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
            (0..batch.num_rows())
                .map(|index| (ids.value(index).to_string(), values.value(index)))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

/// The base file of the table's only file slice, relative to the table base.
async fn only_base_file(table: &Table) -> String {
    let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
    assert_eq!(slices.len(), 1);
    slices[0].base_file_relative_path().unwrap().unwrap()
}

#[tokio::test]
async fn test_create_and_append_then_read() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();

    let mut table = Table::create(base_uri)
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();

    let result = table.append([sample_batch()]).await.unwrap();
    assert_eq!((result.num_writes, result.num_inserts), (3, 3));
    let instant = result.requested_time.as_deref().unwrap();
    let base_file = only_base_file(&table).await;
    assert!(
        dir.path().join(&base_file).is_file(),
        "base file should exist at {base_file}"
    );
    let timeline = dir.path().join(".hoodie/timeline");
    let commit_file = timeline.join(format!(
        "{instant}_{}.commit",
        result.completion_time.as_deref().unwrap()
    ));
    assert!(
        commit_file.is_file(),
        "commit file should exist at {}",
        commit_file.display()
    );
    assert!(
        timeline
            .join(format!("{instant}.commit.requested"))
            .is_file(),
        "data timeline should fence with .commit.requested"
    );
    assert!(
        timeline.join(format!("{instant}.inflight")).is_file(),
        "data timeline should fence with .inflight"
    );

    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3);
}

#[tokio::test]
async fn test_mdt_failure_before_commit_leaves_no_completed_data_instant() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let mut table = Table::create(root.to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_metadata_table_enabled(true)
        .create()
        .await
        .unwrap();

    // Corrupt MDT so the post-data MDT update fails before the data commit is finalized.
    let mdt = root.join(".hoodie/metadata");
    std::fs::remove_dir_all(&mdt).unwrap();
    std::fs::write(&mdt, b"not-a-directory").unwrap();

    let err = table.append([sample_batch()]).await.unwrap_err();
    assert!(
        matches!(err, hudi_core::error::CoreError::Storage(_))
            || err.to_string().to_lowercase().contains("metadata")
            || err.to_string().to_lowercase().contains("not a directory")
            || err.to_string().to_lowercase().contains("file"),
        "expected MDT write failure, got {err}"
    );

    let timeline = root.join(".hoodie/timeline");
    let completed: Vec<_> = std::fs::read_dir(&timeline)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.contains(".commit") && !n.contains(".requested") && !n.contains(".inflight"))
        .collect();
    assert!(
        completed.is_empty(),
        "failed MDT update must not leave a completed data commit: {completed:?}"
    );
}

/// Every file under `base/relative`, by path relative to it, sorted; empty
/// when the directory does not exist.
fn files_under(base: &std::path::Path, relative: &str) -> Vec<String> {
    fn walk(root: &std::path::Path, dir: &std::path::Path, out: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(root, &path, out);
            } else {
                out.push(
                    path.strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .to_string(),
                );
            }
        }
    }
    let root = base.join(relative);
    let mut out = Vec::new();
    walk(&root, &root, &mut out);
    out.sort();
    out
}

/// The data timeline, the metadata timeline and the marker directory, which
/// a write that commits nothing leaves as they were.
fn timelines_and_markers(base: &std::path::Path) -> [Vec<String>; 3] {
    [
        files_under(base, ".hoodie/timeline"),
        files_under(base, ".hoodie/metadata/.hoodie/timeline"),
        files_under(base, ".hoodie/.temp"),
    ]
}

fn nullable_value_batch(nullable: bool, ids: Vec<&str>, values: Vec<Option<i64>>) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, nullable),
        ])),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .unwrap()
}

/// A rejected write must leave no instant on the data timeline.
fn assert_no_instant(base: &std::path::Path) {
    let names: Vec<String> = std::fs::read_dir(base.join(".hoodie/timeline"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .filter(|name| name.starts_with('2'))
        .collect();
    assert!(names.is_empty(), "rejected write left instants: {names:?}");
}

/// hoodie.properties is written and read with the Java `Properties` escapes,
/// so names and a pretty-printed create schema survive a reopen.
#[tokio::test]
async fn test_properties_preserve_names_and_formatted_schema() {
    for (name, escaped) in [
        (r"café a=b:c\d", r"caf\u00E9 a\=b\:c\\d"),
        (" review", r"\ review"),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let schema = r#"{
  "type": "record",
  "name": "record",
  "fields": [{"name": "id", "type": "string"}, {"name": "value", "type": "long"}]
}"#;
        Table::create(path)
            .with_table_name(name)
            .with_record_key_fields(["id"])
            .with_option(HudiTableConfig::CreateSchema, schema)
            .create()
            .await
            .unwrap();
        let reopened = Table::new(path).await.unwrap();
        let actual: String = reopened
            .hudi_configs
            .get(HudiTableConfig::TableName)
            .unwrap()
            .into();
        assert_eq!(actual, name);
        assert_eq!(
            reopened.get_schema().await.unwrap().fields().len(),
            2,
            "{name}"
        );
        let props = std::fs::read_to_string(dir.path().join(".hoodie/hoodie.properties")).unwrap();
        assert!(props.is_ascii(), "{props}");
        assert!(
            props.contains(&format!("hoodie.table.name={escaped}\n")),
            "{props}"
        );
        let metadata = std::fs::read_to_string(
            dir.path()
                .join(".hoodie/metadata/.hoodie/hoodie.properties"),
        )
        .unwrap();
        assert!(
            metadata.contains(&format!("hoodie.table.name={escaped}_metadata\n")),
            "{metadata}"
        );
    }
}

#[tokio::test]
async fn test_create_rejects_managed_option_overrides_before_persisting() {
    for (key, value) in [
        ("hoodie.table.name", "renamed"),
        ("hoodie.table.version", "6"),
        ("hoodie.metadata.enable", "false"),
        (
            "hoodie.table.index.defs.path",
            ".hoodie/.index_defs/custom.json",
        ),
    ] {
        let dir = tempdir().unwrap();
        let error = Table::create(dir.path().to_str().unwrap())
            .with_table_name("original")
            .with_record_key_fields(["id"])
            .with_option(key, value)
            .create()
            .await
            .err()
            .unwrap_or_else(|| panic!("{key} override accepted"));
        assert!(error.to_string().contains(key), "{key}: {error}");
        assert!(
            !dir.path().join(".hoodie").exists(),
            "{key} left a partial table"
        );
    }
}

/// The Java writer's record index switch and its alternative key turn the
/// record index on or off like `with_record_index_enabled`.
#[tokio::test]
async fn test_create_reads_java_record_index_switch() {
    const KEY: &str = "hoodie.metadata.global.record.level.index.enable";
    const ALTERNATIVE: &str = "hoodie.metadata.record.index.enable";
    for (options, enabled) in [
        (vec![(KEY, "false")], false),
        (vec![(ALTERNATIVE, "FALSE")], false),
        (vec![(KEY, "true")], true),
        (vec![(KEY, "true"), (ALTERNATIVE, "false")], true),
    ] {
        let dir = tempdir().unwrap();
        let mut builder = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .with_record_index_enabled(!enabled);
        for (key, value) in &options {
            builder = builder.with_option(*key, *value);
        }
        builder.create().await.unwrap();
        let properties =
            std::fs::read_to_string(dir.path().join(".hoodie/hoodie.properties")).unwrap();
        let partitions = properties
            .lines()
            .find_map(|line| line.strip_prefix("hoodie.table.metadata.partitions="))
            .unwrap();
        assert_eq!(
            partitions.split(',').any(|p| p == "record_index"),
            enabled,
            "{options:?}: {partitions}"
        );
        assert!(!properties.contains(KEY) && !properties.contains(ALTERNATIVE));
    }
}

#[tokio::test]
async fn test_create_rejects_existing_table() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();

    Table::create(base_uri)
        .with_table_name("trips")
        .create()
        .await
        .unwrap();

    let err = Table::create(base_uri)
        .with_table_name("trips")
        .create()
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Write(_)));
}

#[tokio::test]
async fn test_create_with_metadata_and_append_updates_files_partition() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_metadata_table_enabled(true)
        .create()
        .await
        .unwrap();
    table.append([sample_batch()]).await.unwrap();
    assert!(table.is_metadata_table_enabled());

    let reopened = Table::new(base_uri).await.unwrap();
    let partition_schema = reopened.get_partition_schema().await.unwrap();
    let pruner =
        PartitionPruner::new(&[], &partition_schema, reopened.hudi_configs.as_ref()).unwrap();
    let records = reopened
        .read_metadata_table_files_partition(&pruner)
        .await
        .unwrap();
    let files = records.get("").unwrap();
    let written: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".parquet"))
        .collect();
    assert_eq!(written.len(), 1);
    assert!(files.has_active_file(&written[0]));
}

#[tokio::test]
async fn test_append_writes_column_stats_and_partition_stats_mdt() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.append([sample_batch()]).await.unwrap();

    let col_stats_dir = dir.path().join(".hoodie/metadata/column_stats");
    let part_stats_dir = dir.path().join(".hoodie/metadata/partition_stats");
    assert!(col_stats_dir.is_dir());
    // Java disables partition_stats for non-partitioned tables.
    assert!(!part_stats_dir.exists());

    let col_bases: Vec<_> = std::fs::read_dir(&col_stats_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.ends_with(".hfile") && n.starts_with("col-stats-"))
        .collect();
    assert_eq!(
        col_bases.len(),
        2,
        "Java default column_stats FG count is 2"
    );

    let col_logs: Vec<_> = std::fs::read_dir(&col_stats_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.contains(".log."))
        .collect();
    assert!(
        !col_logs.is_empty(),
        "append should write column_stats HFile log blocks: {col_logs:?}"
    );
}

#[tokio::test]
async fn test_write_result_completion_time_matches_timeline() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let append = table.append([sample_batch()]).await.unwrap();
        let upsert = table
            .upsert([batch(vec![("a", 10), ("d", 4)])])
            .await
            .unwrap();
        let delete = table.delete("id = 'a'").await.unwrap();
        assert_eq!(delete.num_deletes, 1, "{table_type:?}");

        let timeline = table.get_timeline();
        let instants = match table_type {
            TableTypeValue::CopyOnWrite => timeline.get_completed_commits(false).await,
            TableTypeValue::MergeOnRead => timeline.get_completed_deltacommits(false).await,
        }
        .unwrap();
        for (verb, instant, completion_time) in [
            ("append", &append.requested_time, &append.completion_time),
            ("upsert", &upsert.requested_time, &upsert.completion_time),
            ("delete", &delete.requested_time, &delete.completion_time),
        ] {
            let completed = instants
                .iter()
                .find(|i| Some(&i.requested_time) == instant.as_ref())
                .unwrap_or_else(|| panic!("{table_type:?}: {verb} instant not on the timeline"));
            assert!(completion_time.is_some(), "{table_type:?} {verb}");
            assert_eq!(
                completion_time, &completed.completion_time,
                "{table_type:?} {verb}"
            );
        }

        let noop = table.delete("id = 'missing'").await.unwrap();
        assert_eq!(noop.num_deletes, 0, "{table_type:?}");
        assert_eq!(noop.completion_time, None, "{table_type:?}");
    }
}

#[tokio::test]
async fn test_upsert_delete_and_overwrite() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();

    table
        .upsert([batch(vec![("a", 1), ("b", 2)])])
        .await
        .unwrap();
    let upsert = table
        .upsert([batch(vec![("a", 10), ("c", 3)])])
        .await
        .unwrap();
    assert_eq!(upsert.num_updates, 1);
    assert_eq!(upsert.num_inserts, 1);

    let deleted = table.delete("id = 'b'").await.unwrap();
    assert_eq!(deleted.num_deletes, 1);
    let deleted = table.delete("id = 'a'").await.unwrap();
    assert_eq!(deleted.num_deletes, 1);
    let overwritten = table.overwrite([batch(vec![("z", 99)])]).await.unwrap();
    assert_eq!(overwritten.num_writes, 1);
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}

#[tokio::test]
async fn test_overwrite_replaces_all_partitions() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();
    table
        .append([partitioned_batch(vec![
            ("a", "sf", 1),
            ("b", "nyc", 2),
            ("c", "la", 3),
        ])])
        .await
        .unwrap();

    let overwritten = table
        .overwrite([partitioned_batch(vec![("z", "chi", 99), ("y", "bos", 98)])])
        .await
        .unwrap();
    assert_eq!(overwritten.num_writes, 2);
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("y".to_string(), 98), ("z".to_string(), 99)]
    );
}

#[tokio::test]
async fn test_dynamic_partition_overwrite_replaces_only_touched_partitions() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();
    table
        .append([partitioned_batch(vec![
            ("a", "sf", 1),
            ("b", "sf", 2),
            ("c", "nyc", 3),
            ("d", "la", 4),
        ])])
        .await
        .unwrap();

    let result = table
        .dynamic_partition_overwrite([partitioned_batch(vec![("x", "sf", 10), ("y", "sf", 11)])])
        .await
        .unwrap();
    assert_eq!(result.num_writes, 2);
    let rows = rows_by_id(&table.read(&ReadOptions::new()).await.unwrap());
    assert_eq!(
        rows,
        vec![
            ("c".to_string(), 3),
            ("d".to_string(), 4),
            ("x".to_string(), 10),
            ("y".to_string(), 11),
        ]
    );
}

#[tokio::test]
async fn test_partial_upsert_preserves_unselected_columns() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();

    table.upsert([batch(vec![("a", 1)])]).await.unwrap();
    table
        .upsert_with(
            [batch(vec![("a", 2)])],
            UpsertOptions {
                update_columns: Some(vec!["value".to_string()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.value(0), 2);
}

fn rows_with_event_time(batches: &[RecordBatch]) -> Vec<(String, i64, i64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let column = |name| batch.column_by_name(name).unwrap().as_any();
        let ids = column("id").downcast_ref::<StringArray>().unwrap();
        let values = column("value").downcast_ref::<Int64Array>().unwrap();
        let times = column("event_time").downcast_ref::<Int64Array>().unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row).to_string(),
                values.value(row),
                times.value(row),
            ));
        }
    }
    rows.sort();
    rows
}

/// A copy-on-write merge copies the stored rows of keys it does not touch as
/// they are, duplicates included, and a partial update takes its unselected
/// columns from the winning stored duplicate.
#[tokio::test]
async fn test_cow_merge_keeps_untouched_duplicates_and_partial_baseline() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .create()
        .await
        .unwrap();
    table
        .append([ordered_batch(vec![
            ("a", 1, 1),
            ("a", 2, 2),
            ("b", 100, 10),
            ("b", 50, 5),
        ])])
        .await
        .unwrap();

    table
        .upsert([ordered_batch(vec![("c", 3, 3)])])
        .await
        .unwrap();
    let row = |id: &str, value, event_time| (id.to_string(), value, event_time);
    assert_eq!(
        rows_with_event_time(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![
            row("a", 1, 1),
            row("a", 2, 2),
            row("b", 50, 5),
            row("b", 100, 10),
            row("c", 3, 3),
        ]
    );

    table
        .upsert_with(
            [ordered_batch(vec![("b", 999, 20)])],
            UpsertOptions {
                update_columns: Some(vec!["value".to_string()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        rows_with_event_time(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![
            row("a", 1, 1),
            row("a", 2, 2),
            row("b", 999, 10),
            row("c", 3, 3)
        ]
    );
}

/// An event-time upsert rewrites a file of several row groups keeping the
/// stored rows in place: a stored row that wins over its stored duplicate and
/// the incoming row stays where it was, the losers drop out, and the incoming
/// winners follow the stored rows in input order.
#[tokio::test]
async fn test_cow_event_time_upsert_keeps_a_winning_stored_row_in_place() {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_option("hoodie.parquet.block.size", "2")
        .with_option("hoodie.copyonwrite.record.size.estimate", "1")
        .create()
        .await
        .unwrap();
    table
        .append([ordered_batch(vec![
            ("a", 1, 1),
            ("b", 100, 10),
            ("c", 3, 3),
            ("b", 50, 5),
            ("d", 4, 4),
            ("e", 5, 5),
        ])])
        .await
        .unwrap();
    table
        .upsert([ordered_batch(vec![
            ("f", 6, 6),
            ("b", 70, 7),
            ("c", 30, 30),
        ])])
        .await
        .unwrap();

    let file = std::fs::File::open(dir.path().join(only_base_file(&table).await)).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    assert!(reader.metadata().num_row_groups() > 1);
    let mut rows = Vec::new();
    for batch in reader.build().unwrap() {
        let batch = batch.unwrap();
        let column = |name| batch.column_by_name(name).unwrap().as_any();
        let ids = column("id").downcast_ref::<StringArray>().unwrap();
        let values = column("value").downcast_ref::<Int64Array>().unwrap();
        let times = column("event_time").downcast_ref::<Int64Array>().unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row).to_string(),
                values.value(row),
                times.value(row),
            ));
        }
    }
    let row = |id: &str, value, event_time| (id.to_string(), value, event_time);
    assert_eq!(
        rows,
        vec![
            row("a", 1, 1),
            row("b", 100, 10),
            row("d", 4, 4),
            row("e", 5, 5),
            row("f", 6, 6),
            row("c", 30, 30),
        ]
    );
}

/// On an event-time ordered table a partial update that sets the ordering
/// field merges by it; one that does not wins as under commit-time ordering
/// and keeps the stored ordering value.
#[tokio::test]
async fn test_partial_upsert_orders_by_event_time_only_when_setting_it() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .create()
        .await
        .unwrap();
    table
        .upsert([ordered_batch(vec![("a", 1, 10)])])
        .await
        .unwrap();
    let partial = |columns: &[&str]| UpsertOptions {
        update_columns: Some(columns.iter().map(|c| c.to_string()).collect()),
        ..Default::default()
    };
    let rows = |batches: Vec<RecordBatch>| rows_with_event_time(&batches);

    table
        .upsert_with([ordered_batch(vec![("a", 2, 5)])], partial(&["value"]))
        .await
        .unwrap();
    assert_eq!(
        rows(table.read(&ReadOptions::new()).await.unwrap()),
        vec![("a".to_string(), 2, 10)]
    );

    for (value, event_time, expected) in [(3, 1, (2, 10)), (4, 20, (4, 20))] {
        table
            .upsert_with(
                [ordered_batch(vec![("a", value, event_time)])],
                partial(&["value", "event_time"]),
            )
            .await
            .unwrap();
        assert_eq!(
            rows(table.read(&ReadOptions::new()).await.unwrap()),
            vec![("a".to_string(), expected.0, expected.1)]
        );
    }
}

/// A partial update that leaves the ordering field out also dedupes its batch
/// and moves partitions by commit time: the last duplicate wins, and a lower
/// ordering value does not keep the row in its old partition.
#[tokio::test]
async fn test_partial_upsert_without_ordering_field_dedupes_and_moves_by_commit_time() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city", "zone"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    table
        .append([zoned_batch(&[("a", "sf", "z1", 10, 1)])])
        .await
        .unwrap();
    table
        .upsert_with(
            [zoned_batch(&[
                ("a", "ny", "z1", 1, 7),
                ("a", "ny", "z1", 0, 8),
            ])],
            UpsertOptions {
                update_columns: Some(vec!["city".to_string(), "value".to_string()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let rows = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    let column = |name: &str| {
        arrow::util::display::array_value_to_string(rows.column_by_name(name).unwrap(), 0).unwrap()
    };
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(
        [column("city"), column("ts"), column("value")],
        ["ny", "10", "8"].map(String::from)
    );
}

fn zoned_batch(rows: &[(&str, &str, &str, i64, i64)]) -> RecordBatch {
    let column =
        |index: usize| -> Vec<&str> { rows.iter().map(|r| [r.0, r.1, r.2][index]).collect() };
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("zone", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("value", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(column(0))),
            Arc::new(StringArray::from(column(1))),
            Arc::new(StringArray::from(column(2))),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.4).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

/// A partial upsert merges with the stored row before routing: the merged
/// partition decides whether the row moves, and a moved row keeps the
/// stored values of the columns it does not update.
#[tokio::test]
async fn test_partial_upsert_routes_by_merged_partition() {
    for (update_columns, expected) in [
        (vec!["value"], ("sf", "z1", "city=sf/zone=z1")),
        (vec!["city", "value"], ("ny", "z1", "city=ny/zone=z1")),
        (
            vec!["city", "zone", "value"],
            ("ny", "z9", "city=ny/zone=z9"),
        ),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut table = Table::create(path)
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city", "zone"])
            .create()
            .await
            .unwrap();
        table
            .append([zoned_batch(&[("a", "sf", "z1", 1, 10)])])
            .await
            .unwrap();
        table
            .upsert_with(
                [zoned_batch(&[("a", "ny", "z9", 2, 20)])],
                UpsertOptions {
                    update_columns: Some(update_columns.iter().map(|c| c.to_string()).collect()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let batches = Table::new(path)
            .await
            .unwrap()
            .read(&ReadOptions::new())
            .await
            .unwrap();
        let rows = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        let text = |name: &str| {
            let column =
                arrow::compute::cast(rows.column_by_name(name).unwrap(), &DataType::Utf8).unwrap();
            let column = column.as_any().downcast_ref::<StringArray>().unwrap();
            (0..column.len())
                .map(|i| column.value(i).to_string())
                .collect::<Vec<_>>()
        };
        let (city, zone, partition_path) = expected;
        assert_eq!(
            [
                text("id"),
                text("city"),
                text("zone"),
                text("ts"),
                text("value"),
                text("_hoodie_partition_path")
            ],
            [
                vec!["a".to_string()],
                vec![city.to_string()],
                vec![zone.to_string()],
                vec!["1".to_string()],
                vec!["20".to_string()],
                vec![partition_path.to_string()]
            ],
            "{update_columns:?}"
        );

        // The index must point at the row's final location.
        table
            .upsert([zoned_batch(&[("a", city, zone, 3, 30)])])
            .await
            .unwrap();
        let rows: usize = table
            .read(&ReadOptions::new())
            .await
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, 1, "{update_columns:?}");
    }
}

#[tokio::test]
async fn test_partial_upsert_stale_event_time_keeps_lineage() {
    // A partial update whose ordering value LOSES the event-time merge must
    // not restamp the surviving old row: its commit lineage stays with the
    // original commit, so incremental readers do not re-emit it.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();
    table
        .upsert([ordered_batch(vec![("a", 1, 100)])])
        .await
        .unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let commit_time = |batches: &Vec<RecordBatch>| {
        batches[0]
            .column_by_name("_hoodie_commit_time")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
            .to_string()
    };
    let original_commit = commit_time(&batches);

    table
        .upsert_with(
            [ordered_batch(vec![("a", 2, 50)])],
            UpsertOptions {
                update_columns: Some(vec!["value".to_string(), "event_time".to_string()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.value(0), 1, "stale partial update must not win");
    assert_eq!(
        commit_time(&batches),
        original_commit,
        "rejected row must keep its original commit lineage"
    );
}

#[tokio::test]
async fn test_invalid_input_leaves_no_pending_instant() {
    // Deterministic input errors must surface before an instant is fenced:
    // the timeline is byte-identical before and after each failed call.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();
    let timeline_files = || {
        let mut names: Vec<String> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };

    // An empty record key on a fresh table exercises the keygen validation
    // pass in append (no table schema yet to catch it earlier).
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, true),
    ]));
    let empty_key = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![Some("")])),
            Arc::new(StringArray::from(vec![Some("sf")])),
        ],
    )
    .unwrap();
    let before = timeline_files();
    table.append([empty_key]).await.unwrap_err();
    assert_eq!(
        timeline_files(),
        before,
        "append must not fence on bad input"
    );

    table
        .append([partitioned_batch(vec![("a", "sf", 1)])])
        .await
        .unwrap();

    // Misspelled update column on COW upsert_with.
    let before = timeline_files();
    table
        .upsert_with(
            [partitioned_batch(vec![("a", "sf", 2)])],
            UpsertOptions {
                update_columns: Some(vec!["nope".to_string()]),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        timeline_files(),
        before,
        "upsert_with must not fence on unknown update column"
    );

    // COW update(): SET value type mismatch and all-meta SET are deterministic
    // input errors — no pending instant either.
    let before = timeline_files();
    let wrong_type = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(StringArray::from(vec!["oops"]))],
    )
    .unwrap();
    table.update("id = 'a'", wrong_type).await.unwrap_err();
    assert_eq!(
        timeline_files(),
        before,
        "update must not fence on SET type mismatch"
    );
    let all_meta = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "_hoodie_commit_time",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(StringArray::from(vec!["x"]))],
    )
    .unwrap();
    table.update("id = 'a'", all_meta).await.unwrap_err();
    assert_eq!(
        timeline_files(),
        before,
        "update must not fence on all-meta SET"
    );

    // A schema that cannot be expressed in commit metadata (UInt32 has no
    // Avro mapping) must fail before fencing or writing anything.
    let before = timeline_files();
    let unmappable = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("value", DataType::UInt32, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["u"])),
            Arc::new(StringArray::from(vec!["sf"])),
            Arc::new(arrow::array::UInt32Array::from(vec![1u32])),
        ],
    )
    .unwrap();
    table.append([unmappable.clone()]).await.unwrap_err();
    table.upsert([unmappable]).await.unwrap_err();
    assert_eq!(
        timeline_files(),
        before,
        "unmappable schema must not fence or write"
    );
}

#[tokio::test]
async fn test_create_rejects_unsupported_version_without_persisting() {
    // tv10 must be rejected before hoodie.properties or MDT files exist, so
    // the target stays usable for a corrected retry.
    let dir = tempdir().unwrap();
    Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_table_version(10)
        .create()
        .await
        .unwrap_err();
    assert!(
        !dir.path().join(".hoodie").exists(),
        "rejected create must leave the target empty"
    );
    // The corrected retry succeeds in the same location.
    Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
}

#[tokio::test]
async fn test_commit_time_ordering_ignores_ordering_field() {
    // A COMMIT_TIME_ORDERING table with an ordering field configured (the
    // common 0.x OverwriteWithLatestAvroPayload upgrade shape) must let the
    // newest write win, exactly as Java's CommitTimeRecordMerger does.
    // Deriving event-time semantics from the ordering field alone silently
    // dropped these updates.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_option("hoodie.record.merge.mode", "COMMIT_TIME_ORDERING")
        .with_option(
            "hoodie.record.merge.strategy.id",
            // Java's COMMIT_TIME_ORDERING strategy id: leaving create()'s
            // event-time id in place would be a self-contradictory table that
            // Java itself rejects (inferMergingConfigsForPreV9Table).
            "ce9acb64-bde0-424c-9b91-f6ebba25356d",
        )
        .create()
        .await
        .unwrap();
    table
        .upsert([ordered_batch(vec![("a", 1, 100)])])
        .await
        .unwrap();
    // Lower ordering value, newer commit: commit-time ordering keeps it.
    table
        .upsert([ordered_batch(vec![("a", 2, 50)])])
        .await
        .unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(
        values.value(0),
        2,
        "COMMIT_TIME_ORDERING must take the newest write"
    );
}

#[tokio::test]
async fn test_commit_time_ordering_in_batch_dedup_takes_last() {
    // In-batch dedupe must follow the merge mode too (Java routes it through
    // the merge-mode-derived merger): under COMMIT_TIME_ORDERING the last
    // occurrence wins even though its ordering value is lower.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_option("hoodie.record.merge.mode", "COMMIT_TIME_ORDERING")
        .with_option(
            "hoodie.record.merge.strategy.id",
            "ce9acb64-bde0-424c-9b91-f6ebba25356d",
        )
        .create()
        .await
        .unwrap();
    // One batch, same key twice: ordering 100 then 50.
    table
        .upsert([ordered_batch(vec![("a", 1, 100), ("a", 2, 50)])])
        .await
        .unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 1, "in-batch duplicates must collapse");
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(
        values.value(0),
        2,
        "COMMIT_TIME_ORDERING dedupe keeps the last occurrence"
    );
}

#[tokio::test]
async fn test_commit_time_ordering_inferred_from_legacy_payload() {
    // The shape this fix exists for: no explicit merge mode, a precombine
    // field, and the 0.x default payload class — Java infers
    // COMMIT_TIME_ORDERING, so the newest write must win.
    let dir = tempdir().unwrap();
    Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .create()
        .await
        .unwrap();
    // Rewrite hoodie.properties into the legacy shape: drop the merge mode and
    // strategy, name the deprecated payload class.
    let props_path = dir.path().join(".hoodie/hoodie.properties");
    let props = std::fs::read_to_string(&props_path).unwrap();
    let rewritten: String = props
        .lines()
        .filter(|l| {
            !l.starts_with("hoodie.record.merge.mode")
                && !l.starts_with("hoodie.record.merge.strategy.id")
        })
        .map(|l| format!("{l}\n"))
        .collect();
    std::fs::write(
        &props_path,
        format!(
            "{rewritten}hoodie.compaction.payload.class=org.apache.hudi.common.model.OverwriteWithLatestAvroPayload\n"
        ),
    )
    .unwrap();
    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();

    table
        .upsert([ordered_batch(vec![("a", 1, 100)])])
        .await
        .unwrap();
    table
        .upsert([ordered_batch(vec![("a", 2, 50)])])
        .await
        .unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(
        values.value(0),
        2,
        "an inferred COMMIT_TIME_ORDERING table must take the newest write"
    );
}

#[tokio::test]
async fn test_upsert_uses_event_time_ordering() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();

    table
        .upsert([ordered_batch(vec![("a", 1, 100)])])
        .await
        .unwrap();
    table
        .upsert([ordered_batch(vec![("a", 2, 50)])])
        .await
        .unwrap();

    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.value(0), 1);

    table
        .upsert([ordered_batch(vec![("a", 3, 100)])])
        .await
        .unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.value(0), 3);

    table
        .upsert([ordered_batch(vec![("a", 4, 200)])])
        .await
        .unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let values = batches[0]
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.value(0), 4);
}

/// Rows are `(id, value, event_time, _hoodie_is_deleted)`.
fn ordered_flagged_batch(rows: Vec<(&str, i64, i64, bool)>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
        Field::new("event_time", DataType::Int64, false),
        Field::new("_hoodie_is_deleted", DataType::Boolean, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(BooleanArray::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn ordered_flagged_rows(batches: &[RecordBatch]) -> Vec<(String, i64, i64, bool)> {
    let mut rows = Vec::new();
    for batch in batches {
        let column = |name: &str| batch.column_by_name(name).unwrap().as_any();
        let ids = column("id").downcast_ref::<StringArray>().unwrap();
        let values = column("value").downcast_ref::<Int64Array>().unwrap();
        let times = column("event_time").downcast_ref::<Int64Array>().unwrap();
        let deleted = column("_hoodie_is_deleted")
            .downcast_ref::<BooleanArray>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row).to_string(),
                values.value(row),
                times.value(row),
                deleted.value(row),
            ));
        }
    }
    rows.sort();
    rows
}

/// Copy-on-write event-time upserts into a group where most stored rows are
/// untouched: each touched key resolves by ordering value (ties go to the
/// incoming row), a winning delete marker removes the row, in-batch duplicates
/// keep the highest ordering value, untouched rows pass through, and a partial
/// update without the ordering field wins as under commit-time ordering.
#[tokio::test]
async fn test_cow_event_time_upsert_merges_only_touched_keys() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();
    let stored: Vec<_> = ["a", "b", "c", "d", "e", "f", "g", "h"]
        .into_iter()
        .zip(1..)
        .map(|(id, value)| (id, value, 100, false))
        .collect();
    table.upsert([ordered_flagged_batch(stored)]).await.unwrap();
    table
        .upsert([ordered_flagged_batch(vec![
            ("a", 10, 50, false),
            ("b", 20, 100, false),
            ("c", 30, 150, false),
            ("c", 31, 120, false),
            ("d", 40, 150, true),
            ("e", 50, 50, true),
            ("i", 90, 10, false),
            ("j", 100, 10, false),
            ("j", 101, 20, false),
        ])])
        .await
        .unwrap();
    table
        .upsert_with(
            [ordered_flagged_batch(vec![
                ("g", 70, 50, false),
                ("h", 80, 200, false),
            ])],
            UpsertOptions {
                update_columns: Some(vec!["value".to_string()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let expected = [
        ("a", 1, 100),
        ("b", 20, 100),
        ("c", 30, 150),
        ("e", 5, 100),
        ("f", 6, 100),
        ("g", 70, 100),
        ("h", 80, 100),
        ("i", 90, 10),
        ("j", 101, 20),
    ]
    .into_iter()
    .map(|(id, value, event_time)| (id.to_string(), value, event_time, false))
    .collect::<Vec<_>>();
    assert_eq!(ordered_flagged_rows(&batches), expected);
}

#[tokio::test]
async fn test_cow_upsert_natural_delete_applies_and_stale_upsert_skips_rewrite() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("natural_delete")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .create()
        .await
        .unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
        Field::new("event_time", DataType::Int64, true),
        Field::new("_hoodie_is_deleted", DataType::Boolean, false),
    ]));
    let mutation =
        |ids: Vec<&str>, values: Vec<i64>, times: Vec<Option<i64>>, deletes: Vec<bool>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(ids)),
                    Arc::new(Int64Array::from(values)),
                    Arc::new(Int64Array::from(times)),
                    Arc::new(BooleanArray::from(deletes)),
                ],
            )
            .unwrap()
        };
    table
        .upsert([mutation(
            vec!["a", "b"],
            vec![10, 20],
            vec![Some(100); 2],
            vec![false; 2],
        )])
        .await
        .unwrap();
    let options = ReadOptions::new();
    let original = table.get_file_slices(&options).await.unwrap();

    let stale = table
        .upsert([mutation(vec!["b"], vec![99], vec![Some(50)], vec![false])])
        .await
        .unwrap();
    assert_eq!(stale.num_writes, 0);
    let after_stale = table.get_file_slices(&options).await.unwrap();
    assert_eq!(after_stale.len(), original.len());
    assert_eq!(after_stale[0].base_file, original[0].base_file);

    let deleted = table
        .upsert([mutation(vec!["a"], vec![0], vec![None], vec![true])])
        .await
        .unwrap();
    assert_eq!(deleted.num_deletes, 1);
    let rows = table.read(&options).await.unwrap();
    assert_eq!(
        ordered_flagged_rows(&rows),
        vec![("b".to_string(), 20, 100, false)]
    );
}

/// File group reader version 1 returns rows marked deleted, so merge-on-read
/// writes that persist what the reader merged refuse it before they touch the
/// timeline. Keyed writes, which only append to the logs, still run.
#[tokio::test]
async fn test_mor_writes_of_merged_rows_refuse_reader_version_one() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .create()
        .await
        .unwrap();
    table
        .append([ordered_flagged_batch(vec![
            ("a", 1, 1, false),
            ("b", 2, 1, false),
        ])])
        .await
        .unwrap();
    table
        .upsert([ordered_flagged_batch(vec![("b", 2, 2, true)])])
        .await
        .unwrap();

    let open = async |version: &str| {
        let options = [(HudiReadConfig::FileGroupReaderVersion.as_ref(), version)];
        Table::new_with_options(base_uri, options).await.unwrap()
    };
    let timeline = || {
        let mut names: Vec<_> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let set_value = RecordBatch::try_from_iter([(
        "value",
        Arc::new(Int64Array::from(vec![9])) as arrow::array::ArrayRef,
    )])
    .unwrap();

    let before = timeline();
    let mut version_one = open("1").await;
    for (operation, error) in [
        ("compaction", version_one.compact().await.unwrap_err()),
        (
            "predicate delete",
            version_one.delete("value = 2").await.unwrap_err(),
        ),
        (
            "predicate update",
            version_one
                .update("value = 2", set_value)
                .await
                .unwrap_err(),
        ),
    ] {
        assert!(
            matches!(&error, CoreError::Unsupported(message)
                if message.starts_with(operation)
                    && message.contains("hoodie.read.file.group.reader.version=1")),
            "{operation}: {error}"
        );
    }
    assert_eq!(timeline(), before);

    version_one
        .upsert([ordered_flagged_batch(vec![("a", 5, 1, false)])])
        .await
        .unwrap();
    let mut version_two = open("2").await;
    assert!(
        version_two
            .compact()
            .await
            .unwrap()
            .requested_time
            .is_some()
    );
    let rows = version_two.read(&ReadOptions::new()).await.unwrap();
    assert_eq!(
        ordered_flagged_rows(&rows),
        [("a".to_string(), 5, 1, false)]
    );
}

#[tokio::test]
async fn test_merge_on_read_writes_parquet_logs_and_merges_snapshot() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("trips")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();

    let append = table
        .append([ordered_batch(vec![("a", 1, 1), ("b", 2, 1)])])
        .await
        .unwrap();
    assert!(
        dir.path()
            .join(format!(
                ".hoodie/timeline/{}_{}.deltacommit",
                append.requested_time.as_deref().unwrap(),
                append.completion_time.as_deref().unwrap()
            ))
            .is_file()
    );
    assert!(dir.path().join(only_base_file(&table).await).is_file());
    let incremental = table
        .read(
            &ReadOptions::new()
                .with_query_type(QueryType::Incremental)
                .with_start_timestamp("00000000000000000"),
        )
        .await
        .unwrap();
    assert_eq!(
        rows_by_id(&incremental),
        vec![("a".to_string(), 1), ("b".to_string(), 2)]
    );
    table
        .append([ordered_batch(vec![("d", 4, 1)])])
        .await
        .unwrap();

    let first_upsert = table
        .upsert([ordered_batch(vec![("a", 10, 2), ("c", 3, 1), ("d", 40, 2)])])
        .await
        .unwrap();
    assert_eq!(first_upsert.num_updates, 2);
    assert_eq!(first_upsert.num_inserts, 1);
    let second_upsert = table
        .upsert([ordered_batch(vec![("a", 20, 3)])])
        .await
        .unwrap();
    assert_eq!(second_upsert.num_updates, 1);

    let snapshot = table.read(&ReadOptions::new()).await.unwrap();
    assert_eq!(
        rows_by_id(&snapshot),
        vec![
            ("a".to_string(), 20),
            ("b".to_string(), 2),
            ("c".to_string(), 3),
            ("d".to_string(), 40),
        ]
    );

    let read_optimized = table
        .read(&ReadOptions::new().with_hudi_option("hoodie.read.use.read_optimized.mode", "true"))
        .await
        .unwrap();
    // Inserts land in base files, so read-optimized mode sees `c`; the
    // logged updates stay invisible until compaction.
    assert_eq!(
        rows_by_id(&read_optimized),
        vec![
            ("a".to_string(), 1),
            ("b".to_string(), 2),
            ("c".to_string(), 3),
            ("d".to_string(), 4),
        ]
    );

    let deleted = table
        .delete_keys([HoodieKey {
            record_key: "a".to_string(),
            partition_path: String::new(),
        }])
        .await
        .unwrap();
    assert_eq!(deleted.num_deletes, 1);
    let snapshot = table.read(&ReadOptions::new()).await.unwrap();
    assert_eq!(
        rows_by_id(&snapshot),
        vec![
            ("b".to_string(), 2),
            ("c".to_string(), 3),
            ("d".to_string(), 40),
        ]
    );
}

/// A delete by key carries no ordering value, so it applies whatever the type of
/// the ordering field, under both file group reader versions.
#[tokio::test]
async fn test_delete_keys_applies_for_every_ordering_type_and_reader_version() {
    let rows = |rows: Vec<(&str, i64, i64)>, ordering_type: &DataType| {
        let batch = ordered_batch(rows);
        let ordering = arrow::compute::cast(batch.column(2), ordering_type).unwrap();
        RecordBatch::try_from_iter([
            ("id", batch.column(0).clone()),
            ("value", batch.column(1).clone()),
            ("event_time", ordering),
        ])
        .unwrap()
    };

    for (ordering_type, ordering_field) in [
        (DataType::Utf8, Some("event_time")),
        (DataType::Float64, Some("event_time")),
        (DataType::Decimal128(20, 2), Some("event_time")),
        (
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Some("event_time"),
        ),
        (DataType::Int64, Some("event_time")),
        (DataType::Int64, None),
    ] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_ordering_fields(ordering_field)
            .create()
            .await
            .unwrap();
        table
            .upsert([rows(
                vec![("a", 1, 5), ("b", 1, 5), ("c", 1, 5)],
                &ordering_type,
            )])
            .await
            .unwrap();
        table
            .delete_keys(["a", "b"].map(|key| HoodieKey {
                record_key: key.to_string(),
                partition_path: String::new(),
            }))
            .await
            .unwrap();
        // Written after the delete, so it is kept despite its lower ordering.
        table
            .upsert([rows(vec![("b", 2, 3)], &ordering_type)])
            .await
            .unwrap();

        for reader_version in ["1", "2"] {
            let options = ReadOptions::new().with_hudi_option(
                HudiReadConfig::FileGroupReaderVersion.as_ref(),
                reader_version,
            );
            assert_eq!(
                rows_by_id(&table.read(&options).await.unwrap()),
                vec![("b".to_string(), 2), ("c".to_string(), 1)],
                "{ordering_type}, ordering field {ordering_field:?}, reader version {reader_version}"
            );
        }
    }
}

#[tokio::test]
async fn test_upsert_rejects_custom_merge_mode() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_option("hoodie.record.merge.mode", "CUSTOM")
        .create()
        .await
        .unwrap();

    let error = table.upsert([batch(vec![("a", 1)])]).await.unwrap_err();
    assert!(matches!(error, CoreError::Unsupported(_)));
    assert!(error.to_string().contains("CUSTOM"), "{error}");
}

#[tokio::test]
async fn test_write_operations_reject_empty_inputs() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();

    for error in [
        table.upsert(Vec::<RecordBatch>::new()).await.unwrap_err(),
        table
            .overwrite(Vec::<RecordBatch>::new())
            .await
            .unwrap_err(),
    ] {
        assert!(matches!(error, CoreError::Write(_)));
        assert!(error.to_string().contains("at least one"));
    }
}

#[tokio::test]
async fn test_delete_with_no_keys_is_noop() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.upsert([sample_batch()]).await.unwrap();

        let before = timelines_and_markers(dir.path());
        let by_keys = table.delete_keys(Vec::<HoodieKey>::new()).await.unwrap();
        let by_records = table
            .delete_records(Vec::<RecordBatch>::new())
            .await
            .unwrap();
        for result in [by_keys, by_records] {
            assert_eq!(result.num_deletes, 0, "{table_type:?}");
            assert_eq!(result.requested_time, None, "{table_type:?}");
            assert_eq!(result.completion_time, None, "{table_type:?}");
        }
        assert_eq!(timelines_and_markers(dir.path()), before, "{table_type:?}");
        assert_eq!(
            rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()).len(),
            sample_batch().num_rows(),
            "{table_type:?}"
        );

        let keyless_dir = tempdir().unwrap();
        let mut keyless = Table::create(keyless_dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .create()
            .await
            .unwrap();
        for error in [
            keyless
                .delete_keys(Vec::<HoodieKey>::new())
                .await
                .unwrap_err(),
            keyless
                .delete_records(Vec::<RecordBatch>::new())
                .await
                .unwrap_err(),
        ] {
            assert!(matches!(error, CoreError::Unsupported(_)), "{error}");
        }
    }
}

/// An empty delete is refused on a table that refuses a delete of a missing key, with the
/// same error, and neither leaves anything on the timelines.
#[tokio::test]
async fn test_delete_with_no_keys_refuses_what_a_delete_refuses() {
    for (table_type, key, value) in [
        (TableTypeValue::CopyOnWrite, "hoodie.keep.min.commits", "0"),
        (TableTypeValue::MergeOnRead, "hoodie.keep.min.commits", "0"),
        (
            TableTypeValue::CopyOnWrite,
            "hoodie.record.merge.mode",
            "CUSTOM",
        ),
        (
            TableTypeValue::MergeOnRead,
            "hoodie.populate.meta.fields",
            "false",
        ),
    ] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.upsert([sample_batch()]).await.unwrap();
        rewrite_table_props(dir.path(), &[], &[(key, value)]);
        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();

        let before = timelines_and_markers(dir.path());
        let missing = table
            .delete_keys([HoodieKey {
                record_key: "missing".to_string(),
                partition_path: String::new(),
            }])
            .await
            .unwrap_err();
        let empty = table
            .delete_keys(Vec::<HoodieKey>::new())
            .await
            .unwrap_err();
        let case = format!("{table_type:?} {key}={value}");
        assert!(missing.to_string().contains(key), "{case}: {missing}");
        assert_eq!(empty.to_string(), missing.to_string(), "{case}");
        assert_eq!(timelines_and_markers(dir.path()), before, "{case}");
    }
}

#[tokio::test]
async fn test_upsert_deduplicates_keys_and_delete_missing_key_is_noop() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();

    table.upsert([batch(vec![("a", 1)])]).await.unwrap();
    let result = table
        .upsert([batch(vec![("a", 2), ("a", 3), ("b", 4), ("b", 5)])])
        .await
        .unwrap();
    assert_eq!(result.num_updates, 1);
    assert_eq!(result.num_inserts, 1);
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("a".to_string(), 3), ("b".to_string(), 5)]
    );

    let before = timelines_and_markers(dir.path());
    let result = table
        .delete_keys([HoodieKey {
            record_key: "missing".to_string(),
            partition_path: String::new(),
        }])
        .await
        .unwrap();
    assert_eq!(result.num_deletes, 0);
    assert!(result.requested_time.is_none());
    assert_eq!(timelines_and_markers(dir.path()), before);
}

#[tokio::test]
async fn test_append_multiple_commits_then_upsert() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();

    table.append([batch(vec![("a", 1)])]).await.unwrap();
    table.append([batch(vec![("b", 2)])]).await.unwrap();
    let result = table
        .upsert([batch(vec![("b", 20), ("c", 3)])])
        .await
        .unwrap();
    assert_eq!(result.num_updates, 1);
    assert_eq!(result.num_inserts, 1);
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![
            ("a".to_string(), 1),
            ("b".to_string(), 20),
            ("c".to_string(), 3),
        ]
    );
}

#[tokio::test]
async fn test_create_requires_table_name_and_upsert_requires_record_key() {
    let dir = tempdir().unwrap();
    let error = Table::create(dir.path().to_str().unwrap())
        .create()
        .await
        .unwrap_err();
    assert!(matches!(error, CoreError::Write(_)));
    assert!(error.to_string().contains("Table name is required"));

    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .create()
        .await
        .unwrap();
    let error = table.upsert([batch(vec![("a", 1)])]).await.unwrap_err();
    assert!(
        error.to_string().contains("record key")
            || error.to_string().contains("recordkey.fields")
            || error.to_string().contains("auto-generated keys"),
        "{error}"
    );
}

#[tokio::test]
async fn test_simple_index_tags_existing_and_missing_keys() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.append([batch(vec![("a", 1)])]).await.unwrap();

    let keys = vec![
        HoodieKey {
            record_key: "a".to_string(),
            partition_path: String::new(),
        },
        HoodieKey {
            record_key: "missing".to_string(),
            partition_path: String::new(),
        },
    ];
    let locations = SimpleIndex.tag_location(&table, &keys).await.unwrap();
    assert!(locations[&keys[0]].is_some());
    assert!(locations[&keys[1]].is_none());
}

/// Without the metadata table the simple index tags keys; on a table with no
/// commits every key is an insert and no table schema is needed.
#[tokio::test]
async fn test_simple_index_first_upsert_inserts_every_key() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap();

        let first = table
            .upsert([batch(vec![("a", 1), ("b", 2)])])
            .await
            .unwrap();
        assert_eq!(
            (first.num_inserts, first.num_updates),
            (2, 0),
            "{table_type:?}"
        );
        let second = table.upsert([batch(vec![("a", 10)])]).await.unwrap();
        assert_eq!(
            (second.num_inserts, second.num_updates),
            (0, 1),
            "{table_type:?}"
        );
        assert_eq!(
            rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
            vec![("a".to_string(), 10), ("b".to_string(), 2)],
            "{table_type:?}"
        );
    }
}

/// Arrow types that the Avro commit schema stores as one type, each with a
/// null value, and the type the table reads them back as.
fn aliased_batch(id: &str) -> RecordBatch {
    use arrow::array::{
        Decimal256Array, Int8Array, Int16Array, LargeBinaryArray, LargeStringArray,
        TimestampMicrosecondArray,
    };
    use arrow::datatypes::{TimeUnit, i256};
    let columns: Vec<(Field, arrow::array::ArrayRef)> = vec![
        (
            Field::new("id", DataType::Utf8, false),
            Arc::new(StringArray::from(vec![id])),
        ),
        (
            Field::new("i8", DataType::Int8, true),
            Arc::new(Int8Array::from(vec![Some(-7)])),
        ),
        (
            Field::new("i16", DataType::Int16, true),
            Arc::new(Int16Array::from(vec![None::<i16>])),
        ),
        (
            Field::new("s", DataType::LargeUtf8, true),
            Arc::new(LargeStringArray::from(vec![Some("text")])),
        ),
        (
            Field::new("b", DataType::LargeBinary, true),
            Arc::new(LargeBinaryArray::from(vec![Some(&b"\x00\x01"[..])])),
        ),
        (
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+05:00".into())),
                true,
            ),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(1_000_000)]).with_timezone("+05:00"),
            ),
        ),
        (
            Field::new(
                "l",
                DataType::LargeList(Arc::new(Field::new("item", DataType::Int16, true))),
                true,
            ),
            Arc::new(arrow::array::LargeListArray::new(
                Arc::new(Field::new("item", DataType::Int16, true)),
                arrow::buffer::OffsetBuffer::from_lengths([2]),
                Arc::new(Int16Array::from(vec![Some(1), None])),
                None,
            )),
        ),
        (
            Field::new("d", DataType::Decimal256(10, 2), true),
            Arc::new(
                Decimal256Array::from(vec![Some(i256::from_i128(12345))])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
        ),
    ];
    let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

#[tokio::test]
async fn test_aliased_arrow_types_support_repeated_writes() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut table = Table::create(path)
            .with_table_name("types")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.append([aliased_batch("a")]).await.unwrap();
        table.append([aliased_batch("b")]).await.unwrap();
        table.upsert([aliased_batch("a")]).await.unwrap();
        table.overwrite([aliased_batch("c")]).await.unwrap();
        table
            .update("id = 'c'", aliased_batch("c").project(&[1]).unwrap())
            .await
            .unwrap();

        let table = Table::new(path).await.unwrap();
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        let rows = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(rows.num_rows(), 1, "{table_type:?}");
        let rendered: Vec<String> = ["i8", "i16", "s", "b", "ts", "l", "d"]
            .iter()
            .map(|name| {
                let column = rows.column_by_name(name).unwrap();
                let value = match column.data_type() {
                    DataType::Timestamp(..) => {
                        arrow::compute::cast(column, &DataType::Int64).unwrap()
                    }
                    _ => column.clone(),
                };
                format!(
                    "{:?}={}",
                    column.data_type(),
                    arrow::util::display::array_value_to_string(&value, 0).unwrap()
                )
            })
            .collect();
        assert_eq!(
            rendered,
            vec![
                "Int32=-7",
                "Int32=",
                "Utf8=text",
                "Binary=0001",
                "Timestamp(Microsecond, Some(\"UTC\"))=1000000",
                "List(Field { name: \"element\", data_type: Int32, nullable: true })=[1, ]",
                "Decimal128(10, 2)=123.45",
            ],
            "{table_type:?}"
        );
    }
}

#[tokio::test]
async fn test_decimal_beyond_avro_precision_rejected_before_commit() {
    use arrow::array::Decimal256Array;
    use arrow::datatypes::i256;
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("types")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("d", DataType::Decimal256(40, 0), false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["a"])),
            Arc::new(
                Decimal256Array::from(vec![i256::from_i128(1)])
                    .with_precision_and_scale(40, 0)
                    .unwrap(),
            ),
        ],
    )
    .unwrap();
    let error = table.append([batch]).await.unwrap_err();
    assert!(error.to_string().contains("precision 40"), "{error}");
    assert_no_instant(dir.path());
}

/// Like a non-prepped Java write, caller-supplied meta columns are dropped,
/// so stale values cannot hide a write or change a row's key.
#[tokio::test]
async fn test_input_meta_columns_are_replaced() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.append([batch(vec![("a", 1)])]).await.unwrap();

        let read_back = table.read(&ReadOptions::new()).await.unwrap();
        let result = table.upsert(read_back).await.unwrap();
        let rows = table.read(&ReadOptions::new()).await.unwrap();
        let commit_times = rows[0]
            .column_by_name("_hoodie_commit_time")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            Some(commit_times.value(0)),
            result.requested_time.as_deref(),
            "{table_type:?}"
        );

        let mut fields = vec![Field::new("_hoodie_record_key", DataType::Utf8, true)];
        fields.extend(
            batch(vec![])
                .schema()
                .fields()
                .iter()
                .map(|f| f.as_ref().clone()),
        );
        let mut columns: Vec<arrow::array::ArrayRef> =
            vec![Arc::new(StringArray::from(vec!["stale"]))];
        columns.extend(batch(vec![("b", 2)]).columns().iter().cloned());
        let stale_key = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        table.append([stale_key]).await.unwrap();
        table
            .delete_keys([HoodieKey {
                record_key: "b".to_string(),
                partition_path: String::new(),
            }])
            .await
            .unwrap();
        assert_eq!(
            rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
            vec![("a".to_string(), 1)],
            "{table_type:?}"
        );
    }
}

/// An upsert whose input carries `_hoodie_record_key` and repeats a key keeps
/// the last occurrence, and the keys derived for the rows it keeps locate them
/// on the next upsert.
#[tokio::test]
async fn test_upsert_dedupes_input_that_carries_record_keys() {
    let keyed = |rows: Vec<(&str, i64)>| {
        let mut fields = vec![Field::new("_hoodie_record_key", DataType::Utf8, false)];
        fields.extend(
            batch(vec![])
                .schema()
                .fields()
                .iter()
                .map(|f| f.as_ref().clone()),
        );
        let mut columns: Vec<arrow::array::ArrayRef> = vec![Arc::new(StringArray::from(
            rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        ))];
        columns.extend(batch(rows).columns().iter().cloned());
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    };
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_record_index_enabled(true)
            .create()
            .await
            .unwrap();
        table
            .append([batch(vec![("a", 1), ("b", 2)])])
            .await
            .unwrap();

        table
            .upsert([keyed(vec![("a", 10), ("c", 3), ("a", 11)])])
            .await
            .unwrap();
        let expected = |a| {
            vec![
                ("a".to_string(), a),
                ("b".to_string(), 2),
                ("c".to_string(), 3),
            ]
        };
        assert_eq!(
            rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
            expected(11),
            "{table_type:?}"
        );

        table.upsert([batch(vec![("a", 12)])]).await.unwrap();
        assert_eq!(
            rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
            expected(12),
            "{table_type:?}"
        );
    }
}

/// A merge-on-read upsert checks the partition value of only the rows its
/// deduplication keeps: a Boolean value, which the key generator refuses, on
/// a row a later duplicate replaces does not fail the write, and the winner's
/// null value puts it in the default partition.
#[tokio::test]
async fn test_mor_upsert_ignores_the_partition_value_of_a_replaced_duplicate() {
    let flagged = |rows: Vec<(&str, Option<bool>, i64)>| {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("flag", DataType::Boolean, true),
                Field::new("value", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(BooleanArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap()
    };
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["flag"])
        .create()
        .await
        .unwrap();
    table.append([flagged(vec![("a", None, 1)])]).await.unwrap();

    table
        .upsert([flagged(vec![("b", Some(true), 2), ("b", None, 3)])])
        .await
        .unwrap();
    let read = table.read(&ReadOptions::new()).await.unwrap();
    assert_eq!(
        rows_by_id(&read),
        vec![("a".to_string(), 1), ("b".to_string(), 3)]
    );
    let default_partition = |id: &str| {
        (
            id.to_string(),
            "flag=__HIVE_DEFAULT_PARTITION__".to_string(),
        )
    };
    assert_eq!(
        meta_keys(&read),
        vec![default_partition("a"), default_partition("b")]
    );
}

/// A record index lookup concurrency of 0 is refused when the write checks
/// its configs, before it requests an instant, on both table types.
#[tokio::test]
async fn test_upsert_rejects_zero_lookup_concurrency_before_requesting_an_instant() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_record_index_enabled(true)
            .create()
            .await
            .unwrap();
        table
            .append([batch(vec![("a", 1), ("b", 2)])])
            .await
            .unwrap();
        let before = timelines_and_markers(dir.path());

        let mut table = Table::new_with_options(
            dir.path().to_str().unwrap(),
            [(HudiReadConfig::FileSliceReadConcurrency.as_ref(), "0")],
        )
        .await
        .unwrap();
        let err = table
            .upsert([batch(vec![("a", 10)])])
            .await
            .expect_err("a lookup concurrency of 0 must be refused");
        assert!(
            matches!(&err, CoreError::Config(_))
                && err
                    .to_string()
                    .contains(HudiReadConfig::FileSliceReadConcurrency.as_ref()),
            "{table_type:?}: {err}"
        );
        assert_eq!(timelines_and_markers(dir.path()), before, "{table_type:?}");
    }
}

/// Batches are concatenated by position, so a later batch whose columns are
/// renamed or reordered must be rejected rather than merged.
#[tokio::test]
async fn test_upsert_rejects_batches_with_differing_schemas() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        let first = ordered_batch(vec![("a", 1, 10)]);
        let schema = first.schema();
        let reordered = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                schema.field(0).clone(),
                schema.field(2).clone(),
                schema.field(1).clone(),
            ])),
            {
                let other = ordered_batch(vec![("b", 2, 20)]);
                vec![
                    other.column(0).clone(),
                    other.column(2).clone(),
                    other.column(1).clone(),
                ]
            },
        )
        .unwrap();
        let error = table
            .upsert([first, reordered])
            .await
            .err()
            .unwrap_or_else(|| panic!("{table_type:?} accepted the batches"));
        assert!(
            matches!(error, CoreError::Schema(_)),
            "{table_type:?}: {error}"
        );
        assert_no_instant(dir.path());
    }
}

/// Rows written into a merge-on-read log file carry the file group id in
/// `_hoodie_file_name`, as Java's append handle writes them; Spark SQL derives
/// the record location from it.
#[tokio::test]
async fn test_mor_log_rows_name_their_file_group() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.append([batch(vec![("a", 1)])]).await.unwrap();
    table
        .upsert([batch(vec![("a", 2), ("b", 3)])])
        .await
        .unwrap();

    let file_groups: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .filter(|name| name.ends_with(".parquet"))
        .map(|name| name.split('_').next().unwrap().to_string())
        .collect();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    for batch in &batches {
        let names = batch
            .column_by_name("_hoodie_file_name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for name in names.iter().flatten() {
            let file_id = name.split('_').next().unwrap();
            assert!(file_groups.iter().any(|id| id == file_id), "{name}");
        }
    }
}

/// Copy-on-write write stats count each file's own updates, inserts and
/// deletes, as Java's handles do, not the commit totals.
#[tokio::test]
async fn test_cow_write_stats_count_per_file() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut table = Table::create(path)
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();
    table
        .append([city_batch(vec![("a", "sf", 1), ("b", "nyc", 2)])])
        .await
        .unwrap();
    table
        .upsert([city_batch(vec![("a", "sf", 10), ("c", "la", 3)])])
        .await
        .unwrap();
    let counts = |table: &Table| {
        let table = table.clone();
        async move {
            let instant = table.timeline.completed_commits.last().unwrap().clone();
            let json = table
                .timeline
                .get_instant_metadata_in_json(&instant)
                .await
                .unwrap();
            let json: serde_json::Value = serde_json::from_str(&json).unwrap();
            let mut counts: Vec<(String, i64, i64, i64)> = json["partitionToWriteStats"]
                .as_object()
                .unwrap()
                .iter()
                .flat_map(|(partition, stats)| {
                    stats.as_array().unwrap().iter().map(move |stat| {
                        let n = |k: &str| stat[k].as_i64().unwrap_or(0);
                        (
                            partition.clone(),
                            n("numUpdateWrites"),
                            n("numInserts"),
                            n("numDeletes"),
                        )
                    })
                })
                .collect();
            counts.sort();
            counts
        }
    };
    let table = Table::new(path).await.unwrap();
    assert_eq!(
        counts(&table).await,
        vec![
            ("city=la".to_string(), 0, 1, 0),
            ("city=sf".to_string(), 1, 0, 0)
        ]
    );
}

/// Prepare two valid COW file groups with the same file id in different
/// partitions. The writer generates unique UUIDs, so adjust one base file
/// and its commit metadata to represent a table produced by another writer.
async fn cow_table_with_shared_file_id(dir: &std::path::Path) -> (Table, String) {
    use hudi_core::metadata::commit::HoodieCommitMetadata;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let path = dir.to_str().unwrap();
    let mut table = Table::create(path)
        .with_table_name("trips")
        .with_table_version(8)
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["value"])
        .with_metadata_table_enabled(false)
        .create()
        .await
        .unwrap();
    let commit = table
        .append([city_batch(vec![("a", "sf", 1), ("b", "nyc", 2)])])
        .await
        .unwrap();
    let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
    assert_eq!(slices.len(), 2);
    let sf = slices
        .iter()
        .find(|s| s.partition_path == "city=sf")
        .unwrap();
    let nyc = slices
        .iter()
        .find(|s| s.partition_path == "city=nyc")
        .unwrap();
    let shared_id = sf.file_id().to_string();
    assert_ne!(nyc.file_id(), shared_id);
    let old_path = nyc.base_file_relative_path().unwrap().unwrap();
    let new_path = old_path.replacen(nyc.file_id(), &shared_id, 1);
    let new_name = std::path::Path::new(&new_path)
        .file_name()
        .unwrap()
        .to_str()
        .unwrap();
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(dir.join(&old_path)).unwrap())
            .unwrap();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(dir.join(&new_path)).unwrap(),
        reader.schema().clone(),
        None,
    )
    .unwrap();
    for batch in reader.build().unwrap() {
        let batch = batch.unwrap();
        let schema = batch.schema();
        let (index, _) = schema.column_with_name("_hoodie_file_name").unwrap();
        let mut columns = batch.columns().to_vec();
        columns[index] = Arc::new(StringArray::from(vec![new_name; batch.num_rows()]));
        writer
            .write(&RecordBatch::try_new(schema, columns).unwrap())
            .unwrap();
    }
    writer.close().unwrap();
    std::fs::remove_file(dir.join(&old_path)).unwrap();

    let commit_path = dir.join(".hoodie/timeline").join(format!(
        "{}_{}.commit",
        commit.requested_time.unwrap(),
        commit.completion_time.unwrap(),
    ));
    let mut metadata =
        HoodieCommitMetadata::from_avro_bytes(&std::fs::read(&commit_path).unwrap()).unwrap();
    let stats = metadata
        .partition_to_write_stats
        .as_mut()
        .unwrap()
        .get_mut("city=nyc")
        .unwrap();
    assert_eq!(stats.len(), 1);
    let stat = &mut stats[0];
    assert_eq!(stat.file_id.as_deref(), Some(nyc.file_id()));
    assert_eq!(stat.path.as_deref(), Some(old_path.as_str()));
    stat.file_id = Some(shared_id.clone());
    stat.path = Some(new_path.clone());
    if let Some(base_file) = &mut stat.base_file {
        *base_file = base_file.replacen(nyc.file_id(), &shared_id, 1);
    }
    let bytes = std::fs::metadata(dir.join(&new_path)).unwrap().len() as i64;
    stat.file_size_in_bytes = Some(bytes);
    stat.total_write_bytes = Some(bytes);
    std::fs::write(commit_path, metadata.to_avro_bytes().unwrap()).unwrap();

    let table = Table::new(path).await.unwrap();
    let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
    assert_eq!(slices.len(), 2);
    assert!(slices.iter().all(|slice| slice.file_id() == shared_id));
    (table, shared_id)
}

/// A pending clustering plan protects only its partition's copy of a file id.
#[tokio::test]
async fn test_cow_shared_file_id_pending_clustering_is_partition_scoped() {
    use hudi_core::metadata::replace_commit::HoodieRequestedReplaceMetadata;
    use hudi_core::schema::avsc::encode_with_schema;

    let dir = tempdir().unwrap();
    let (table, shared_id) = cow_table_with_shared_file_id(dir.path()).await;
    let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
    let planned = slices
        .iter()
        .find(|s| s.partition_path == "city=sf")
        .unwrap();

    // Reuse the Java writer schema from the real Spark clustering fixture.
    let fixture = hudi_test::pending_clustering_table_fresh(false);
    let plan_path = std::fs::read_dir(fixture.join(".hoodie/timeline"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.to_string_lossy().ends_with(".clustering.requested"))
        .unwrap();
    let bytes = std::fs::read(plan_path).unwrap();
    let reader = apache_avro::Reader::new(bytes.as_slice()).unwrap();
    let mut metadata = HoodieRequestedReplaceMetadata::from_avro_bytes(&bytes).unwrap();
    let plan = metadata.clustering_plan.as_mut().unwrap();
    let slice = &mut plan["inputGroups"][0]["slices"][0];
    slice["fileId"] = serde_json::json!(shared_id);
    slice["partitionPath"] = serde_json::json!(planned.partition_path);
    slice["dataFilePath"] = serde_json::json!(
        dir.path()
            .join(planned.base_file_relative_path().unwrap().unwrap())
    );
    assert_eq!(
        metadata.clustering_file_groups().unwrap(),
        vec![("city=sf".to_string(), shared_id.clone())]
    );
    let latest = table.timeline.get_latest_completion_time().unwrap();
    let instant = (chrono::NaiveDateTime::parse_from_str(&latest, "%Y%m%d%H%M%S%3f").unwrap()
        + chrono::Duration::milliseconds(1))
    .format("%Y%m%d%H%M%S%3f")
    .to_string();
    std::fs::write(
        dir.path()
            .join(format!(".hoodie/timeline/{instant}.clustering.requested")),
        encode_with_schema(&metadata, reader.writer_schema()).unwrap(),
    )
    .unwrap();

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let timeline_before = files_under(dir.path(), ".hoodie/timeline");
    let planned_before = files_under(dir.path(), "city=sf");
    let error = table
        .upsert([city_batch(vec![("a", "sf", 10)])])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(&shared_id) && error.contains("partition 'city=sf'"),
        "{error}"
    );
    assert!(
        error.contains(&format!("pending clustering {instant}")),
        "{error}"
    );
    assert_eq!(files_under(dir.path(), ".hoodie/timeline"), timeline_before);
    assert_eq!(files_under(dir.path(), "city=sf"), planned_before);

    // Same id, different partition: the other group is writable.
    let result = table
        .upsert([city_batch(vec![("b", "nyc", 20)])])
        .await
        .unwrap();
    assert_eq!(result.num_updates, 1);
    assert_eq!(files_under(dir.path(), "city=sf"), planned_before);
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("a".to_string(), 1), ("b".to_string(), 20)]
    );
}

#[tokio::test]
async fn test_cow_upsert_routes_shared_file_ids_by_partition() {
    async fn city_rows(table: &Table, city: &str) -> Vec<(String, i64)> {
        rows_by_id(
            &table
                .read(
                    &ReadOptions::new()
                        .with_filters([("city", "=", city)])
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
    }

    let dir = tempdir().unwrap();
    let (mut table, shared_id) = cow_table_with_shared_file_id(dir.path()).await;
    let result = table
        .upsert([city_batch(vec![
            ("a", "sf", 10),
            ("b", "nyc", 20),
            ("c", "sf", 30),
            ("d", "nyc", 40),
        ])])
        .await
        .unwrap();
    assert_eq!((result.num_updates, result.num_inserts), (2, 2));
    assert_eq!(
        city_rows(&table, "sf").await,
        vec![("a".to_string(), 10), ("c".to_string(), 30)]
    );
    assert_eq!(
        city_rows(&table, "nyc").await,
        vec![("b".to_string(), 20), ("d".to_string(), 40)]
    );
    let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
    assert_eq!(
        slices.len(),
        2,
        "inserts must pack into their own small files"
    );
    assert!(slices.iter().all(|slice| slice.file_id() == shared_id));

    // Stale cross-partition updates must compare against their own old slice.
    table
        .upsert([city_batch(vec![("a", "nyc", 9), ("b", "sf", 19)])])
        .await
        .unwrap();
    assert_eq!(
        city_rows(&table, "sf").await,
        vec![("a".to_string(), 10), ("c".to_string(), 30)]
    );
    assert_eq!(
        city_rows(&table, "nyc").await,
        vec![("b".to_string(), 20), ("d".to_string(), 40)]
    );

    // A partial update resolves against the stored row of the correct group:
    // the unselected partition column stays at its old value.
    table
        .upsert_with(
            [city_batch(vec![("a", "nyc", 11), ("b", "sf", 21)])],
            UpsertOptions {
                update_columns: Some(vec!["value".to_string()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        city_rows(&table, "sf").await,
        vec![("a".to_string(), 11), ("c".to_string(), 30)]
    );
    assert_eq!(
        city_rows(&table, "nyc").await,
        vec![("b".to_string(), 21), ("d".to_string(), 40)]
    );

    // Winning moves evict the old rows from both groups, even though their
    // file ids match, and preserve the other records in each partition.
    table
        .upsert([city_batch(vec![("a", "nyc", 50), ("b", "sf", 60)])])
        .await
        .unwrap();
    assert_eq!(
        city_rows(&table, "sf").await,
        vec![("b".to_string(), 60), ("c".to_string(), 30)]
    );
    assert_eq!(
        city_rows(&table, "nyc").await,
        vec![("a".to_string(), 50), ("d".to_string(), 40)]
    );
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![
            ("a".to_string(), 50),
            ("b".to_string(), 60),
            ("c".to_string(), 30),
            ("d".to_string(), 40),
        ]
    );
}

/// A key stored in several partitions (as a non-global Java index allows)
/// resolves to the copy in the incoming record's partition.
#[tokio::test]
async fn test_simple_index_prefers_the_incoming_partition() {
    for (stored, incoming, resolved) in [
        (["sf", "nyc"], "sf", "sf"),
        (["sf", "nyc"], "nyc", "nyc"),
        (["sf", "nyc"], "la", "sf"),
        (["nyc", "sf"], "la", "sf"),
    ] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap();
        for city in stored {
            table
                .append([city_batch(vec![("a", city, 1)])])
                .await
                .unwrap();
        }
        let key = HoodieKey {
            record_key: "a".to_string(),
            partition_path: format!("city={incoming}"),
        };
        let locations = SimpleIndex
            .tag_location(&table, std::slice::from_ref(&key))
            .await
            .unwrap();
        assert_eq!(
            locations[&key].as_ref().unwrap().partition_path,
            format!("city={resolved}")
        );
    }
    // Two copies in one partition resolve to the greater file id, whatever
    // order the slices list in.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_metadata_table_enabled(false)
        .create()
        .await
        .unwrap();
    for _ in 0..2 {
        table
            .append([city_batch(vec![("a", "sf", 1)])])
            .await
            .unwrap();
    }
    let file_ids: std::collections::BTreeSet<String> = table
        .get_file_slices(&ReadOptions::new())
        .await
        .unwrap()
        .iter()
        .map(|slice| slice.file_id().to_string())
        .collect();
    assert_eq!(file_ids.len(), 2);
    for partition in ["sf", "la"] {
        let key = HoodieKey {
            record_key: "a".to_string(),
            partition_path: format!("city={partition}"),
        };
        let locations = SimpleIndex
            .tag_location(&table, std::slice::from_ref(&key))
            .await
            .unwrap();
        assert_eq!(
            Some(&locations[&key].as_ref().unwrap().file_id),
            file_ids.last()
        );
    }
}

#[tokio::test]
async fn test_upsert_rejects_schema_mismatch() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.upsert([batch(vec![("a", 1)])]).await.unwrap();

    let mismatched = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)])),
        vec![Arc::new(StringArray::from(vec!["a"]))],
    )
    .unwrap();
    let error = table.upsert([mismatched]).await.unwrap_err();
    assert!(matches!(error, CoreError::Schema(_)));
}

fn set_value(value: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![value]))]).unwrap()
}

fn city_batch(rows: Vec<(&str, &str, i64)>) -> RecordBatch {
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

fn set_fare(value: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![value]))]).unwrap()
}

#[tokio::test]
async fn test_delete_by_non_key_column_scan() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table
        .append([batch(vec![("a", 1), ("b", 2), ("c", 2)])])
        .await
        .unwrap();

    let deleted = table.delete("value = 2").await.unwrap();
    assert_eq!(deleted.num_deletes, 2);
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("a".to_string(), 1)]
    );
}

/// A row whose filter column is null does not match the filter.
#[tokio::test]
async fn test_delete_by_filter_keeps_rows_with_null_filter_column() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, true),
        ]));
        let rows = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(Int64Array::from(vec![Some(10), None, Some(20)])),
            ],
        )
        .unwrap();
        table.append([rows]).await.unwrap();

        let deleted = table.delete("value = 20").await.unwrap();
        assert_eq!(deleted.num_deletes, 1, "{table_type:?}");
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        let mut ids: Vec<String> = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                ids.iter().flatten().map(str::to_string).collect::<Vec<_>>()
            })
            .collect();
        ids.sort();
        assert_eq!(ids, vec!["a", "b"], "{table_type:?}");
    }
}

/// An update by filter that deletes rows carrying a delete marker leaves a
/// marked row whose filter column is null.
#[tokio::test]
async fn test_update_by_filter_keeps_marked_rows_with_null_filter_column() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, true),
        Field::new("_hoodie_is_deleted", DataType::Boolean, true),
    ]));
    let rows = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["a", "b"])),
            Arc::new(Int64Array::from(vec![None, Some(20)])),
            Arc::new(BooleanArray::from(vec![true, false])),
        ],
    )
    .unwrap();
    table.append([rows]).await.unwrap();

    table.update("value = 20", set_value(30)).await.unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let mut rows: Vec<(String, Option<i64>)> = batches
        .iter()
        .flat_map(|batch| {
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
            (0..batch.num_rows())
                .map(|row| {
                    let value = values.is_valid(row).then(|| values.value(row));
                    (ids.value(row).to_string(), value)
                })
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort();
    assert_eq!(
        rows,
        vec![("a".to_string(), None), ("b".to_string(), Some(30))]
    );
}

#[tokio::test]
async fn test_delete_by_record_key_equality_routes_keyed_path() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table
        .append([batch(vec![("a", 1), ("b", 2)])])
        .await
        .unwrap();

    let deleted = table.delete("id = 'b'").await.unwrap();
    assert_eq!(deleted.num_deletes, 1);
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("a".to_string(), 1)]
    );

    // Meta record-key predicate also routes through keyed delete.
    let deleted = table.delete("_hoodie_record_key = 'a'").await.unwrap();
    assert_eq!(deleted.num_deletes, 1);
    // Delete-all keeps an empty base slice under the same file group (commit, not
    // replacecommit), so read may return empty batches — assert on row content.
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        Vec::<(String, i64)>::new()
    );
}

#[tokio::test]
async fn test_update_by_non_key_filter() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();
    table
        .append([city_batch(vec![
            ("a", "sf", 1),
            ("b", "nyc", 2),
            ("c", "sf", 3),
        ])])
        .await
        .unwrap();

    let result = table.update("city = 'sf'", set_fare(99)).await.unwrap();
    assert_eq!(result.num_updates, 2);
    let rows = rows_by_id(&table.read(&ReadOptions::new()).await.unwrap());
    assert_eq!(
        rows,
        vec![
            ("a".to_string(), 99),
            ("b".to_string(), 2),
            ("c".to_string(), 99),
        ]
    );
}

#[tokio::test]
async fn test_update_zero_matches_is_noop() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.append([batch(vec![("a", 1)])]).await.unwrap();

    let result = table.update("value = 999", set_value(0)).await.unwrap();
    assert_eq!(result, hudi_core::WriteResult::default());
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("a".to_string(), 1)]
    );
}

#[tokio::test]
async fn test_update_rejects_multi_row_set_batch() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.append([batch(vec![("a", 1)])]).await.unwrap();

    let multi = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )
    .unwrap();
    let error = table.update("id = 'a'", multi).await.unwrap_err();
    assert!(error.to_string().contains("single-row"), "{error}");
}

#[tokio::test]
async fn test_mor_delete_by_non_key_column() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();
    table
        .append([ordered_batch(vec![("a", 1, 1), ("b", 2, 1), ("c", 3, 1)])])
        .await
        .unwrap();

    let deleted = table.delete("value = 2").await.unwrap();
    assert_eq!(deleted.num_deletes, 1);
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("a".to_string(), 1), ("c".to_string(), 3)]
    );
}

#[tokio::test]
async fn test_mor_update_by_filter() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();
    table
        .append([ordered_batch(vec![("a", 1, 1), ("b", 2, 1)])])
        .await
        .unwrap();

    let result = table.update("id = 'a'", set_value(10)).await.unwrap();
    assert!(result.num_updates >= 1);
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("a".to_string(), 10), ("b".to_string(), 2)]
    );
}

#[tokio::test]
async fn test_partitioned_cow_filter_delete_by_record_key() {
    // P0-5: empty partition_path from filter must still delete via key-only match.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();
    table
        .append([city_batch(vec![("a", "sf", 1), ("b", "nyc", 2)])])
        .await
        .unwrap();

    let deleted = table.delete("id = 'b'").await.unwrap();
    assert_eq!(deleted.num_deletes, 1);
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("a".to_string(), 1)]
    );
}

#[tokio::test]
async fn test_append_rejects_schema_mismatch() {
    // P0-8: divergent append schema must error, not silently rewrite commit schema.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.append([batch(vec![("a", 1)])]).await.unwrap();

    let bad_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("other", DataType::Int64, false),
    ]));
    let bad = RecordBatch::try_new(
        bad_schema,
        vec![
            Arc::new(StringArray::from(vec!["b"])),
            Arc::new(Int64Array::from(vec![2])),
        ],
    )
    .unwrap();
    let err = table.append([bad]).await.unwrap_err();
    assert!(
        err.to_string().contains("does not match table schema"),
        "{err}"
    );
}

#[tokio::test]
async fn test_default_create_uses_commit_time_merge_mode() {
    // Payload classes are deprecated; merge mode is the source of truth.
    let dir = tempdir().unwrap();
    let _table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let props = std::fs::read_to_string(dir.path().join(".hoodie/hoodie.properties")).unwrap();
    assert!(props.contains("hoodie.record.merge.mode=COMMIT_TIME_ORDERING"));
    assert!(!props.contains("hoodie.compaction.payload.class="));
    assert!(props.contains("hoodie.table.timeline.timezone=LOCAL"));
}

#[tokio::test]
async fn test_auto_keys_unique_across_size_split_chunks() {
    // P0-4: auto keys must not restart per size-split chunk within a commit.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_option("hoodie.parquet.max.file.size", "1")
        .create()
        .await
        .unwrap();
    // No record key fields → auto keys. Force tiny files so one append splits.
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]));
    let data =
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))]).unwrap();
    table.append([data]).await.unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let mut seen = std::collections::HashSet::new();
    for rows in &batches {
        let key_col = rows.column_by_name("_hoodie_record_key").expect("meta key");
        let keys = key_col.as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..rows.num_rows() {
            assert!(
                seen.insert(keys.value(i).to_string()),
                "duplicate auto key {}",
                keys.value(i)
            );
        }
    }
    assert_eq!(seen.len(), 4);
}

/// An append of several batches whose rows interleave partitions, split into
/// files that straddle batch boundaries, stamps each row with its own key,
/// partition, file and a sequence number unique in the commit, and the record
/// index locates every key in the file group holding it. With auto keys, each
/// row's key is its sequence number, as in Java.
#[tokio::test]
async fn test_append_of_interleaved_batches_stamps_each_row_with_its_own_keys() {
    for auto_keys in [false, true] {
        let dir = tempdir().unwrap();
        // Three rows per file at the default 1024-byte record size estimate.
        let mut builder = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_partition_fields(["city"])
            .with_option("hoodie.parquet.max.file.size", "3072");
        if !auto_keys {
            builder = builder.with_record_key_fields(["id"]);
        }
        let mut table = builder.create().await.unwrap();
        let cities = ["sf", "la", "ny"];
        let batches: Vec<RecordBatch> = (0..4)
            .map(|b| {
                let rows: Vec<(String, &str, i64)> = (0..5)
                    .map(|r| (format!("k{b}{r}"), cities[(b + r) % 3], (b * 10 + r) as i64))
                    .collect();
                partitioned_batch(
                    rows.iter()
                        .map(|(id, c, v)| (id.as_str(), *c, *v))
                        .collect(),
                )
            })
            .collect();
        table.append(batches).await.unwrap();

        let column = |batch: &RecordBatch, name: &str| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone()
        };
        let mut rows = Vec::new();
        for batch in table.read(&ReadOptions::new()).await.unwrap() {
            let (time, seqno, key, partition, file, id, city) = (
                column(&batch, "_hoodie_commit_time"),
                column(&batch, "_hoodie_commit_seqno"),
                column(&batch, "_hoodie_record_key"),
                column(&batch, "_hoodie_partition_path"),
                column(&batch, "_hoodie_file_name"),
                column(&batch, "id"),
                column(&batch, "city"),
            );
            for row in 0..batch.num_rows() {
                assert_eq!(partition.value(row), format!("city={}", city.value(row)));
                if auto_keys {
                    assert_eq!(key.value(row), seqno.value(row));
                } else {
                    assert_eq!(key.value(row), id.value(row));
                }
                let suffix = seqno.value(row).strip_prefix(time.value(row)).unwrap();
                rows.push((
                    key.value(row).to_string(),
                    partition.value(row).to_string(),
                    file.value(row).to_string(),
                    suffix.to_string(),
                ));
            }
        }
        assert_eq!(rows.len(), 20, "auto_keys={auto_keys}");
        // sf and la hold 7 rows each, ny 6.
        let files: std::collections::HashSet<&str> = rows.iter().map(|r| r.2.as_str()).collect();
        assert_eq!(files.len(), 8, "auto_keys={auto_keys}: {files:?}");
        let seqnos: std::collections::HashSet<&str> = rows.iter().map(|r| r.3.as_str()).collect();
        assert_eq!(seqnos.len(), 20, "auto_keys={auto_keys}");

        let keys: Vec<HoodieKey> = rows
            .iter()
            .map(|(key, partition, _, _)| HoodieKey {
                record_key: key.clone(),
                partition_path: partition.clone(),
            })
            .collect();
        let located = hudi_core::index::for_table_checked(&table)
            .await
            .tag_location(&table, &keys)
            .await
            .unwrap();
        for (key, (_, partition, file, _)) in keys.iter().zip(&rows) {
            let location = located[key].as_ref().unwrap();
            assert_eq!(&location.partition_path, partition, "{key:?}");
            assert!(file.starts_with(&location.file_id), "{key:?} in {file}");
        }
    }
}

/// Auto-generated keys are unique across the batches of one overwrite, and
/// the record index holds exactly the keys stored in the files.
#[tokio::test]
async fn test_auto_keys_unique_across_overwrite_batches() {
    for (table_type, dynamic) in [
        (TableTypeValue::CopyOnWrite, false),
        (TableTypeValue::CopyOnWrite, true),
        (TableTypeValue::MergeOnRead, false),
        (TableTypeValue::MergeOnRead, true),
    ] {
        let ctx = format!("{table_type:?} dynamic={dynamic}");
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(table_type)
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table
            .append([partitioned_batch(vec![("x", "sf", 0)])])
            .await
            .unwrap();
        let batches = [
            partitioned_batch(vec![("a", "sf", 1), ("b", "sf", 2)]),
            partitioned_batch(vec![("c", "sf", 3), ("d", "sf", 4)]),
        ];
        if dynamic {
            table.dynamic_partition_overwrite(batches).await.unwrap();
        } else {
            table.overwrite(batches).await.unwrap();
        }

        let mut stored = std::collections::HashSet::new();
        let mut instant = String::new();
        for rows in table.read(&ReadOptions::new()).await.unwrap() {
            let keys = rows
                .column_by_name("_hoodie_record_key")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let commit_times = rows
                .column_by_name("_hoodie_commit_time")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for row in 0..rows.num_rows() {
                assert!(
                    stored.insert(keys.value(row).to_string()),
                    "{ctx}: duplicate auto key {}",
                    keys.value(row)
                );
                instant = commit_times.value(row).to_string();
            }
        }
        assert_eq!(stored.len(), 4, "{ctx}");

        let candidates: Vec<HoodieKey> = (0..8)
            .map(|row| HoodieKey {
                record_key: format!("{instant}_0_{row}"),
                partition_path: "city=sf".to_string(),
            })
            .collect();
        let located = hudi_core::index::for_table_checked(&table)
            .await
            .tag_location(&table, &candidates)
            .await
            .unwrap();
        let indexed: std::collections::HashSet<String> = candidates
            .iter()
            .filter(|key| located.get(*key).and_then(Option::as_ref).is_some())
            .map(|key| key.record_key.clone())
            .collect();
        assert_eq!(indexed, stored, "{ctx}");
    }
}

#[tokio::test]
async fn test_cow_delete_then_rli_lookup_misses_deleted_key() {
    // P0-1: RLI deletes must not poison subsequent index lookups.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table
        .append([batch(vec![("a", 1), ("b", 2)])])
        .await
        .unwrap();
    table
        .delete_keys([HoodieKey {
            record_key: "b".to_string(),
            partition_path: String::new(),
        }])
        .await
        .unwrap();

    let tagged = hudi_core::index::for_table_checked(&table)
        .await
        .tag_location(
            &table,
            &[
                HoodieKey {
                    record_key: "a".to_string(),
                    partition_path: String::new(),
                },
                HoodieKey {
                    record_key: "b".to_string(),
                    partition_path: String::new(),
                },
            ],
        )
        .await
        .unwrap();
    assert!(
        tagged
            .get(&HoodieKey {
                record_key: "a".to_string(),
                partition_path: String::new(),
            })
            .unwrap()
            .is_some()
    );
    assert!(
        tagged
            .get(&HoodieKey {
                record_key: "b".to_string(),
                partition_path: String::new(),
            })
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn test_mor_delete_then_upsert_same_key_visible() {
    // P0-7: delete orderingVal must not permanently shadow a later upsert.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();
    table
        .append([ordered_batch(vec![("a", 1, 10)])])
        .await
        .unwrap();
    table.delete("id = 'a'").await.unwrap();
    // The re-insert's ordering value must beat the deleted row's (20 > 10):
    // under event-time ordering a late-arriving upsert loses to the base
    // record even across a delete (the tombstone is consumed in the log
    // buffer and the base wins the final merge — Java
    // `BufferedRecordMergerFactory` semantics).
    table
        .upsert([ordered_batch(vec![("a", 2, 20)])])
        .await
        .unwrap();
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("a".to_string(), 2)]
    );
}

#[tokio::test]
async fn test_mor_overwrite_replaces_file_groups() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table
        .upsert([batch(vec![("a", 1), ("b", 2)])])
        .await
        .unwrap();
    // Log files exist for the group after an update.
    table.upsert([batch(vec![("a", 10)])]).await.unwrap();

    let result = table.overwrite([batch(vec![("z", 99)])]).await.unwrap();
    assert_eq!(result.num_writes, 1);

    // Replacecommit (not deltacommit) with the plan in requested.
    let timeline = dir.path().join(".hoodie/timeline");
    let names: Vec<String> = std::fs::read_dir(&timeline)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .collect();
    assert!(
        names
            .iter()
            .any(|n| n.ends_with(".replacecommit") && n.contains('_')),
        "MOR overwrite must complete a replacecommit: {names:?}"
    );
    assert!(
        names
            .iter()
            .any(|n| n.ends_with(".replacecommit.requested")),
        "replacecommit plan must be requested: {names:?}"
    );

    // Old file groups (base + logs) replaced: only the new row reads back.
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("z".to_string(), 99)]
    );
}

#[tokio::test]
async fn test_mor_dynamic_partition_overwrite() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let city_batch = |rows: Vec<(&str, &str, i64)>| {
        RecordBatch::try_new(
            schema.clone(),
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
    };
    table
        .upsert([city_batch(vec![("a", "sf", 1), ("c", "nyc", 7)])])
        .await
        .unwrap();
    table
        .dynamic_partition_overwrite([city_batch(vec![("d", "sf", 5)])])
        .await
        .unwrap();

    // Touched partition replaced; untouched partition intact.
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let mut ids: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let ids = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..b.num_rows())
                .map(|i| ids.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort();
    assert_eq!(ids, vec!["c".to_string(), "d".to_string()]);
}

#[tokio::test]
async fn test_cow_delete_emptying_one_group_writes_empty_base() {
    // Regression: a delete that empties one file group while another affected
    // group keeps rows must still write an empty base for the emptied group.
    // Without it the old base stays the group's latest slice and the deleted
    // row resurfaces on a fresh table open.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_partition_fields(["city"])
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    // Two file groups: sf holds only "a"; nyc holds "b1" and "b2".
    table
        .append([partitioned_batch(vec![
            ("a", "sf", 1),
            ("b1", "nyc", 2),
            ("b2", "nyc", 3),
        ])])
        .await
        .unwrap();
    // One delete touching both groups: empties sf, leaves b2 in nyc.
    let result = table.delete("id IN ('a', 'b1')").await.unwrap();
    assert_eq!(result.num_deletes, 2);

    // Fresh open (cold file-system view) must not resurrect "a".
    let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let mut ids: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..b.num_rows())
                .map(|i| col.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort();
    assert_eq!(ids, vec!["b2".to_string()]);

    // The emptied sf group must have a second (empty) base file version.
    let sf_files: Vec<String> = std::fs::read_dir(dir.path().join("city=sf"))
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.ends_with(".parquet"))
        .collect();
    assert_eq!(
        sf_files.len(),
        2,
        "sf group should have the original base plus an empty rewrite, saw {sf_files:?}"
    );
}

/// P1-2: an expression delete must rewrite ONLY the file groups holding
/// matching rows — file groups in other partitions keep their base files
/// byte-identical (no whole-table rewrite).
#[tokio::test]
async fn test_expression_delete_rewrites_only_affected_file_groups() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();
    table
        .append([partitioned_batch(vec![("a", "sf", 1), ("b", "sf", 2)])])
        .await
        .unwrap();
    table
        .append([partitioned_batch(vec![("c", "nyc", 3), ("d", "nyc", 4)])])
        .await
        .unwrap();

    let parquets = |part: &str| -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir.path().join(format!("city={part}")))
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.ends_with(".parquet"))
            .collect();
        names.sort();
        names
    };
    let nyc_before = parquets("nyc");

    // Non-key filter → scan path; matches only the sf partition's group.
    let result = table.delete("value = 2").await.unwrap();
    assert_eq!(result.num_deletes, 1);

    assert_eq!(
        parquets("nyc"),
        nyc_before,
        "file groups without matching rows must not be rewritten"
    );
    assert_eq!(
        parquets("sf").len(),
        2,
        "the affected sf group gains one rewritten base file"
    );
    let rows = table.read(&ReadOptions::new()).await.unwrap();
    let total: usize = rows.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total, 3);
}

/// Data-column filters on an MDT-stats-enabled table go through MDT
/// column_stats pruning (no parquet footer reads) and must return exactly the
/// matching rows — including from files whose ranges straddle the predicate.
#[tokio::test]
async fn test_read_filter_prunes_via_mdt_column_stats() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();
    // Disjoint value ranges per file group: sf in [1,2], nyc in [100,200].
    table
        .append([partitioned_batch(vec![("a", "sf", 1), ("b", "sf", 2)])])
        .await
        .unwrap();
    table
        .append([partitioned_batch(vec![
            ("c", "nyc", 100),
            ("d", "nyc", 200),
        ])])
        .await
        .unwrap();
    assert!(
        table
            .get_metadata_table_partitions()
            .contains(&"column_stats".to_string()),
        "column_stats must be enabled for this test to exercise MDT pruning"
    );

    // Filter matched only by the nyc group; the sf group prunes on its range.
    let options = ReadOptions::new()
        .with_filters([("value", ">", "50")])
        .unwrap();
    let rows = rows_by_id(&table.read(&options).await.unwrap());
    assert_eq!(
        rows,
        vec![("c".to_string(), 100), ("d".to_string(), 200)],
        "filtered read must return exactly the matching rows"
    );

    // A filter matching nothing anywhere prunes every group.
    let options = ReadOptions::new()
        .with_filters([("value", ">", "1000")])
        .unwrap();
    let rows = rows_by_id(&table.read(&options).await.unwrap());
    assert!(rows.is_empty());
}

/// Merged files must carry their own name in `_hoodie_file_name`, and an
/// UPDATE must re-stamp `_hoodie_commit_time` ONLY on the rows it changed —
/// untouched rows keep their original commit lineage (incremental queries
/// depend on it).
#[tokio::test]
async fn test_merge_stamps_file_name_and_only_matched_commit_times() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table
        .append([batch(vec![("a", 1), ("b", 2)])])
        .await
        .unwrap();
    let first_instant = {
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        let commit_times = batches[0]
            .column_by_name("_hoodie_commit_time")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        commit_times.value(0).to_string()
    };

    // UPDATE one row: commit time changes for it alone; file name is the new
    // file for every row of the rewritten group.
    let set = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(vec![99]))],
    )
    .unwrap();
    table.update("id = 'a'", set).await.unwrap();

    let batches = table.read(&ReadOptions::new()).await.unwrap();
    for b in &batches {
        let ids = b
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let commit_times = b
            .column_by_name("_hoodie_commit_time")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let file_names = b
            .column_by_name("_hoodie_file_name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for row in 0..b.num_rows() {
            let file_name = file_names.value(row);
            assert!(
                dir.path().join(file_name).is_file(),
                "_hoodie_file_name '{file_name}' must be a real file"
            );
            assert_ne!(file_name, "pending");
            if ids.value(row) == "a" {
                assert_ne!(
                    commit_times.value(row),
                    first_instant,
                    "updated row must carry the updating commit"
                );
            } else {
                assert_eq!(
                    commit_times.value(row),
                    first_instant,
                    "untouched row must keep its original commit time"
                );
            }
        }
    }
}

/// Create-builder validation: every unsupported combination must fail up
/// front with a clear error, before anything lands on storage.
#[tokio::test]
async fn test_create_builder_rejects_invalid_combinations() {
    // Missing table name.
    let dir = tempdir().unwrap();
    let err = Table::create(dir.path().to_str().unwrap())
        .create()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("Table name is required"));

    // RLI without MDT.
    let dir = tempdir().unwrap();
    let err = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_metadata_table_enabled(false)
        .with_record_index_enabled(true)
        .create()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("record_index requires"));

    // column_stats without MDT.
    let dir = tempdir().unwrap();
    let err = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_metadata_table_enabled(false)
        .with_record_index_enabled(false)
        .with_column_stats_enabled(true)
        .create()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("column_stats requires"));

    // partition_stats without column_stats.
    let dir = tempdir().unwrap();
    let err = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_column_stats_enabled(false)
        .with_partition_stats_enabled(true)
        .create()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("partition_stats requires"));

    // v9 with layout 1 / v6 with layout 2: both incoherent.
    let dir = tempdir().unwrap();
    let err = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_timeline_layout_version(1)
        .create()
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("requires timeline layout version 2")
    );
}

/// MOR-unsupported combinations must return clear errors.
#[tokio::test]
async fn test_mor_unsupported_verbs_error_clearly() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();
    table
        .append([ordered_batch(vec![("a", 1, 1)])])
        .await
        .unwrap();

    // Partial-column upsert is COW-only.
    let err = table
        .upsert_with(
            [ordered_batch(vec![("a", 2, 2)])],
            UpsertOptions {
                update_columns: Some(vec!["value".to_string()]),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::Unsupported(_)), "{err}");

    // Full-table overwrite works on MOR (INSERT_OVERWRITE_TABLE semantics).
    let result = table
        .overwrite([ordered_batch(vec![("z", 9, 9)])])
        .await
        .unwrap();
    assert_eq!(result.num_writes, 1);

    // Zero-match expression delete: no commit, empty result.
    let commits_before = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .count();
    let result = table.delete("value = 12345").await.unwrap();
    assert_eq!(result.num_deletes, 0);
    assert_eq!(result.requested_time, None);
    let commits_after = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .count();
    assert_eq!(commits_before, commits_after, "zero-match must not commit");

    // Dynamic partition overwrite requires a partitioned table — and the
    // error must not leave a pending instant behind.
    let err = table
        .dynamic_partition_overwrite([ordered_batch(vec![("z2", 10, 10)])])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("partitioned"), "{err}");
    let commits_final = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .count();
    assert_eq!(
        commits_after, commits_final,
        "failed validation must not fence an instant"
    );
}

/// Update-partition-path: upserting a key with a changed partition value must
/// MOVE the row — visible in the new partition, gone from the old, with
/// partition column and path in agreement. (Regression: the row used to stay
/// physically in the old partition with new-partition values, unreachable
/// from either partition filter.)
#[tokio::test]
async fn test_stale_partition_move_rejected_by_event_time() {
    // Java merges BEFORE deciding a partition move: a cross-partition update
    // with a lower ordering value loses and must not destroy the newer row
    // (HoodieIndexUtils.mergeForPartitionUpdatesAndDeletionsIfNeeded).
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["value"])
            .create()
            .await
            .unwrap();
        table
            .append([partitioned_batch(vec![("a", "sf", 5)])])
            .await
            .unwrap();
        // Stale move: ordering 3 < 5 loses; the sf row survives untouched.
        table
            .upsert([partitioned_batch(vec![("a", "nyc", 3)])])
            .await
            .unwrap();
        let rows = rows_by_id(&table.read(&ReadOptions::new()).await.unwrap());
        assert_eq!(
            rows,
            vec![("a".to_string(), 5)],
            "{table_type:?}: stale move"
        );
        let sf = rows_by_id(
            &table
                .read(
                    &ReadOptions::new()
                        .with_filters([("city", "=", "sf")])
                        .unwrap(),
                )
                .await
                .unwrap(),
        );
        assert_eq!(
            sf,
            vec![("a".to_string(), 5)],
            "{table_type:?}: stays in sf"
        );
        // Winning move: ordering 7 > 5 moves the row to la.
        table
            .upsert([partitioned_batch(vec![("a", "la", 7)])])
            .await
            .unwrap();
        let la = rows_by_id(
            &table
                .read(
                    &ReadOptions::new()
                        .with_filters([("city", "=", "la")])
                        .unwrap(),
                )
                .await
                .unwrap(),
        );
        assert_eq!(
            la,
            vec![("a".to_string(), 7)],
            "{table_type:?}: winning move"
        );
        let total = rows_by_id(&table.read(&ReadOptions::new()).await.unwrap());
        assert_eq!(
            total,
            vec![("a".to_string(), 7)],
            "{table_type:?}: one copy"
        );
    }
}

#[tokio::test]
async fn test_upsert_partition_change_moves_row() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table
            .append([partitioned_batch(vec![("a", "sf", 1), ("b", "sf", 2)])])
            .await
            .unwrap();
        let result = table
            .upsert([partitioned_batch(vec![("a", "nyc", 10)])])
            .await
            .unwrap();
        assert_eq!(result.num_updates, 1, "{table_type:?}");

        let instant = table.timeline.completed_commits.last().unwrap().clone();
        let json = table
            .timeline
            .get_instant_metadata_in_json(&instant)
            .await
            .unwrap();
        let metadata: serde_json::Value = serde_json::from_str(&json).unwrap();
        let sf_stats: Vec<_> = metadata["partitionToWriteStats"]
            .as_object()
            .unwrap()
            .values()
            .flat_map(|stats| stats.as_array().unwrap())
            .filter(|stat| stat["partitionPath"] == "city=sf")
            .collect();
        assert_eq!(sf_stats.len(), 1, "{table_type:?}");
        assert_eq!(
            sf_stats[0]["numDeletes"].as_i64(),
            Some(1),
            "{table_type:?}"
        );
        if table_type == TableTypeValue::CopyOnWrite {
            assert_eq!(
                sf_stats[0]["numUpdateWrites"].as_i64(),
                Some(0),
                "{table_type:?}"
            );
        } else {
            assert!(
                sf_stats[0]["path"]
                    .as_str()
                    .is_some_and(|path| path.contains(".log.1_")),
                "{table_type:?}: {:?}",
                sf_stats[0]
            );
        }

        // Whole-table read: exactly one copy of `a`, with the new value.
        let rows = rows_by_id(&table.read(&ReadOptions::new()).await.unwrap());
        assert_eq!(
            rows,
            vec![("a".to_string(), 10), ("b".to_string(), 2)],
            "{table_type:?}"
        );

        // Partition-filtered reads: `a` only in nyc, `b` only in sf.
        let nyc = rows_by_id(
            &table
                .read(
                    &ReadOptions::new()
                        .with_filters([("city", "=", "nyc")])
                        .unwrap(),
                )
                .await
                .unwrap(),
        );
        assert_eq!(nyc, vec![("a".to_string(), 10)], "{table_type:?}");
        let sf = rows_by_id(
            &table
                .read(
                    &ReadOptions::new()
                        .with_filters([("city", "=", "sf")])
                        .unwrap(),
                )
                .await
                .unwrap(),
        );
        assert_eq!(sf, vec![("b".to_string(), 2)], "{table_type:?}");
    }
}

fn flagged_batch(rows: Vec<(&str, &str, i64, bool)>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
        Field::new("_hoodie_is_deleted", DataType::Boolean, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
            Arc::new(BooleanArray::from(
                rows.iter().map(|row| row.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn flagged_int32_batch(rows: Vec<(&str, &str, Option<i32>, bool)>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("value", DataType::Int32, true),
        Field::new("_hoodie_is_deleted", DataType::Boolean, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
            Arc::new(BooleanArray::from(
                rows.iter().map(|row| row.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

/// A delete marker deletes the stored row even in a partial upsert that does
/// not select it, whether or not the input names the stored partition.
#[tokio::test]
async fn test_partial_upsert_honors_delete_marker() {
    for input_city in ["sf", "nyc"] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table
            .append([flagged_batch(vec![
                ("a", "sf", 1, false),
                ("b", "nyc", 2, false),
            ])])
            .await
            .unwrap();
        table
            .upsert_with(
                [flagged_batch(vec![("a", input_city, 9, true)])],
                UpsertOptions {
                    update_columns: Some(vec!["value".to_string()]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
            vec![("b".to_string(), 2)],
            "input city {input_city}"
        );
    }
}

/// `_hoodie_is_deleted` is a data column (Hudi's delete marker), not one of
/// the writer-managed meta fields: it stays in the table and commit schema.
#[tokio::test]
async fn test_hoodie_is_deleted_column_is_data_not_meta() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table
            .append([flagged_batch(vec![
                ("a", "sf", 1, false),
                ("b", "nyc", 2, false),
            ])])
            .await
            .unwrap();
        table
            .upsert([flagged_batch(vec![("a", "sf", 4, false)])])
            .await
            .unwrap();
        let commit_schema = table.timeline.get_latest_avro_schema().await.unwrap();
        assert!(
            commit_schema.contains("\"_hoodie_is_deleted\""),
            "{table_type:?}: {commit_schema}"
        );
        assert!(
            table
                .get_schema()
                .await
                .unwrap()
                .field_with_name("_hoodie_is_deleted")
                .is_ok(),
            "{table_type:?}"
        );

        table
            .append([flagged_batch(vec![("c", "sf", 3, false)])])
            .await
            .unwrap();
        assert_eq!(
            rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
            vec![
                ("a".to_string(), 4),
                ("b".to_string(), 2),
                ("c".to_string(), 3)
            ],
            "{table_type:?}"
        );
    }
}

/// An upserted row with `_hoodie_is_deleted = true` is a delete when it wins
/// the merge: the row disappears and the record index forgets the key. A
/// flagged row for a new key writes nothing, a flagged partition move only
/// deletes, and a stale flagged row loses to the stored row.
#[tokio::test]
async fn test_upsert_hoodie_is_deleted_removes_row_and_index_entry() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["value"])
            .create()
            .await
            .unwrap();
        table
            .append([flagged_batch(vec![
                ("a", "sf", 10, false),
                ("b", "sf", 10, false),
                ("c", "sf", 10, false),
            ])])
            .await
            .unwrap();
        let result = table
            .upsert([flagged_batch(vec![
                ("a", "sf", 20, true),
                ("b", "sf", 5, true),
                ("c", "nyc", 20, true),
                ("d", "sf", 20, true),
                ("e", "nyc", 20, false),
            ])])
            .await
            .unwrap();
        // `a` is deleted in place and `c` is deleted when it moves partitions.
        assert_eq!(result.num_deletes, 2, "{table_type:?}");
        assert_eq!(result.num_updates, 0, "{table_type:?}");
        if table_type == TableTypeValue::MergeOnRead {
            assert_eq!(result.num_writes, 1, "{table_type:?}");
        }
        let instant = table.timeline.completed_commits.last().unwrap().clone();
        let json = table
            .timeline
            .get_instant_metadata_in_json(&instant)
            .await
            .unwrap();
        let metadata: serde_json::Value = serde_json::from_str(&json).unwrap();
        let sf_stats: Vec<_> = metadata["partitionToWriteStats"]
            .as_object()
            .unwrap()
            .values()
            .flat_map(|stats| stats.as_array().unwrap())
            .filter(|stat| stat["partitionPath"] == "city=sf")
            .collect();
        if table_type == TableTypeValue::CopyOnWrite {
            assert_eq!(sf_stats.len(), 1, "{table_type:?}");
            assert_eq!(
                sf_stats[0]["numDeletes"].as_i64(),
                Some(2),
                "{table_type:?}"
            );
            assert_eq!(
                sf_stats[0]["numUpdateWrites"].as_i64(),
                Some(0),
                "{table_type:?}"
            );
        } else {
            for version in [1, 2] {
                let stat = sf_stats
                    .iter()
                    .find(|stat| {
                        stat["path"]
                            .as_str()
                            .is_some_and(|path| path.contains(&format!(".log.{version}_")))
                    })
                    .unwrap_or_else(|| panic!("missing MOR log {version}: {sf_stats:?}"));
                assert_eq!(
                    stat["numDeletes"].as_i64(),
                    Some(if version == 2 { 2 } else { 1 }),
                    "{table_type:?}, log {version}"
                );
                if version == 2 {
                    assert_eq!(
                        stat["numUpdateWrites"].as_i64(),
                        Some(0),
                        "{table_type:?}, log {version}"
                    );
                }
            }
        }

        let batches = table.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(
            rows_by_id(&batches),
            vec![("b".to_string(), 10), ("e".to_string(), 20)],
            "{table_type:?}"
        );

        let keys: Vec<HoodieKey> = [
            ("a", "sf"),
            ("b", "sf"),
            ("c", "nyc"),
            ("d", "sf"),
            ("e", "nyc"),
        ]
        .iter()
        .map(|(key, city)| HoodieKey {
            record_key: key.to_string(),
            partition_path: format!("city={city}"),
        })
        .collect();
        let located = hudi_core::index::for_table_checked(&table)
            .await
            .tag_location(&table, &keys)
            .await
            .unwrap();
        let indexed: Vec<&str> = keys
            .iter()
            .filter(|key| located.get(*key).and_then(Option::as_ref).is_some())
            .map(|key| key.record_key.as_str())
            .collect();
        assert_eq!(indexed, vec!["b", "e"], "{table_type:?}");
    }
}

#[tokio::test]
async fn test_upsert_moved_delete_marker_counts_old_group_delete_stat() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table
            .append([flagged_batch(vec![("a", "sf", 1, false)])])
            .await
            .unwrap();

        let result = table
            .upsert([flagged_batch(vec![
                ("a", "nyc", 2, true),
                ("missing", "nyc", 2, true),
            ])])
            .await
            .unwrap();
        assert_eq!(result.num_updates, 0, "{table_type:?}");
        assert_eq!(result.num_deletes, 1, "{table_type:?}");
        if table_type == TableTypeValue::MergeOnRead {
            assert_eq!(result.num_writes, 0, "{table_type:?}");
        }

        let instant = table.timeline.completed_commits.last().unwrap().clone();
        let json = table
            .timeline
            .get_instant_metadata_in_json(&instant)
            .await
            .unwrap();
        let metadata: serde_json::Value = serde_json::from_str(&json).unwrap();
        let sf_stats: Vec<_> = metadata["partitionToWriteStats"]
            .as_object()
            .unwrap()
            .values()
            .flat_map(|stats| stats.as_array().unwrap())
            .filter(|stat| stat["partitionPath"] == "city=sf")
            .collect();
        assert_eq!(sf_stats.len(), 1, "{table_type:?}");
        assert_eq!(
            sf_stats[0]["numDeletes"].as_i64(),
            Some(1),
            "{table_type:?}"
        );
        if table_type == TableTypeValue::CopyOnWrite {
            assert_eq!(
                sf_stats[0]["numUpdateWrites"].as_i64(),
                Some(0),
                "{table_type:?}"
            );
        } else {
            assert!(
                sf_stats[0]["path"]
                    .as_str()
                    .is_some_and(|path| path.contains(".log.1_")),
                "{table_type:?}: {:?}",
                sf_stats[0]
            );
            assert_eq!(sf_stats[0]["numWrites"].as_i64(), Some(0), "{table_type:?}");
        }
        assert!(rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()).is_empty());
    }
}

#[tokio::test]
async fn test_mor_moved_delete_marker_uses_reader_ordering_defaults() {
    for value in [Some(0), None] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["value"])
            .create()
            .await
            .unwrap();
        table
            .append([flagged_int32_batch(vec![("a", "sf", Some(10), false)])])
            .await
            .unwrap();

        let result = table
            .upsert([flagged_int32_batch(vec![("a", "nyc", value, true)])])
            .await
            .unwrap();

        assert_eq!(result.num_deletes, 1, "ordering value: {value:?}");
        assert_eq!(result.num_writes, 0, "ordering value: {value:?}");
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            0,
            "ordering value: {value:?}"
        );
        let located = hudi_core::index::for_table_checked(&table)
            .await
            .tag_location(
                &table,
                &[HoodieKey {
                    record_key: "a".to_string(),
                    partition_path: "city=sf".to_string(),
                }],
            )
            .await
            .unwrap();
        assert!(
            located[&HoodieKey {
                record_key: "a".to_string(),
                partition_path: "city=sf".to_string(),
            }]
                .is_none(),
            "ordering value: {value:?}"
        );
    }
}

#[tokio::test]
async fn test_upsert_in_place_delete_marker_counts_only_as_delete_in_write_stats() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table
            .append([flagged_batch(vec![("a", "sf", 1, false)])])
            .await
            .unwrap();

        let result = table
            .upsert([flagged_batch(vec![("a", "sf", 2, true)])])
            .await
            .unwrap();
        assert_eq!(result.num_updates, 0, "{table_type:?}");
        assert_eq!(result.num_deletes, 1, "{table_type:?}");

        let instant = table.timeline.completed_commits.last().unwrap().clone();
        let json = table
            .timeline
            .get_instant_metadata_in_json(&instant)
            .await
            .unwrap();
        let metadata: serde_json::Value = serde_json::from_str(&json).unwrap();
        let sf_stats: Vec<_> = metadata["partitionToWriteStats"]
            .as_object()
            .unwrap()
            .values()
            .flat_map(|stats| stats.as_array().unwrap())
            .filter(|stat| stat["partitionPath"] == "city=sf")
            .collect();
        assert_eq!(sf_stats.len(), 1, "{table_type:?}");
        assert_eq!(
            sf_stats[0]["numDeletes"].as_i64(),
            Some(1),
            "{table_type:?}"
        );
        assert_eq!(
            sf_stats[0]["numUpdateWrites"].as_i64(),
            Some(0),
            "{table_type:?}"
        );
        if table_type == TableTypeValue::MergeOnRead {
            assert_eq!(sf_stats[0]["numWrites"].as_i64(), Some(0), "{table_type:?}");
        }
    }
}

/// An update that sets `_hoodie_is_deleted = true` deletes the matched rows
/// on either table type, as Java's merge handle does.
#[tokio::test]
async fn test_update_setting_hoodie_is_deleted_removes_row_and_index_entry() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table
            .append([flagged_batch(vec![
                ("a", "sf", 1, false),
                ("b", "sf", 2, false),
            ])])
            .await
            .unwrap();
        let set_deleted = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "_hoodie_is_deleted",
                DataType::Boolean,
                true,
            )])),
            vec![Arc::new(BooleanArray::from(vec![true]))],
        )
        .unwrap();
        let result = table.update("id = 'a'", set_deleted).await.unwrap();
        assert_eq!(result.num_deletes, 1, "{table_type:?}");
        assert_eq!(result.num_updates, 0, "{table_type:?}");

        if table_type == TableTypeValue::CopyOnWrite {
            let instant = table.timeline.completed_commits.last().unwrap().clone();
            let json = table
                .timeline
                .get_instant_metadata_in_json(&instant)
                .await
                .unwrap();
            let metadata: serde_json::Value = serde_json::from_str(&json).unwrap();
            let stats = metadata["partitionToWriteStats"]["city=sf"]
                .as_array()
                .unwrap();
            assert_eq!(stats.len(), 1);
            assert_eq!(stats[0]["numDeletes"].as_i64(), Some(1));
            assert_eq!(stats[0]["numUpdateWrites"].as_i64(), Some(0));
        }

        let batches = table.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(
            rows_by_id(&batches),
            vec![("b".to_string(), 2)],
            "{table_type:?}"
        );
        let keys: Vec<HoodieKey> = ["a", "b"]
            .iter()
            .map(|key| HoodieKey {
                record_key: key.to_string(),
                partition_path: "city=sf".to_string(),
            })
            .collect();
        let located = hudi_core::index::for_table_checked(&table)
            .await
            .tag_location(&table, &keys)
            .await
            .unwrap();
        assert!(located[&keys[0]].is_none(), "{table_type:?}");
        assert!(located[&keys[1]].is_some(), "{table_type:?}");
    }
}

/// Rewrite `hoodie.properties` the way another writer would have left it.
fn rewrite_table_props(base: &std::path::Path, remove: &[&str], set: &[(&str, &str)]) {
    let path = base.join(".hoodie/hoodie.properties");
    let existing = std::fs::read_to_string(&path).unwrap();
    let mut rewritten: String = existing
        .lines()
        .filter(|line| {
            let key = line.split_once('=').map(|(k, _)| k).unwrap_or(line);
            !remove.contains(&key) && !set.iter().any(|(k, _)| *k == key)
        })
        .map(|line| format!("{line}\n"))
        .collect();
    for (key, value) in set {
        rewritten.push_str(&format!("{key}={value}\n"));
    }
    std::fs::write(&path, rewritten).unwrap();
}

/// `(_hoodie_record_key, _hoodie_partition_path)` of every row, sorted.
fn meta_keys(batches: &[RecordBatch]) -> Vec<(String, String)> {
    let mut keys = batches
        .iter()
        .flat_map(|batch| {
            let record_keys = batch
                .column_by_name("_hoodie_record_key")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let partitions = batch
                .column_by_name("_hoodie_partition_path")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..batch.num_rows())
                .map(|i| {
                    (
                        record_keys.value(i).to_string(),
                        partitions.value(i).to_string(),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    keys.sort();
    keys
}

fn nullable_city_batch(rows: Vec<(&str, Option<&str>, i64)>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, true),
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

/// Writes that derive keys from data refuse a key generator they cannot
/// reproduce; deletes and COW updates, which take keys from the table, do not.
#[tokio::test]
async fn test_unsupported_key_generators_block_only_key_deriving_writes() {
    let cases = [
        ("hoodie.table.keygenerator.type", "TIMESTAMP"),
        ("hoodie.table.keygenerator.type", "CUSTOM"),
        (
            "hoodie.table.keygenerator.class",
            "org.apache.hudi.keygen.TimestampBasedKeyGenerator",
        ),
        (
            "hoodie.table.keygenerator.class",
            "org.apache.hudi.keygen.CustomKeyGenerator",
        ),
        (
            "hoodie.table.keygenerator.class",
            "com.example.UserKeyGenerator",
        ),
    ];
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for (key, value) in cases {
            let dir = tempdir().unwrap();
            let mut table = Table::create(dir.path().to_str().unwrap())
                .with_table_name("t")
                .with_table_type(table_type.clone())
                .with_record_key_fields(["id"])
                .with_partition_fields(["city"])
                .create()
                .await
                .unwrap();
            table
                .append([city_batch(vec![
                    ("a", "sf", 1),
                    ("b", "sf", 2),
                    ("c", "sf", 3),
                ])])
                .await
                .unwrap();
            rewrite_table_props(
                dir.path(),
                &["hoodie.table.keygenerator.type"],
                &[(key, value)],
            );
            let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
            let rejected = [
                table
                    .upsert([city_batch(vec![("a", "sf", 10)])])
                    .await
                    .err(),
                table.append([city_batch(vec![("d", "sf", 4)])]).await.err(),
                table
                    .overwrite([city_batch(vec![("d", "sf", 4)])])
                    .await
                    .err(),
            ];
            for err in rejected {
                assert!(
                    matches!(&err, Some(CoreError::Unsupported(msg))
                        if msg.contains(key) && msg.contains(value)),
                    "{table_type:?} {key}={value}: {err:?}"
                );
            }

            table
                .delete_keys([HoodieKey {
                    record_key: "a".to_string(),
                    partition_path: "city=sf".to_string(),
                }])
                .await
                .unwrap();
            table.delete("value = 2").await.unwrap();
            let update = table.update("id = 'c'", set_value(30)).await;
            if table_type == TableTypeValue::CopyOnWrite {
                update.unwrap();
            } else {
                assert!(
                    matches!(&update, Err(CoreError::Unsupported(_))),
                    "{key}={value}: {update:?}"
                );
            }
            let expected = if table_type == TableTypeValue::CopyOnWrite {
                30
            } else {
                3
            };
            let batches = table.read(&ReadOptions::new()).await.unwrap();
            assert_eq!(
                rows_by_id(&batches),
                vec![("c".to_string(), expected)],
                "{table_type:?} {key}={value}"
            );
        }
    }
}

/// A custom key generator types its partition fields (`city:simple`); SET of
/// the bare column name must still be refused as a partition column.
#[tokio::test]
async fn test_update_rejects_set_of_typed_partition_field() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table
            .append([city_batch(vec![("a", "sf", 1)])])
            .await
            .unwrap();
        rewrite_table_props(
            dir.path(),
            &["hoodie.table.keygenerator.type"],
            &[
                (
                    "hoodie.table.keygenerator.class",
                    "org.apache.hudi.keygen.CustomKeyGenerator",
                ),
                ("hoodie.table.partition.fields", "city:simple"),
            ],
        );
        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let set_city = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("city", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["la"]))],
        )
        .unwrap();
        let result = table.update("id = 'a'", set_city).await;
        assert!(
            matches!(&result, Err(CoreError::Write(msg)) if msg.contains("'city'")),
            "{table_type:?}: {result:?}"
        );
    }
}

#[tokio::test]
async fn test_complex_key_generator_encodes_single_key_field() {
    // Spark records the key generator by class; SqlKeyGenerator with no origin
    // class in the table config delegates to ComplexKeyGenerator.
    let cases = [
        ("hoodie.table.keygenerator.type", "COMPLEX"),
        (
            "hoodie.table.keygenerator.class",
            "org.apache.hudi.keygen.ComplexKeyGenerator",
        ),
        (
            "hoodie.table.keygenerator.class",
            "org.apache.spark.sql.hudi.command.SqlKeyGenerator",
        ),
    ];
    for (key, value) in cases {
        let dir = tempdir().unwrap();
        Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        rewrite_table_props(
            dir.path(),
            &["hoodie.table.keygenerator.type"],
            &[(key, value)],
        );
        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        table
            .append([city_batch(vec![("a", "sf", 1), ("b", "sf", 2)])])
            .await
            .unwrap();
        table
            .upsert([city_batch(vec![("a", "sf", 10)])])
            .await
            .unwrap();
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(
            meta_keys(&batches),
            vec![
                ("id:a".to_string(), "city=sf".to_string()),
                ("id:b".to_string(), "city=sf".to_string()),
            ],
            "{key}={value}"
        );
        assert_eq!(
            rows_by_id(&batches),
            vec![("a".to_string(), 10), ("b".to_string(), 2)],
            "{key}={value}"
        );

        // A delete filter on the key column takes the column value.
        table.delete("id = 'a'").await.unwrap();
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(
            rows_by_id(&batches),
            vec![("b".to_string(), 2)],
            "{key}={value}"
        );
    }
}

/// Upserts locate stored rows by their encoded complex record key: a flagged
/// row deletes, a stale flagged row loses, a flagged move only deletes, and a
/// stale move keeps the stored row, with the same counts as a simple key.
#[tokio::test]
async fn test_complex_key_upsert_matches_stored_rows() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let mut results = Vec::new();
        for complex in [false, true] {
            let dir = tempdir().unwrap();
            Table::create(dir.path().to_str().unwrap())
                .with_table_name("t")
                .with_table_type(table_type.clone())
                .with_record_key_fields(["id"])
                .with_partition_fields(["city"])
                .with_ordering_fields(["value"])
                .create()
                .await
                .unwrap();
            if complex {
                rewrite_table_props(
                    dir.path(),
                    &["hoodie.table.keygenerator.type"],
                    &[("hoodie.table.keygenerator.type", "COMPLEX")],
                );
            }
            let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
            table
                .append([flagged_batch(vec![
                    ("a", "sf", 10, false),
                    ("b", "sf", 10, false),
                    ("c", "sf", 10, false),
                    ("f", "sf", 10, false),
                    ("g", "sf", 10, false),
                ])])
                .await
                .unwrap();
            let result = table
                .upsert([flagged_batch(vec![
                    ("a", "sf", 20, true),
                    ("b", "sf", 5, true),
                    ("c", "nyc", 20, true),
                    ("e", "nyc", 20, false),
                    ("f", "sf", 20, false),
                    ("g", "nyc", 5, false),
                ])])
                .await
                .unwrap();

            let batches = table.read(&ReadOptions::new()).await.unwrap();
            let label = format!("{table_type:?} complex={complex}");
            assert_eq!(
                rows_by_id(&batches),
                vec![
                    ("b".to_string(), 10),
                    ("e".to_string(), 20),
                    ("f".to_string(), 20),
                    ("g".to_string(), 10),
                ],
                "{label}"
            );
            let prefix = if complex { "id:" } else { "" };
            assert_eq!(
                meta_keys(&batches),
                [("b", "sf"), ("e", "nyc"), ("f", "sf"), ("g", "sf")]
                    .iter()
                    .map(|(key, city)| (format!("{prefix}{key}"), format!("city={city}")))
                    .collect::<Vec<_>>(),
                "{label}"
            );
            results.push((result.num_updates, result.num_inserts, result.num_deletes));
        }
        assert_eq!(results[0], results[1], "{table_type:?}");
    }
}

/// Below table version 9 a declared complex key generator with one record key
/// field may have stored bare keys, so writes are refused (Java
/// `validateAgainstTableProperties`) until the validation is turned off.
#[tokio::test]
async fn test_tv8_complex_key_generator_with_single_key_field_requires_opt_out() {
    let cases = [
        ("hoodie.table.keygenerator.type", "COMPLEX"),
        (
            "hoodie.table.keygenerator.class",
            "org.apache.hudi.keygen.ComplexKeyGenerator",
        ),
    ];
    for (key, value) in cases {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_version(8)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        // Bare keys, as a 1.0.x writer stored them.
        table
            .append([city_batch(vec![("a", "sf", 1)])])
            .await
            .unwrap();
        rewrite_table_props(
            dir.path(),
            &["hoodie.table.keygenerator.type"],
            &[(key, value)],
        );

        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let err = table
            .upsert([city_batch(vec![("a", "sf", 10)])])
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CoreError::Unsupported(msg)
                if msg.contains("hoodie.write.complex.keygen.validation.enable")),
            "{key}={value}: {err}"
        );
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(
            meta_keys(&batches),
            vec![("a".to_string(), "city=sf".to_string())],
            "{key}={value}"
        );

        let mut table = Table::new_with_options(
            dir.path().to_str().unwrap(),
            [("hoodie.write.complex.keygen.validation.enable", "false")],
        )
        .await
        .unwrap();
        table
            .upsert([city_batch(vec![("b", "sf", 2)])])
            .await
            .unwrap();
    }
}

/// Java refuses to write a table version 8 table whose single record key and
/// several partition fields make it a complex key generator table, so such a
/// table is not created unless the validation is turned off.
#[tokio::test]
async fn test_tv8_create_with_single_key_and_partition_fields_requires_opt_out() {
    let dir = tempdir().unwrap();
    let err = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_version(8)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city", "value"])
        .create()
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CoreError::Unsupported(msg)
            if msg.contains("hoodie.write.complex.keygen.validation.enable")),
        "{err}"
    );
    assert!(!dir.path().join(".hoodie/hoodie.properties").exists());

    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_version(8)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city", "value"])
        .with_option("hoodie.write.complex.keygen.validation.enable", "false")
        .create()
        .await
        .unwrap();
    table
        .append([city_batch(vec![("a", "sf", 1)])])
        .await
        .unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    assert_eq!(meta_keys(&batches)[0].0, "id:a");
}

#[tokio::test]
async fn test_urlencoded_partition_path_matches_java_escaping() {
    let dir = tempdir().unwrap();
    Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_hive_style_partitioning(true)
        .create()
        .await
        .unwrap();
    rewrite_table_props(
        dir.path(),
        &[],
        &[("hoodie.datasource.write.partitionpath.urlencode", "true")],
    );
    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    table
        .append([city_batch(vec![("a", "2024/01/02", 1), ("b", "a b:c", 2)])])
        .await
        .unwrap();
    table
        .upsert([city_batch(vec![("a", "2024/01/02", 10)])])
        .await
        .unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    assert_eq!(
        meta_keys(&batches),
        vec![
            ("a".to_string(), "city=2024%2F01%2F02".to_string()),
            ("b".to_string(), "city=a b%3Ac".to_string()),
        ]
    );
    assert_eq!(
        rows_by_id(&batches),
        vec![("a".to_string(), 10), ("b".to_string(), 2)]
    );
    assert!(dir.path().join("city=2024%2F01%2F02").is_dir());
    assert!(!dir.path().join("city=2024").exists());
}

#[tokio::test]
async fn test_empty_and_null_partition_values_use_default_partition() {
    for hive_style in [true, false] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_hive_style_partitioning(hive_style)
            .create()
            .await
            .unwrap();
        let default_partition = if hive_style {
            "city=__HIVE_DEFAULT_PARTITION__"
        } else {
            "__HIVE_DEFAULT_PARTITION__"
        };
        let sf = if hive_style { "city=sf" } else { "sf" };

        table
            .append([nullable_city_batch(vec![
                ("a", Some(""), 1),
                ("c", Some("sf"), 3),
            ])])
            .await
            .unwrap();
        assert_eq!(
            meta_keys(&table.read(&ReadOptions::new()).await.unwrap()),
            vec![
                ("a".to_string(), default_partition.to_string()),
                ("c".to_string(), sf.to_string()),
            ],
            "hive_style={hive_style}"
        );

        table
            .upsert([nullable_city_batch(vec![
                ("a", Some(""), 10),
                ("b", None, 2),
            ])])
            .await
            .unwrap();
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(
            meta_keys(&batches),
            vec![
                ("a".to_string(), default_partition.to_string()),
                ("b".to_string(), default_partition.to_string()),
                ("c".to_string(), sf.to_string()),
            ],
            "hive_style={hive_style}"
        );
        assert_eq!(
            rows_by_id(&batches),
            vec![
                ("a".to_string(), 10),
                ("b".to_string(), 2),
                ("c".to_string(), 3)
            ],
            "hive_style={hive_style}"
        );
        assert!(dir.path().join(default_partition).is_dir());
    }
}

#[tokio::test]
async fn test_empty_record_key_rejected() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let err = table
        .append([batch(vec![("a", 1), ("", 2)])])
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CoreError::Write(msg) if msg.contains("empty")),
        "{err}"
    );
    let err = table.upsert([batch(vec![("", 2)])]).await.unwrap_err();
    assert!(
        matches!(&err, CoreError::Write(msg) if msg.contains("empty")),
        "{err}"
    );
    assert!(
        table.timeline.get_latest_commit_time().is_err(),
        "a rejected key must not leave a commit"
    );
}

/// The writer writes Parquet base files only, which a Lance table never lists,
/// so every write verb is refused before it requests an instant, on COW and on
/// MOR, and the table reads as it did. Reading the Lance fixtures needs the
/// `lance` feature.
#[cfg(feature = "lance")]
#[tokio::test]
async fn writes_to_a_lance_table_are_refused() {
    use hudi_test::{QuickstartTripsTable, SampleTable, TableFormat};

    let cow = SampleTable::V9LanceTxnsSimple.path_fresh(TableFormat::Cow);
    let mor = QuickstartTripsTable::V9TripsLance.path_fresh(TableFormat::MorAvro);
    for (path, is_mor) in [(cow, false), (mor, true)] {
        let mut table = Table::new(&path).await.unwrap();
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        let rows = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        let meta_value = |name: &str| {
            let column = rows.column_by_name(name).unwrap();
            hudi_test::util::str_values(column.as_ref())[0].to_string()
        };
        let key = HoodieKey {
            record_key: meta_value("_hoodie_record_key"),
            partition_path: meta_value("_hoodie_partition_path"),
        };
        let listed = hoodie_listing(&path);
        let refused = |verb: &str, result: hudi_core::error::Result<()>| {
            let error = result.unwrap_err();
            assert!(
                matches!(&error, CoreError::Unsupported(message)
                    if message.contains("base file format is lance")),
                "{path} {verb}: {error}"
            );
            assert_eq!(hoodie_listing(&path), listed, "{path} {verb}");
        };

        refused("append", table.append([rows.clone()]).await.map(|_| ()));
        refused(
            "overwrite",
            table.overwrite([rows.clone()]).await.map(|_| ()),
        );
        refused("upsert", table.upsert([rows.clone()]).await.map(|_| ()));
        refused("delete_keys", table.delete_keys([key]).await.map(|_| ()));
        refused(
            "delete_keys of no keys",
            table.delete_keys(Vec::<HoodieKey>::new()).await.map(|_| ()),
        );
        if is_mor {
            refused("compact", table.compact().await.map(|_| ()));
        }

        let after = Table::new(&path)
            .await
            .unwrap()
            .read(&ReadOptions::new())
            .await
            .unwrap();
        assert_eq!(
            after.iter().map(RecordBatch::num_rows).sum::<usize>(),
            rows.num_rows(),
            "{path}"
        );
    }
}

/// Every path under the table's `.hoodie`, pending instants included.
#[cfg(feature = "lance")]
fn hoodie_listing(base_path: &str) -> Vec<String> {
    let root = std::path::Path::new(base_path).join(".hoodie");
    let mut dirs = vec![root.clone()];
    let mut listed = Vec::new();
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path.clone());
            }
            listed.push(path.strip_prefix(&root).unwrap().display().to_string());
        }
    }
    listed.sort();
    listed
}

/// Spark writes its metadata table files with the `_hoodie_*` meta fields, and
/// readers merge a metadata file slice to its base file's schema, so rs blocks
/// appended to Spark's base files must carry those fields too.
#[tokio::test]
async fn upserts_into_spark_written_table_read_through_metadata_table() {
    let data_rows = |batches: Vec<RecordBatch>| -> RecordBatch {
        let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        let data_columns: Vec<usize> = (0..batch.num_columns())
            .filter(|&i| !batch.schema().field(i).name().starts_with("_hoodie_"))
            .collect();
        batch.project(&data_columns).unwrap()
    };
    for format in [hudi_test::TableFormat::Cow, hudi_test::TableFormat::MorAvro] {
        let path = hudi_test::SampleTable::V9TxnsSimpleOverwrite.path_fresh(format);
        let mut table = Table::new(&path).await.unwrap();
        let rows = data_rows(table.read(&ReadOptions::new()).await.unwrap());
        assert!(rows.num_rows() > 0);

        // The second upsert plans through the metadata table, merging Spark's
        // base files with the first upsert's log blocks.
        table.upsert([rows.clone()]).await.unwrap();
        // Spark leaves the timeline timezone unset, which Java reads as LOCAL.
        let local_now = || chrono::Local::now().format("%Y%m%d%H%M%S%3f").to_string();
        let before = local_now();
        let instant = table
            .upsert([rows.clone()])
            .await
            .unwrap()
            .requested_time
            .unwrap();
        let after = local_now();
        assert!(
            before <= instant && instant <= after,
            "{format:?}: instant {instant} must be local time in [{before}, {after}]"
        );

        let table = Table::new(&path).await.unwrap();
        let after = data_rows(table.read(&ReadOptions::new()).await.unwrap());
        assert_eq!(after.num_rows(), rows.num_rows(), "{format:?}");
    }
}

fn assert_send<F: std::future::Future + Send>(_: F) {}

/// Compile-time check that every public write future can be spawned on a
/// multi-threaded runtime.
#[allow(dead_code)]
fn write_futures_are_send(table: &mut Table) {
    let key = HoodieKey {
        record_key: "a".to_string(),
        partition_path: String::new(),
    };
    assert_send(Table::create("unused").create());
    assert_send(table.append([sample_batch()]));
    assert_send(table.upsert([sample_batch()]));
    assert_send(table.upsert_with([sample_batch()], UpsertOptions::default()));
    assert_send(table.overwrite([sample_batch()]));
    assert_send(table.dynamic_partition_overwrite([sample_batch()]));
    assert_send(table.delete("id = 'a'"));
    assert_send(table.delete_keys([key]));
    assert_send(table.update("id = 'a'", sample_batch()));
}

/// Footer key-value metadata and record keys of every base file under `dir`.
fn base_file_footers(dir: &std::path::Path) -> Vec<(HashMap<String, String>, Vec<String>)> {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let mut footers = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in std::fs::read_dir(&path).unwrap().map(Result::unwrap) {
            let path = entry.path();
            if path.is_dir() && entry.file_name() != ".hoodie" {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "parquet") {
                let builder =
                    ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(&path).unwrap())
                        .unwrap();
                let footer = builder
                    .metadata()
                    .file_metadata()
                    .key_value_metadata()
                    .into_iter()
                    .flatten()
                    .map(|kv| (kv.key.clone(), kv.value.clone().unwrap_or_default()))
                    .collect();
                let keys = builder
                    .build()
                    .unwrap()
                    .flat_map(|batch| {
                        let batch = batch.unwrap();
                        let keys = batch.column_by_name("_hoodie_record_key").map(|keys| {
                            keys.as_any()
                                .downcast_ref::<StringArray>()
                                .unwrap()
                                .iter()
                                .map(|key| key.unwrap().to_string())
                                .collect::<Vec<_>>()
                        });
                        keys.unwrap_or_default()
                    })
                    .collect();
                footers.push((footer, keys));
            }
        }
    }
    footers
}

/// With the bloom filter enabled, every base file carries the footer Java's
/// bloom index reads: the bloom filter at Java's default sizing holding every
/// record key, its type code, and the record key range, which an empty file
/// leaves out.
#[tokio::test]
async fn test_base_file_footer_carries_bloom_filter_and_key_range() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_partition_fields(["city"])
            .with_record_key_fields(["id"])
            .with_option("hoodie.parquet.bloom.filter.enabled", "true")
            .create()
            .await
            .unwrap();
        table
            .upsert([partitioned_batch(vec![
                ("k3", "sf", 1),
                ("k1", "sf", 2),
                ("k2", "nyc", 3),
            ])])
            .await
            .unwrap();
        table
            .upsert([partitioned_batch(vec![
                ("k1", "sf", 20),
                ("k0", "sf", 5),
                ("k4", "nyc", 6),
            ])])
            .await
            .unwrap();
        table.delete("id IN ('k2', 'k4')").await.unwrap();

        let footers = base_file_footers(dir.path());
        if table_type == TableTypeValue::CopyOnWrite {
            // Insert, merge rewrite, and the delete's empty rewrite of nyc.
            assert!(footers.len() >= 4, "saw {} base files", footers.len());
            assert!(footers.iter().any(|(_, keys)| keys.is_empty()));
        } else {
            assert!(footers.len() >= 2, "saw {} base files", footers.len());
        }
        for (footer, keys) in &footers {
            assert_record_key_footer(footer, keys);
        }
    }
}

fn assert_record_key_footer(footer: &HashMap<String, String>, keys: &[String]) {
    use base64::Engine;
    assert_eq!(
        footer
            .get("hoodie_bloom_filter_type_code")
            .map(String::as_str),
        Some("DYNAMIC_V0")
    );
    let bloom = base64::engine::general_purpose::STANDARD
        .decode(&footer["org.apache.hudi.bloomfilter"])
        .unwrap();
    let int_at = |offset: usize| i32::from_be_bytes(bloom[offset..offset + 4].try_into().unwrap());
    // Version, hash count, hash type, bit count: Java's 60000 entries at fpp 1e-9.
    assert_eq!(
        (int_at(0), int_at(4), bloom[8], int_at(9)),
        (-1, 30, 1, 2_587_966)
    );
    // Entries per row, keys added, row count.
    assert_eq!(
        (int_at(13), int_at(17), int_at(21)),
        (60_000, keys.len() as i32, 1)
    );
    assert_eq!(footer.get("hoodie_min_record_key"), keys.iter().min());
    assert_eq!(footer.get("hoodie_max_record_key"), keys.iter().max());
}

/// By default a base file footer holds no bloom filter and no key range.
#[tokio::test]
async fn test_base_file_footer_omits_bloom_filter_by_default() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.append([sample_batch()]).await.unwrap();
    let footers = base_file_footers(dir.path());
    assert!(!footers.is_empty());
    for (footer, _) in &footers {
        assert!(
            footer.keys().all(|key| key == "ARROW:schema"),
            "{:?}",
            footer.keys().collect::<Vec<_>>()
        );
    }
}

/// A table without meta fields writes no bloom filter, as Java does.
#[tokio::test]
async fn test_base_file_footer_omits_bloom_filter_without_meta_fields() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_metadata_table_enabled(false)
        .with_record_index_enabled(false)
        .with_column_stats_enabled(false)
        .with_populates_meta_fields(false)
        .create()
        .await
        .unwrap();
    table.append([sample_batch()]).await.unwrap();
    let footers = base_file_footers(dir.path());
    assert_eq!(footers.len(), 1);
    assert!(
        footers[0].0.keys().all(|key| key == "ARROW:schema"),
        "{:?}",
        footers[0].0.keys()
    );
}

/// Without populated meta fields, copy-on-write upserts and deletes key the
/// stored rows by their record key fields, with either index.
#[tokio::test]
async fn test_cow_upsert_and_delete_without_meta_fields() {
    for record_index in [true, false] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_populates_meta_fields(false)
            .with_record_index_enabled(record_index)
            .create()
            .await
            .unwrap();
        table
            .append([partitioned_batch(vec![
                ("a", "sf", 1),
                ("b", "sf", 2),
                ("c", "nyc", 3),
                ("e", "nyc", 5),
            ])])
            .await
            .unwrap();

        let upsert = table
            .upsert([partitioned_batch(vec![("a", "sf", 10), ("d", "nyc", 4)])])
            .await
            .unwrap();
        assert_eq!(
            (upsert.num_updates, upsert.num_inserts),
            (1, 1),
            "record_index={record_index}"
        );
        assert_eq!(
            rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
            vec![
                ("a".to_string(), 10),
                ("b".to_string(), 2),
                ("c".to_string(), 3),
                ("d".to_string(), 4),
                ("e".to_string(), 5),
            ],
            "record_index={record_index}"
        );

        let deleted = table
            .delete_keys([
                HoodieKey {
                    record_key: "b".to_string(),
                    partition_path: "city=sf".to_string(),
                },
                HoodieKey {
                    record_key: "c".to_string(),
                    partition_path: String::new(),
                },
            ])
            .await
            .unwrap();
        assert_eq!(deleted.num_deletes, 2, "record_index={record_index}");

        let deleted = table.delete("value = 4").await.unwrap();
        assert_eq!(deleted.num_deletes, 1, "record_index={record_index}");
        assert_eq!(
            rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
            vec![("a".to_string(), 10), ("e".to_string(), 5)],
            "record_index={record_index}"
        );
        if record_index {
            let keys: Vec<HoodieKey> = [("a", "sf"), ("b", "sf"), ("c", "nyc"), ("d", "nyc")]
                .iter()
                .map(|(key, city)| HoodieKey {
                    record_key: key.to_string(),
                    partition_path: format!("city={city}"),
                })
                .collect();
            let located = hudi_core::index::for_table_checked(&table)
                .await
                .tag_location(&table, &keys)
                .await
                .unwrap();
            assert!(located[&keys[0]].is_some(), "a is still indexed");
            for key in &keys[1..] {
                assert!(
                    located[key].is_none(),
                    "{} was deleted but is still indexed",
                    key.record_key
                );
            }
        }
    }
}

/// An upsert on an EVENT_TIME_ORDERING table without meta fields is refused
/// before an instant is requested: the merge would resolve to append-only and
/// let an older row replace a newer one.
#[tokio::test]
async fn test_cow_upsert_without_meta_fields_refuses_event_time_ordering() {
    let path = hudi_test::SampleTable::V8SimplekeygenHivestyleNoMetafields.path_to_cow_fresh();
    let mut table = Table::new(&path).await.unwrap();
    let long_values = |batches: &[RecordBatch]| -> Vec<(i32, i64)> {
        let mut values: Vec<(i32, i64)> = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow::array::Int32Array>()
                    .unwrap()
                    .clone();
                let longs = batch
                    .column_by_name("longField")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<arrow::array::Int64Array>()
                    .unwrap()
                    .clone();
                (0..batch.num_rows())
                    .map(|row| (ids.value(row), longs.value(row)))
                    .collect::<Vec<_>>()
            })
            .collect();
        values.sort();
        values
    };
    let before_rows = table.read(&ReadOptions::new()).await.unwrap();
    let before_values = long_values(&before_rows);
    let before = timelines_and_markers(std::path::Path::new(&path));

    // An existing row with a lower ordering value than the one stored.
    let row = before_rows
        .iter()
        .find(|batch| batch.num_rows() > 0)
        .unwrap()
        .slice(0, 1);
    let schema = row.schema();
    let long_index = schema.index_of("longField").unwrap();
    let mut columns = row.columns().to_vec();
    columns[long_index] = Arc::new(arrow::array::Int64Array::from(vec![-1]));
    let older = RecordBatch::try_new(schema, columns).unwrap();

    let err = table
        .upsert([older])
        .await
        .expect_err("an event-time upsert without meta fields must be refused");
    assert!(
        matches!(err, CoreError::Unsupported(ref msg) if msg.contains("COMMIT_TIME_ORDERING")),
        "{err:?}"
    );
    assert_eq!(timelines_and_markers(std::path::Path::new(&path)), before);
    assert_eq!(
        long_values(&table.read(&ReadOptions::new()).await.unwrap()),
        before_values
    );
}

/// Ordering fields are not stored on a table without meta fields, so creating
/// one with both is refused rather than dropping the ordering fields silently.
#[tokio::test]
async fn test_create_refuses_ordering_fields_without_meta_fields() {
    let dir = tempdir().unwrap();
    let err = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["value"])
        .with_populates_meta_fields(false)
        .create()
        .await
        .expect_err("ordering fields without meta fields must be refused");
    assert!(matches!(err, CoreError::Unsupported(_)), "{err:?}");
    assert!(!dir.path().join(".hoodie").exists());
}

/// A table without meta fields whose merge mode cannot be resolved, such as
/// one naming a custom merger only by its strategy id, refuses upserts rather
/// than merging them as last write wins.
#[tokio::test]
async fn test_cow_upsert_without_meta_fields_refuses_unresolved_merge_mode() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_populates_meta_fields(false)
        .with_option(
            "hoodie.record.merge.strategy.id",
            "00000000-0000-0000-0000-0000000000aa",
        )
        .create()
        .await
        .unwrap();
    table
        .append([partitioned_batch(vec![("a", "sf", 10)])])
        .await
        .unwrap();
    let before = timelines_and_markers(dir.path());

    let err = table
        .upsert([partitioned_batch(vec![("a", "sf", 1)])])
        .await
        .expect_err("an upsert with an unresolved merge mode must be refused");
    assert!(matches!(err, CoreError::Unsupported(_)), "{err:?}");
    assert_eq!(timelines_and_markers(dir.path()), before);
    assert_eq!(
        rows_by_id(&table.read(&ReadOptions::new()).await.unwrap()),
        vec![("a".to_string(), 10)]
    );
}

/// An append whose batch declares a column non-nullable keeps the table's
/// nullable declaration, so the file holding nulls stays readable.
#[tokio::test]
async fn test_append_keeps_nullable_table_column_nullable() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table
        .append([nullable_value_batch(
            true,
            vec!["a", "b"],
            vec![Some(1), None],
        )])
        .await
        .unwrap();
    table
        .append([nullable_value_batch(false, vec!["c"], vec![Some(3)])])
        .await
        .unwrap();

    let schema = table.get_schema().await.unwrap();
    assert!(schema.field_with_name("value").unwrap().is_nullable());
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
}

/// Upserts on both table types keep nullable table columns nullable too.
#[tokio::test]
async fn test_upsert_keeps_nullable_table_column_nullable() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table
            .upsert([nullable_value_batch(
                true,
                vec!["a", "b"],
                vec![Some(1), None],
            )])
            .await
            .unwrap();
        table
            .upsert([nullable_value_batch(false, vec!["c"], vec![Some(3)])])
            .await
            .unwrap();

        let schema = table.get_schema().await.unwrap();
        assert!(
            schema.field_with_name("value").unwrap().is_nullable(),
            "{table_type:?}"
        );
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    }
}

/// A key whose requested partition is not where it is stored matches nothing,
/// so the delete commits nothing.
#[tokio::test]
async fn test_delete_keys_in_wrong_partition_is_noop() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table
            .append([partitioned_batch(vec![("a", "sf", 1)])])
            .await
            .unwrap();
        let before = timelines_and_markers(dir.path());

        let result = table
            .delete_keys([HoodieKey {
                record_key: "a".to_string(),
                partition_path: "city=nope".to_string(),
            }])
            .await
            .unwrap();
        assert_eq!(result.num_deletes, 0, "{table_type:?}");
        assert!(result.requested_time.is_none(), "{table_type:?}");
        assert_eq!(timelines_and_markers(dir.path()), before, "{table_type:?}");
    }
}

#[tokio::test]
async fn test_mor_delete_keys_write_stats_count_deletes_not_writes() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_metadata_table_enabled(false)
        .create()
        .await
        .unwrap();
    table
        .upsert([batch(vec![("a", 1), ("b", 2)])])
        .await
        .unwrap();

    let deleted = table
        .delete_keys([HoodieKey {
            record_key: "a".to_string(),
            partition_path: String::new(),
        }])
        .await
        .unwrap();
    assert_eq!((deleted.num_writes, deleted.num_deletes), (0, 1));

    let instant = deleted.requested_time.as_deref().unwrap();
    let completion = deleted.completion_time.as_deref().unwrap();
    let commit = dir.path().join(format!(
        ".hoodie/timeline/{instant}_{completion}.deltacommit"
    ));
    let bytes = std::fs::read(commit).unwrap();
    let metadata = if bytes.starts_with(b"Obj\x01") {
        HoodieCommitMetadata::from_avro_bytes(&bytes).unwrap()
    } else {
        HoodieCommitMetadata::from_json_bytes(&bytes).unwrap()
    };
    let (num_writes, num_deletes) = metadata
        .iter_write_stats()
        .map(|(_, stat)| (stat.num_writes.unwrap_or(0), stat.num_deletes.unwrap_or(0)))
        .fold((0, 0), |(writes, deletes), (write, delete)| {
            (writes + write, deletes + delete)
        });
    assert_eq!((num_writes, num_deletes), (0, 1));
}

/// A key a non-global index stored in two partitions is deleted from each
/// partition the delete names, once per stored copy.
#[tokio::test]
async fn test_delete_keys_removes_each_requested_partition_copy() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap();
        for city in ["sf", "nyc"] {
            table
                .append([city_batch(vec![("a", city, 1)])])
                .await
                .unwrap();
        }
        let key = |partition: &str| HoodieKey {
            record_key: "a".to_string(),
            partition_path: partition.to_string(),
        };
        let result = table
            .delete_keys([key("city=sf"), key("city=nyc"), key("city=sf")])
            .await
            .unwrap();
        assert_eq!(result.num_deletes, 2, "{table_type:?}");
        let rows = Table::new(dir.path().to_str().unwrap())
            .await
            .unwrap()
            .read(&ReadOptions::new())
            .await
            .unwrap();
        let remaining: usize = rows.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(remaining, 0, "{table_type:?}");
    }
}

/// A delete that names only the key removes every stored copy of it, across
/// partitions and file groups, as a delete on a non-key column does.
#[tokio::test]
async fn test_delete_without_partition_removes_every_copy_of_the_key() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for by_filter in [true, false] {
            let label = format!("{table_type:?}, by_filter={by_filter}");
            let dir = tempdir().unwrap();
            let mut table = Table::create(dir.path().to_str().unwrap())
                .with_table_name("trips")
                .with_table_type(table_type.clone())
                .with_record_key_fields(["id"])
                .with_partition_fields(["city"])
                .with_metadata_table_enabled(false)
                .create()
                .await
                .unwrap();
            for (id, city) in [("a", "sf"), ("a", "nyc"), ("a", "nyc"), ("b", "sf")] {
                table
                    .append([city_batch(vec![(id, city, 1)])])
                    .await
                    .unwrap();
            }
            let result = if by_filter {
                table.delete("id = 'a'").await.unwrap()
            } else {
                table
                    .delete_keys([HoodieKey {
                        record_key: "a".to_string(),
                        partition_path: String::new(),
                    }])
                    .await
                    .unwrap()
            };
            assert_eq!(result.num_deletes, 3, "{label}");
            let rows = Table::new(dir.path().to_str().unwrap())
                .await
                .unwrap()
                .read(&ReadOptions::new())
                .await
                .unwrap();
            let ids: Vec<String> = rows
                .iter()
                .flat_map(|batch| {
                    let column = batch.column_by_name("id").unwrap();
                    let ids = column.as_any().downcast_ref::<StringArray>().unwrap();
                    ids.iter().flatten().map(str::to_string).collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(ids, ["b"], "{label}");
        }
    }
}

/// A delete on a non-key column removes only the rows it matches, not other
/// stored copies of their keys, whichever index locates the key.
#[tokio::test]
async fn test_delete_on_non_key_column_keeps_unmatched_copies_of_the_key() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for record_index in [false, true] {
            let label = format!("{table_type:?}, record_index={record_index}");
            let dir = tempdir().unwrap();
            let builder = Table::create(dir.path().to_str().unwrap())
                .with_table_name("trips")
                .with_table_type(table_type.clone())
                .with_record_key_fields(["id"])
                .with_partition_fields(["city"]);
            let builder = if record_index {
                builder.with_record_index_enabled(true)
            } else {
                builder.with_metadata_table_enabled(false)
            };
            let mut table = builder.create().await.unwrap();
            for value in [1, 2] {
                table
                    .append([city_batch(vec![("a", "nyc", value)])])
                    .await
                    .unwrap();
            }
            let result = table.delete("value = 1").await.unwrap();
            assert_eq!(result.num_deletes, 1, "{label}");
            let rows = Table::new(dir.path().to_str().unwrap())
                .await
                .unwrap()
                .read(&ReadOptions::new())
                .await
                .unwrap();
            let values: Vec<i64> = rows
                .iter()
                .flat_map(|batch| {
                    let column = batch.column_by_name("value").unwrap();
                    let values = column.as_any().downcast_ref::<Int64Array>().unwrap();
                    values.iter().flatten().collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(values, [2], "{label}");
        }
    }
}

/// An update by filter changes the copies of a key that match, and only those.
#[tokio::test]
async fn test_update_on_non_key_column_changes_only_matched_copies_of_the_key() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for record_index in [false, true] {
            for (second_city, filter, updated, expected) in [
                ("nyc", "value = 1", 1, [2, 100]),
                ("nyc", "value = 2", 1, [1, 100]),
                ("nyc", "value > 0", 2, [100, 100]),
                ("sf", "value = 1", 1, [2, 100]),
                ("sf", "value = 2", 1, [1, 100]),
                ("sf", "value > 0", 2, [100, 100]),
            ] {
                let label =
                    format!("{table_type:?}, record_index={record_index}, {second_city}, {filter}");
                let dir = tempdir().unwrap();
                let builder = Table::create(dir.path().to_str().unwrap())
                    .with_table_name("trips")
                    .with_table_type(table_type.clone())
                    .with_record_key_fields(["id"])
                    .with_partition_fields(["city"]);
                let builder = if record_index {
                    builder.with_record_index_enabled(true)
                } else {
                    builder.with_metadata_table_enabled(false)
                };
                let mut table = builder.create().await.unwrap();
                for (city, value) in [("nyc", 1), (second_city, 2)] {
                    table
                        .append([city_batch(vec![("a", city, value)])])
                        .await
                        .unwrap();
                }
                let result = table.update(filter, set_value(100)).await.unwrap();
                assert_eq!(result.num_updates, updated, "{label}");
                assert_eq!(result.num_inserts, 0, "{label}");
                let rows = Table::new(dir.path().to_str().unwrap())
                    .await
                    .unwrap()
                    .read(&ReadOptions::new())
                    .await
                    .unwrap();
                let mut values: Vec<i64> = rows
                    .iter()
                    .flat_map(|batch| {
                        let column = batch.column_by_name("value").unwrap();
                        let values = column.as_any().downcast_ref::<Int64Array>().unwrap();
                        values.iter().flatten().collect::<Vec<_>>()
                    })
                    .collect();
                values.sort_unstable();
                assert_eq!(values, expected, "{label}");
            }
        }
    }
}

/// Archival must keep at least one commit and trigger at or above the count
/// it trims to. Create refuses any other range before writing, and a write
/// opened with one fails before it starts.
#[tokio::test]
async fn test_invalid_archival_keep_range_is_rejected() {
    for (min, max) in [("0", "2"), ("4", "3"), ("x", "30")] {
        let dir = tempdir().unwrap();
        let error = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .with_option("hoodie.keep.min.commits", min)
            .with_option("hoodie.keep.max.commits", max)
            .create()
            .await
            .expect_err("invalid keep range accepted");
        assert!(
            error.to_string().contains("hoodie.keep.min.commits"),
            "{error}"
        );
        assert!(!dir.path().join(".hoodie").exists());

        let base_uri = dir.path().to_str().unwrap();
        Table::create(base_uri)
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let mut table = Table::new_with_options(
            base_uri,
            [
                ("hoodie.keep.min.commits", min),
                ("hoodie.keep.max.commits", max),
            ],
        )
        .await
        .unwrap();
        let error = table
            .append([batch(vec![("a", 1)])])
            .await
            .expect_err("invalid keep range accepted");
        assert!(
            error.to_string().contains("hoodie.keep.min.commits"),
            "{error}"
        );
        assert_no_instant(dir.path());
    }
}

/// The timeline zone is persisted in the case Java parses.
#[tokio::test]
async fn test_create_persists_timeline_zone_in_java_case() {
    let dir = tempdir().unwrap();
    Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_option("hoodie.table.timeline.timezone", "local")
        .create()
        .await
        .unwrap();
    let properties = std::fs::read_to_string(dir.path().join(".hoodie/hoodie.properties")).unwrap();
    assert!(
        properties.contains("hoodie.table.timeline.timezone=LOCAL\n"),
        "{properties}"
    );
}

/// Options that opening the table rejects fail create before anything is
/// written.
#[tokio::test]
async fn test_create_rejects_unopenable_options_before_persisting() {
    let dir = tempdir().unwrap();
    let error = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["a", "b"])
        .create()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("ordering"), "{error}");
    assert!(!dir.path().join(".hoodie").exists());
}

/// Sequence numbers take Java's `{instant}_{partition}_{row}` form on both
/// newly written and updated rows.
#[tokio::test]
async fn test_commit_seqno_uses_java_form() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table
        .append([batch(vec![("a", 1), ("b", 2)])])
        .await
        .unwrap();
    table
        .update("id = 'b'", batch(vec![("b", 20)]).project(&[1]).unwrap())
        .await
        .unwrap();

    let mut seqnos = Vec::new();
    for batch in table.read(&ReadOptions::new()).await.unwrap() {
        let column = |name| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone()
        };
        let (times, seqs, ids) = (
            column("_hoodie_commit_time"),
            column("_hoodie_commit_seqno"),
            column("id"),
        );
        for row in 0..batch.num_rows() {
            let suffix = seqs.value(row).strip_prefix(times.value(row)).unwrap();
            seqnos.push((ids.value(row).to_string(), suffix.to_string()));
        }
    }
    seqnos.sort();
    assert_eq!(
        seqnos,
        vec![
            ("a".to_string(), "_0_0".to_string()),
            ("b".to_string(), "_0_1".to_string()),
        ]
    );
}

/// Merge-on-read reads that project away the columns the merge decides on.
/// `FileGroupReaderVersion` 2 is the reader that narrows the base file read to
/// the projection; it must still read the ordering field and delete markers
/// to merge.
fn projected_v2_options() -> ReadOptions {
    ReadOptions::new()
        .with_hudi_option("hoodie.read.file.group.reader.version", "2")
        .with_projection(vec!["id".to_string(), "value".to_string()])
}

fn assert_projected_to_id_and_value(batches: &[RecordBatch]) {
    for batch in batches {
        let names: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, vec!["id", "value"]);
    }
}

/// A projection without the ordering field or `_hoodie_is_deleted` still
/// merges by event time and still drops deleted rows: a stale update loses,
/// a newer one wins, a newer delete removes the row and a stale delete does
/// not.
#[tokio::test]
async fn test_merge_on_read_projection_without_ordering_or_delete_columns() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();
    table
        .append([ordered_flagged_batch(vec![
            ("a", 1, 100, false),
            ("b", 2, 100, false),
            ("c", 3, 100, false),
            ("d", 4, 100, false),
            ("e", 5, 100, false),
        ])])
        .await
        .unwrap();
    table
        .upsert([ordered_flagged_batch(vec![
            ("a", 10, 50, false),
            ("b", 20, 150, false),
            ("c", 30, 150, true),
            ("d", 40, 50, true),
        ])])
        .await
        .unwrap();

    let full = table
        .read(&ReadOptions::new().with_hudi_option("hoodie.read.file.group.reader.version", "2"))
        .await
        .unwrap();
    let expected = vec![
        ("a".to_string(), 1),
        ("b".to_string(), 20),
        ("d".to_string(), 4),
        ("e".to_string(), 5),
    ];
    assert_eq!(rows_by_id(&full), expected);

    let projected = table.read(&projected_v2_options()).await.unwrap();
    assert_projected_to_id_and_value(&projected);
    assert_eq!(rows_by_id(&projected), expected);
}

/// Rows are `(id, value, event_time, op)`.
fn ordered_op_batch(rows: Vec<(&str, i64, i64, &str)>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
        Field::new("event_time", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
        ],
    )
    .unwrap()
}

/// A custom delete marker (`hoodie.payload.delete.field` /
/// `hoodie.payload.delete.marker`) still deletes when the projection leaves
/// its field out.
#[tokio::test]
async fn test_merge_on_read_projection_without_custom_delete_marker_column() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();
    table
        .append([ordered_op_batch(vec![
            ("a", 1, 100, "I"),
            ("b", 2, 100, "I"),
            ("c", 3, 100, "I"),
        ])])
        .await
        .unwrap();
    table
        .upsert([ordered_op_batch(vec![
            ("a", 10, 150, "D"),
            ("b", 20, 150, "U"),
        ])])
        .await
        .unwrap();

    let with_marker = |options: ReadOptions| {
        options
            .with_hudi_option("hoodie.payload.delete.field", "op")
            .with_hudi_option("hoodie.payload.delete.marker", "D")
    };
    let expected = vec![("b".to_string(), 20), ("c".to_string(), 3)];
    let full = table
        .read(&with_marker(ReadOptions::new().with_hudi_option(
            "hoodie.read.file.group.reader.version",
            "2",
        )))
        .await
        .unwrap();
    assert_eq!(rows_by_id(&full), expected);

    let projected = table
        .read(&with_marker(projected_v2_options()))
        .await
        .unwrap();
    assert_projected_to_id_and_value(&projected);
    assert_eq!(rows_by_id(&projected), expected);
}

/// A custom delete marker with only one of `hoodie.payload.delete.field` and
/// `hoodie.payload.delete.marker` set is refused when the table is created,
/// read or written, as Java refuses it, rather than ignored with the rows meant
/// as deletes left visible. A table that already holds half of one still opens
/// and can be inspected, as in Java.
#[tokio::test]
async fn test_half_configured_custom_delete_marker_is_refused() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let create = || {
        Table::create(base_uri)
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_ordering_fields(["event_time"])
            .with_populates_meta_fields(true)
    };
    let assert_refused = |err: CoreError, set: &str| {
        assert!(
            matches!(err, CoreError::Config(ConfigError::InvalidValue(_)))
                && err.to_string().contains(&format!("{set} is set without")),
            "unexpected error: {err}"
        );
    };
    let assert_reads_and_writes_refused = |mut table: Table, set: String| async move {
        assert!(!table.get_schema().await.unwrap().fields().is_empty());
        assert!(
            !table
                .get_file_slices(&ReadOptions::new())
                .await
                .unwrap()
                .is_empty()
        );
        for version in ["1", "2"] {
            let options = ReadOptions::new()
                .with_hudi_option("hoodie.read.file.group.reader.version", version);
            let err = table
                .read(&options)
                .await
                .err()
                .unwrap_or_else(|| panic!("a read must refuse half a custom delete marker"));
            assert_refused(err, &set);
        }
        let err = table
            .upsert([ordered_op_batch(vec![("b", 20, 200, "D")])])
            .await
            .err()
            .unwrap_or_else(|| panic!("a write must refuse half a custom delete marker"));
        assert_refused(err, &set);
    };

    let err = create()
        .with_option("hoodie.payload.delete.field", "op")
        .create()
        .await
        .err()
        .unwrap_or_else(|| panic!("create must refuse a delete field without a marker"));
    assert_refused(err, "hoodie.payload.delete.field=op");
    assert!(!dir.path().join(".hoodie/hoodie.properties").exists());

    let mut table = create().create().await.unwrap();
    table
        .append([ordered_op_batch(vec![
            ("a", 1, 100, "I"),
            ("b", 2, 100, "I"),
        ])])
        .await
        .unwrap();
    table
        .upsert([ordered_op_batch(vec![("a", 10, 150, "D")])])
        .await
        .unwrap();

    rewrite_table_props(dir.path(), &[], &[("hoodie.payload.delete.field", "op")]);
    let stored = Table::new(base_uri).await.unwrap();
    assert_reads_and_writes_refused(stored, "hoodie.payload.delete.field=op".to_string()).await;
    rewrite_table_props(dir.path(), &["hoodie.payload.delete.field"], &[]);

    let opened = Table::new_with_options(base_uri, [("hoodie.payload.delete.marker", "D")])
        .await
        .unwrap();
    assert_reads_and_writes_refused(opened, "hoodie.payload.delete.marker=D".to_string()).await;

    let table = Table::new(base_uri).await.unwrap();
    for (key, value) in [
        ("hoodie.payload.delete.field", "op"),
        ("hoodie.payload.delete.marker", "D"),
    ] {
        for version in ["1", "2"] {
            let options = ReadOptions::new()
                .with_hudi_option("hoodie.read.file.group.reader.version", version)
                .with_hudi_option(key, value);
            let err = table
                .read(&options)
                .await
                .err()
                .unwrap_or_else(|| panic!("a read must refuse half a custom delete marker"));
            assert_refused(err, &format!("{key}={value}"));
        }
    }
    let rows = table.read(&ReadOptions::new()).await.unwrap();
    assert_eq!(
        rows_by_id(&rows),
        vec![("a".to_string(), 10), ("b".to_string(), 2)]
    );

    // Append dispatches a version 6 table to its own path before the checks
    // every other write takes, so it must refuse half a marker there too,
    // before writing any file or pending commit.
    for (key, value) in [
        ("hoodie.payload.delete.field", "op"),
        ("hoodie.payload.delete.marker", "D"),
    ] {
        let v6_dir = tempdir().unwrap();
        std::fs::create_dir_all(v6_dir.path().join(".hoodie")).unwrap();
        std::fs::write(
            v6_dir.path().join(".hoodie/hoodie.properties"),
            [
                "hoodie.table.name=t",
                "hoodie.table.type=COPY_ON_WRITE",
                "hoodie.table.version=6",
                "hoodie.timeline.layout.version=1",
                "hoodie.populate.meta.fields=false",
                "hoodie.base.file.format=parquet",
                &format!("{key}={value}"),
            ]
            .join("\n"),
        )
        .unwrap();
        let mut v6_table = Table::new(v6_dir.path().to_str().unwrap()).await.unwrap();
        let err = v6_table
            .append([ordered_op_batch(vec![("a", 1, 100, "I")])])
            .await
            .err()
            .unwrap_or_else(|| {
                panic!("a version 6 append must refuse half a custom delete marker")
            });
        assert_refused(err, &format!("{key}={value}"));
        let mut listed: Vec<String> = std::fs::read_dir(v6_dir.path())
            .unwrap()
            .chain(std::fs::read_dir(v6_dir.path().join(".hoodie")).unwrap())
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        listed.sort();
        assert_eq!(listed, [".hoodie", "hoodie.properties"]);
    }
}

/// `(id, city, v, meta{ts})` rows, for tables ordered by the nested `meta.ts`.
fn nested_ordering_batch(rows: Vec<(&str, &str, &str, i64)>) -> RecordBatch {
    let ts_field = Arc::new(Field::new("ts", DataType::Int64, true));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("v", DataType::Utf8, false),
        Field::new(
            "meta",
            DataType::Struct(vec![ts_field.clone()].into()),
            true,
        ),
    ]));
    let meta = StructArray::from(vec![(
        ts_field,
        Arc::new(Int64Array::from(
            rows.iter().map(|row| row.3).collect::<Vec<_>>(),
        )) as Arc<dyn Array>,
    )]);
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
            Arc::new(meta),
        ],
    )
    .unwrap()
}

/// `(id, v)` for every row, sorted by id.
fn ids_and_values(batches: &[RecordBatch]) -> Vec<(String, String)> {
    let mut rows = Vec::new();
    for batch in batches {
        let column = |name| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone()
        };
        let (ids, values) = (column("id"), column("v"));
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row).to_string(), values.value(row).to_string()));
        }
    }
    rows.sort();
    rows
}

async fn create_nested_ordering_table(base_uri: &str, table_type: TableTypeValue) -> Table {
    Table::create(base_uri)
        .with_table_name("t")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["meta.ts"])
        .create()
        .await
        .unwrap()
}

/// A merge-on-read snapshot orders a log record against the base row by a
/// nested ordering field, on both readers. A delete block, which this writer
/// gives the default ordering value, applies; version 1 finds that block's
/// ordering column under the field's full dotted name.
#[tokio::test]
async fn test_merge_on_read_orders_by_nested_ordering_field() {
    let dir = tempdir().unwrap();
    let mut table =
        create_nested_ordering_table(dir.path().to_str().unwrap(), TableTypeValue::MergeOnRead)
            .await;
    table
        .append([nested_ordering_batch(vec![
            ("a", "sf", "x", 5),
            ("b", "sf", "x", 1),
            ("d", "sf", "x", 5),
        ])])
        .await
        .unwrap();
    table
        .upsert([nested_ordering_batch(vec![
            ("a", "sf", "y", 1),
            ("b", "sf", "y", 5),
        ])])
        .await
        .unwrap();
    table.delete("id = 'd'").await.unwrap();
    let expected = vec![
        ("a".to_string(), "x".to_string()),
        ("b".to_string(), "y".to_string()),
    ];
    for reader_version in ["2", "1"] {
        let options = ReadOptions::new().with_hudi_option(
            HudiReadConfig::FileGroupReaderVersion.as_ref(),
            reader_version,
        );
        let all = table.read(&options).await.unwrap();
        assert_eq!(ids_and_values(&all), expected, "reader {reader_version}");
        let projected = table
            .read(&options.with_projection(["id", "v"]))
            .await
            .unwrap();
        // The projection applies after the merge, so leaving out `meta` must not
        // change which row wins.
        assert_eq!(
            ids_and_values(&projected),
            expected,
            "reader {reader_version}, projection without meta"
        );
        assert!(projected.iter().all(|b| b.column_by_name("meta").is_none()));
    }
}

/// An upsert orders by a nested ordering field like a top-level one: among
/// duplicate keys in the incoming batch, and, on copy-on-write, against the
/// stored row.
#[tokio::test]
async fn test_upsert_orders_by_nested_ordering_field() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table =
            create_nested_ordering_table(dir.path().to_str().unwrap(), table_type.clone()).await;
        table
            .append([nested_ordering_batch(vec![("a", "sf", "x", 5)])])
            .await
            .unwrap();
        table
            .upsert([nested_ordering_batch(vec![
                ("a", "sf", "y", 1),
                ("c", "sf", "p", 7),
                ("c", "sf", "q", 3),
            ])])
            .await
            .unwrap();
        assert_eq!(
            ids_and_values(&table.read(&ReadOptions::new()).await.unwrap()),
            vec![
                ("a".to_string(), "x".to_string()),
                ("c".to_string(), "p".to_string()),
            ],
            "{table_type:?}"
        );
    }
}

/// A partial upsert that updates the struct holding the ordering field sets
/// that field, so it merges by event time; one that leaves the struct out
/// merges by commit time and keeps the stored ordering value.
#[tokio::test]
async fn test_partial_upsert_orders_by_nested_ordering_field_when_setting_its_struct() {
    let dir = tempdir().unwrap();
    let mut table =
        create_nested_ordering_table(dir.path().to_str().unwrap(), TableTypeValue::CopyOnWrite)
            .await;
    table
        .append([nested_ordering_batch(vec![("a", "sf", "x", 5)])])
        .await
        .unwrap();
    let partial = |columns: &[&str]| UpsertOptions {
        update_columns: Some(columns.iter().map(|c| c.to_string()).collect()),
        ..Default::default()
    };
    for (columns, value, ts, expected) in [
        (&["meta", "v"][..], "y", 1, "x"),
        (&["meta", "v"][..], "z", 9, "z"),
        (&["v"][..], "w", 1, "w"),
    ] {
        table
            .upsert_with(
                [nested_ordering_batch(vec![("a", "sf", value, ts)])],
                partial(columns),
            )
            .await
            .unwrap();
        assert_eq!(
            ids_and_values(&table.read(&ReadOptions::new()).await.unwrap()),
            vec![("a".to_string(), expected.to_string())],
            "update_columns {columns:?}"
        );
    }
}

/// A cross-partition update loses to the stored row by the nested ordering
/// field, as it does by a top-level one.
#[tokio::test]
async fn test_stale_partition_move_rejected_by_nested_ordering_field() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table =
            create_nested_ordering_table(dir.path().to_str().unwrap(), table_type.clone()).await;
        table
            .append([nested_ordering_batch(vec![("a", "sf", "x", 5)])])
            .await
            .unwrap();
        table
            .upsert([nested_ordering_batch(vec![("a", "nyc", "y", 3)])])
            .await
            .unwrap();
        let sf = table
            .read(
                &ReadOptions::new()
                    .with_filters([("city", "=", "sf")])
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            ids_and_values(&sf),
            vec![("a".to_string(), "x".to_string())],
            "{table_type:?}: stale move stays in sf"
        );
        table
            .upsert([nested_ordering_batch(vec![("a", "la", "z", 7)])])
            .await
            .unwrap();
        assert_eq!(
            ids_and_values(&table.read(&ReadOptions::new()).await.unwrap()),
            vec![("a".to_string(), "z".to_string())],
            "{table_type:?}: winning move"
        );
    }
}

/// A write to a table that still holds a METADATA_ONLY bootstrap skeleton is
/// refused before it fences an instant, so it leaves nothing pending behind.
#[tokio::test]
async fn writes_to_a_metadata_only_bootstrap_skeleton_are_refused_before_fencing() {
    use hudi_test::{SampleTable, TableFormat};

    let assert_refused = |err: CoreError, write: &str, format: TableFormat| match err {
        CoreError::Unsupported(msg) => assert!(
            msg.contains("bootstrap skeleton"),
            "{write} on {format:?}: the error must say why: {msg}"
        ),
        e => panic!("{write} on {format:?}: expected Unsupported, got {e:?}"),
    };
    let fixture = SampleTable::V9MetadataOnlyBootstrap;
    for &format in fixture.available_formats() {
        let path = fixture.path_fresh(format);
        let timeline = std::path::Path::new(&path).join(".hoodie/timeline");
        let instants = || {
            let mut names: Vec<String> = std::fs::read_dir(&timeline)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
                .collect();
            names.sort();
            names
        };
        let before = instants();

        let mut table = Table::new(&path).await.unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
            Field::new("region", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["b"])),
                Arc::new(Int64Array::from(vec![20])),
                Arc::new(StringArray::from(vec!["eu"])),
            ],
        )
        .unwrap();
        assert_refused(table.upsert([batch]).await.unwrap_err(), "upsert", format);
        if format == TableFormat::MorAvro {
            assert_refused(table.compact().await.unwrap_err(), "compaction", format);
        }
        assert_eq!(
            instants(),
            before,
            "a refused write on {format:?} must not leave an instant behind"
        );
    }
}

/// Filters joining two comparisons. Each used to parse as one comparison whose value
/// swallowed the rest, so `id != a AND value > 3` compared `id` with `a AND value > 3` and
/// matched every row.
const COMPOUND_FILTERS: [&str; 5] = [
    "id != a AND value > 3",
    "id != a && value > 3",
    "id != a and value > 3",
    "id NOT IN ('a') AND id IN ('b')",
    "id = a OR id = b",
];

const FIVE_ROWS: [(&str, i64); 5] = [("a", 1), ("b", 2), ("c", 3), ("d", 4), ("e", 5)];

async fn five_row_table(dir: &std::path::Path, table_type: &TableTypeValue) -> Table {
    let mut table = Table::create(dir.to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(table_type.clone())
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.append([batch(FIVE_ROWS.to_vec())]).await.unwrap();
    table
}

async fn assert_five_rows(table: &Table, context: &str) {
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let expected: Vec<(String, i64)> = FIVE_ROWS
        .iter()
        .map(|(id, v)| (id.to_string(), *v))
        .collect();
    assert_eq!(rows_by_id(&batches), expected, "{context}");
}

#[tokio::test]
async fn test_delete_refuses_compound_filter_and_deletes_nothing() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = five_row_table(dir.path(), &table_type).await;
        for filter in COMPOUND_FILTERS {
            let context = format!("{table_type:?} delete({filter})");
            let err = table.delete(filter).await.unwrap_err();
            assert!(
                matches!(&err, CoreError::Write(m) if m.contains("AND/OR are not supported")),
                "{context}: {err}"
            );
            assert_five_rows(&table, &context).await;
        }

        // A quoted value may hold the words and still names one value.
        let deleted = table.delete("id = 'a AND b'").await.unwrap();
        assert_eq!(deleted.num_deletes, 0, "{table_type:?}");
        let deleted = table.delete("id != a").await.unwrap();
        assert_eq!(deleted.num_deletes, 4, "{table_type:?}");
    }
}

#[tokio::test]
async fn test_update_refuses_compound_filter_and_updates_nothing() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = five_row_table(dir.path(), &table_type).await;
        for filter in COMPOUND_FILTERS {
            let context = format!("{table_type:?} update({filter})");
            let err = table.update(filter, set_value(0)).await.unwrap_err();
            assert!(
                matches!(&err, CoreError::Write(m) if m.contains("AND/OR are not supported")),
                "{context}: {err}"
            );
            assert_five_rows(&table, &context).await;
        }
    }
}

/// On a table that does not populate meta fields, a delete or update filtering on a
/// `_hoodie_*` column is refused rather than matching every row, as no file has the
/// column.
#[tokio::test]
async fn test_cow_filter_on_meta_field_refused_without_meta_fields() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_populates_meta_fields(false)
        .create()
        .await
        .unwrap();
    table
        .append([batch(vec![("a", 1), ("b", 2)])])
        .await
        .unwrap();
    let before = timelines_and_markers(dir.path());

    for field in ["_hoodie_record_key", "_hoodie_commit_time"] {
        let filter = format!("{field} = 'nope'");
        let err = table.update(&filter, set_value(99)).await.unwrap_err();
        assert!(
            matches!(&err, CoreError::Schema(message) if message.contains(field)),
            "update {filter}: {err:?}"
        );
    }
    let err = table
        .delete("_hoodie_commit_time = 'nope'")
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CoreError::Schema(message) if message.contains("_hoodie_commit_time")),
        "{err:?}"
    );

    // Refused before an instant is requested.
    assert_eq!(timelines_and_markers(dir.path()), before);
    let rows = rows_by_id(&table.read(&ReadOptions::new()).await.unwrap());
    assert_eq!(rows, vec![("a".to_string(), 1), ("b".to_string(), 2)]);
}

/// With meta fields populated, the same filters select only the rows they name.
#[tokio::test]
async fn test_cow_filter_on_meta_field_with_meta_fields() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();
    table
        .append([batch(vec![("a", 1), ("b", 2)])])
        .await
        .unwrap();

    let updated = table
        .update("_hoodie_record_key = 'a'", set_value(99))
        .await
        .unwrap();
    assert_eq!(updated.num_updates, 1);
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    assert_eq!(
        rows_by_id(&batches),
        vec![("a".to_string(), 99), ("b".to_string(), 2)]
    );

    let b_commit_time = batches
        .iter()
        .find_map(|batch| {
            let ids = batch
                .column_by_name("id")?
                .as_any()
                .downcast_ref::<StringArray>()?;
            let times = batch
                .column_by_name("_hoodie_commit_time")?
                .as_any()
                .downcast_ref::<StringArray>()?;
            (0..batch.num_rows())
                .find(|&row| ids.value(row) == "b")
                .map(|row| times.value(row).to_string())
        })
        .unwrap();
    let deleted = table
        .delete(&format!("_hoodie_commit_time = '{b_commit_time}'"))
        .await
        .unwrap();
    assert_eq!(deleted.num_deletes, 1);
    let rows = rows_by_id(&table.read(&ReadOptions::new()).await.unwrap());
    assert_eq!(rows, vec![("a".to_string(), 99)]);
}

/// Overwrites on a table without meta fields keep the record index in step:
/// the rows they write stay indexed and the rows they replace are dropped.
#[tokio::test]
async fn test_overwrites_without_meta_fields_keep_record_index_in_step() {
    for dynamic in [false, true] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_populates_meta_fields(false)
            .with_record_index_enabled(true)
            .create()
            .await
            .unwrap();
        table
            .append([partitioned_batch(vec![("a", "sf", 1), ("b", "sf", 2)])])
            .await
            .unwrap();
        let a = HoodieKey {
            record_key: "a".to_string(),
            partition_path: "city=sf".to_string(),
        };
        let replaced_file_id = match hudi_core::index::for_table_checked(&table).await {
            index @ hudi_core::index::TableIndex::Record(_) => index
                .tag_location(&table, std::slice::from_ref(&a))
                .await
                .unwrap()[&a]
                .as_ref()
                .unwrap()
                .file_id
                .clone(),
            _ => panic!("dynamic={dynamic}: the record index must be built after the append"),
        };
        let replacement = [partitioned_batch(vec![("a", "sf", 10), ("x", "sf", 11)])];
        if dynamic {
            table
                .dynamic_partition_overwrite(replacement)
                .await
                .unwrap();
        } else {
            table.overwrite(replacement).await.unwrap();
        }

        let keys: Vec<HoodieKey> = ["a", "b", "x"]
            .iter()
            .map(|key| HoodieKey {
                record_key: key.to_string(),
                partition_path: "city=sf".to_string(),
            })
            .collect();
        let index = hudi_core::index::for_table_checked(&table).await;
        assert!(
            matches!(index, hudi_core::index::TableIndex::Record(_)),
            "dynamic={dynamic}: the lookup must go through the record index"
        );
        let located = index.tag_location(&table, &keys).await.unwrap();
        let a_location = located[&keys[0]]
            .as_ref()
            .unwrap_or_else(|| panic!("dynamic={dynamic}: a was rewritten"));
        assert_ne!(
            a_location.file_id, replaced_file_id,
            "dynamic={dynamic}: a must point to the new file group"
        );
        assert!(
            located[&keys[1]].is_none(),
            "dynamic={dynamic}: b was replaced"
        );
        assert!(
            located[&keys[2]].is_some(),
            "dynamic={dynamic}: x was written"
        );
    }
}

#[tokio::test]
#[serial_test::serial]
async fn test_upsert_warns_on_non_global_index_type() {
    use std::sync::{Mutex, OnceLock};

    struct WarnCollector(Mutex<Vec<String>>);
    impl log::Log for WarnCollector {
        fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
            metadata.level() <= log::Level::Warn
        }
        fn log(&self, record: &log::Record<'_>) {
            if record.level() == log::Level::Warn {
                self.0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push(record.args().to_string());
            }
        }
        fn flush(&self) {}
    }

    static COLLECTOR: OnceLock<&'static WarnCollector> = OnceLock::new();
    let collector = *COLLECTOR.get_or_init(|| {
        let leaked: &'static WarnCollector =
            Box::leak(Box::new(WarnCollector(Mutex::new(Vec::new()))));
        let _ = log::set_logger(leaked);
        log::set_max_level(log::LevelFilter::Warn);
        leaked
    });

    let dir = tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();
    table
        .append([partitioned_batch(vec![("id1", "sf", 1)])])
        .await
        .unwrap();

    collector.0.lock().unwrap().clear();
    let mut simple = Table::new_with_options(uri, [("hoodie.index.type", "SIMPLE")])
        .await
        .unwrap();
    simple
        .upsert([partitioned_batch(vec![("id1", "la", 2)])])
        .await
        .unwrap();
    let warnings = collector.0.lock().unwrap().clone();
    assert!(
        warnings
            .iter()
            .any(|w| w.contains("hoodie.index.type=SIMPLE") && w.contains("non-global")),
        "expected non-global index warning, got {warnings:?}"
    );
    assert_eq!(
        rows_by_id(&simple.read(&ReadOptions::new()).await.unwrap()),
        vec![("id1".to_string(), 2)]
    );

    collector.0.lock().unwrap().clear();
    let mut global = Table::new_with_options(uri, [("hoodie.index.type", "GLOBAL_SIMPLE")])
        .await
        .unwrap();
    global
        .upsert([partitioned_batch(vec![("id1", "nyc", 3)])])
        .await
        .unwrap();
    let global_warnings = collector.0.lock().unwrap().clone();
    assert!(
        !global_warnings
            .iter()
            .any(|w| w.contains("hoodie.index.type")),
        "did not expect warning for GLOBAL_SIMPLE, got {global_warnings:?}"
    );
}

/// A copy-on-write upsert deletes the rows that carry the table's custom delete
/// marker (`hoodie.payload.delete.field` / `hoodie.payload.delete.marker`), as a
/// merge-on-read upsert does: a marked row of a stored key removes it, and a
/// marked row of a new key writes nothing. With event-time ordering, a marked
/// row that loses to the stored row leaves it in place.
#[tokio::test]
async fn test_copy_on_write_upsert_honors_custom_delete_marker() {
    for ordered in [false, true] {
        let dir = tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let mut builder = Table::create(base_uri)
            .with_table_name("t")
            .with_table_type(TableTypeValue::CopyOnWrite)
            .with_record_key_fields(["id"])
            .with_populates_meta_fields(true)
            .with_option("hoodie.payload.delete.field", "op")
            .with_option("hoodie.payload.delete.marker", "D");
        if ordered {
            builder = builder.with_ordering_fields(["event_time"]);
        }
        let mut table = builder.create().await.unwrap();
        table
            .append([ordered_op_batch(vec![
                ("a", 1, 100, "I"),
                ("b", 2, 100, "I"),
                ("c", 3, 100, "I"),
            ])])
            .await
            .unwrap();
        table
            .upsert([ordered_op_batch(vec![
                ("a", 10, 150, "D"),
                ("b", 20, 150, "U"),
                ("c", 30, 50, "D"),
                ("d", 40, 150, "D"),
            ])])
            .await
            .unwrap();

        // With event-time ordering, the delete of `c` is older than its stored row.
        let expected = if ordered {
            vec![("b".to_string(), 20), ("c".to_string(), 3)]
        } else {
            vec![("b".to_string(), 20)]
        };
        let reopened = Table::new(base_uri).await.unwrap();
        let rows = reopened.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(rows_by_id(&rows), expected, "ordered: {ordered}");
    }
}

/// Rows stored before the table had a custom delete marker are kept as they
/// are by a copy-on-write upsert, even when they hold the marker's value: only
/// an incoming row that carries it is a delete.
#[tokio::test]
async fn test_copy_on_write_upsert_keeps_stored_rows_holding_the_custom_marker() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("t")
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["event_time"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();
    table
        .append([ordered_op_batch(vec![
            ("a", 1, 100, "D"),
            ("b", 2, 100, "I"),
        ])])
        .await
        .unwrap();

    let mut table = Table::new_with_options(
        base_uri,
        [
            ("hoodie.payload.delete.field", "op"),
            ("hoodie.payload.delete.marker", "D"),
        ],
    )
    .await
    .unwrap();
    // The update of `a` is older than its stored row, so the stored row wins.
    table
        .upsert([ordered_op_batch(vec![
            ("a", 10, 50, "U"),
            ("b", 20, 150, "U"),
        ])])
        .await
        .unwrap();

    let rows = Table::new(base_uri)
        .await
        .unwrap()
        .read(&ReadOptions::new())
        .await
        .unwrap();
    assert_eq!(
        rows_by_id(&rows),
        vec![("a".to_string(), 1), ("b".to_string(), 20)]
    );
}

/// A partial copy-on-write upsert reads the custom delete marker from the
/// incoming row: a stored row that holds the marker's value and an incoming row
/// that leaves the marker column out of `update_columns` is an update, not a
/// delete.
#[tokio::test]
async fn test_copy_on_write_partial_upsert_reads_custom_marker_from_incoming_row() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("t")
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_populates_meta_fields(true)
        .create()
        .await
        .unwrap();
    table
        .append([ordered_op_batch(vec![
            ("a", 1, 100, "D"),
            ("b", 2, 100, "I"),
        ])])
        .await
        .unwrap();

    let mut table = Table::new_with_options(
        base_uri,
        [
            ("hoodie.payload.delete.field", "op"),
            ("hoodie.payload.delete.marker", "D"),
        ],
    )
    .await
    .unwrap();
    table
        .upsert_with(
            [ordered_op_batch(vec![("a", 10, 150, "U")])],
            UpsertOptions {
                update_columns: Some(vec!["value".to_string()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let rows = Table::new(base_uri)
        .await
        .unwrap()
        .read(&ReadOptions::new())
        .await
        .unwrap();
    assert_eq!(
        rows_by_id(&rows),
        vec![("a".to_string(), 10), ("b".to_string(), 2)]
    );
}

/// `Table::update` that sets the custom delete marker deletes the row on a
/// copy-on-write table without populated meta fields, taking the keys from the
/// record key fields.
#[tokio::test]
async fn test_copy_on_write_update_setting_custom_marker_without_meta_fields() {
    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("t")
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_populates_meta_fields(false)
        .with_option("hoodie.payload.delete.field", "op")
        .with_option("hoodie.payload.delete.marker", "D")
        .create()
        .await
        .unwrap();
    table
        .append([ordered_op_batch(vec![
            ("a", 1, 100, "I"),
            ("b", 2, 100, "I"),
        ])])
        .await
        .unwrap();

    let set_marker = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("op", DataType::Utf8, false)])),
        vec![Arc::new(StringArray::from(vec!["D"]))],
    )
    .unwrap();
    table.update("id = 'a'", set_marker).await.unwrap();

    let rows = Table::new(base_uri)
        .await
        .unwrap()
        .read(&ReadOptions::new())
        .await
        .unwrap();
    assert_eq!(rows_by_id(&rows), vec![("b".to_string(), 2)]);
}

/// In a partial copy-on-write upsert, an incoming custom delete marker deletes
/// a stored row only when `update_columns` holds the marker column. Otherwise
/// the row is updated, as Spark's `MERGE INTO` that sets only the value does.
/// A marked row of a key with no stored row writes nothing either way.
#[tokio::test]
async fn test_copy_on_write_partial_upsert_counts_custom_marker_only_when_updated() {
    for (update_columns, expected) in [
        (
            vec!["value"],
            vec![("a".to_string(), 10), ("b".to_string(), 2)],
        ),
        (vec!["value", "op"], vec![("b".to_string(), 2)]),
    ] {
        let dir = tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let mut table = Table::create(base_uri)
            .with_table_name("t")
            .with_table_type(TableTypeValue::CopyOnWrite)
            .with_record_key_fields(["id"])
            .with_populates_meta_fields(true)
            .with_option("hoodie.payload.delete.field", "op")
            .with_option("hoodie.payload.delete.marker", "D")
            .create()
            .await
            .unwrap();
        table
            .append([ordered_op_batch(vec![
                ("a", 1, 100, "I"),
                ("b", 2, 100, "I"),
            ])])
            .await
            .unwrap();
        let result = table
            .upsert_with(
                [ordered_op_batch(vec![
                    ("a", 10, 150, "D"),
                    ("c", 30, 150, "D"),
                ])],
                UpsertOptions {
                    update_columns: Some(update_columns.iter().map(|c| c.to_string()).collect()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        let sets_marker = update_columns.contains(&"op");
        assert_eq!(result.num_updates, usize::from(!sets_marker));

        let rows = Table::new(base_uri)
            .await
            .unwrap()
            .read(&ReadOptions::new())
            .await
            .unwrap();
        assert_eq!(rows_by_id(&rows), expected, "{update_columns:?}");
    }
}

/// The same holds when the partial upsert moves the row to another partition:
/// without the marker column in `update_columns` the row moves and keeps its
/// stored `op`, with it the row is deleted from its old partition.
#[tokio::test]
async fn test_copy_on_write_partial_upsert_custom_marker_on_a_partition_move() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
        Field::new("op", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
    ]));
    let batch = |rows: &[(&str, i64, &str, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
            ],
        )
        .unwrap()
    };
    for (update_columns, expected) in [
        (
            vec!["value", "city"],
            vec![("a", 10, "I", "ny"), ("b", 2, "I", "sf")],
        ),
        (vec!["value", "city", "op"], vec![("b", 2, "I", "sf")]),
    ] {
        let dir = tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let mut table = Table::create(base_uri)
            .with_table_name("t")
            .with_table_type(TableTypeValue::CopyOnWrite)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_populates_meta_fields(true)
            .with_option("hoodie.payload.delete.field", "op")
            .with_option("hoodie.payload.delete.marker", "D")
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[("a", 1, "I", "sf"), ("b", 2, "I", "sf")])])
            .await
            .unwrap();
        let result = table
            .upsert_with(
                [batch(&[("a", 10, "D", "ny")])],
                UpsertOptions {
                    update_columns: Some(update_columns.iter().map(|c| c.to_string()).collect()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let sets_marker = update_columns.contains(&"op");
        assert_eq!(result.num_updates, usize::from(!sets_marker));

        let batches = Table::new(base_uri)
            .await
            .unwrap()
            .read(&ReadOptions::new())
            .await
            .unwrap();
        let mut rows = Vec::new();
        for batch in &batches {
            let text = |name: &str| {
                let column = batch.column_by_name(name).unwrap();
                column.as_any().downcast_ref::<StringArray>().unwrap()
            };
            let values = batch.column_by_name("value").unwrap();
            let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
            for row in 0..batch.num_rows() {
                rows.push((
                    text("id").value(row),
                    values.value(row),
                    text("op").value(row),
                    text("city").value(row),
                ));
            }
        }
        rows.sort();
        assert_eq!(rows, expected, "{update_columns:?}");
    }
}
