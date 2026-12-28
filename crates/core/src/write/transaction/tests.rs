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

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::FutureExt;

use crate::config::table::TableTypeValue;
use crate::error::{CoreError, WriteConflictReason};
use crate::metadata::commit::HoodieCommitMetadata;
use crate::metadata::replace_commit::{
    HoodieReplaceCommitMetadata, HoodieRequestedReplaceMetadata,
};
use crate::storage::fault::{BeforeRequestStore, DeleteFails, FaultyPutStore, PutFault};
use crate::table::{QueryType, ReadOptions, Table};
use crate::write::heartbeat::{DETECT_WRITERS, store_policy};
use crate::write::{
    AppendHandle, CommitOptions, CreateHandle, MergeHandle, StartCommitOptions, WriteOperationType,
    WriteStatus,
};

/// Whether `error` is a write conflict for `reason` whose message holds each
/// of `parts`.
fn is_conflict(error: &CoreError, reason: WriteConflictReason, parts: &[&str]) -> bool {
    matches!(error, CoreError::WriteConflict { reason: r, message }
        if *r == reason && parts.iter().all(|part| message.contains(part)))
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

async fn create_table(dir: &Path, metadata: bool) -> Table {
    create_table_with(dir, metadata, true, TableTypeValue::CopyOnWrite).await
}

/// A table partitioned by `city`, or unpartitioned.
async fn create_table_with(
    dir: &Path,
    metadata: bool,
    partitioned: bool,
    table_type: TableTypeValue,
) -> Table {
    let builder = Table::create(dir.to_str().unwrap());
    create_table_from(builder, metadata, partitioned, table_type).await
}

/// [`create_table`] that stores the policy under which its writers, in any
/// process, detect each other.
async fn detecting_table(dir: &Path, metadata: bool) -> Table {
    create_table(dir, metadata).await;
    store_policy(dir, DETECT_WRITERS);
    Table::new(dir.to_str().unwrap()).await.unwrap()
}

async fn create_table_from(
    builder: crate::write::create::TableCreateBuilder,
    metadata: bool,
    partitioned: bool,
    table_type: TableTypeValue,
) -> Table {
    let partition_fields: &[&str] = if partitioned { &["city"] } else { &[] };
    builder
        .with_table_name("t")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(partition_fields.iter().copied())
        .with_metadata_table_enabled(metadata)
        .with_record_index_enabled(false)
        .with_column_stats_enabled(false)
        .create()
        .await
        .unwrap()
}

fn batch(city: &str, rows: &[(&str, i64)]) -> RecordBatch {
    let ids = Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef;
    RecordBatch::try_from_iter([
        ("_hoodie_record_key", ids.clone()),
        ("id", ids),
        ("city", Arc::new(StringArray::from(vec![city; rows.len()]))),
        (
            "value",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
        ),
    ])
    .unwrap()
}

fn delete_batch(keys: &[&str]) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "_hoodie_record_key",
            Arc::new(StringArray::from(keys.to_vec())) as ArrayRef,
        ),
        (
            "_hoodie_is_deleted",
            Arc::new(BooleanArray::from(vec![true; keys.len()])),
        ),
    ])
    .unwrap()
}

/// The partition of `city`'s rows, or the unpartitioned table's for `""`.
fn partition(city: &str) -> String {
    if city.is_empty() {
        String::new()
    } else {
        format!("city={city}")
    }
}

fn create_handle(table: &Table, instant: &str, city: &str, file_id: &str) -> CreateHandle {
    CreateHandle::builder(table.base_url().as_str())
        .with_resolved_options(table.hudi_options())
        .with_data_schema(schema())
        .with_instant_time(instant)
        .with_partition_path(partition(city))
        .with_file_id(file_id)
        .with_write_token("0-1-0")
        .with_task_partition_id(0)
        .build()
        .unwrap()
}

/// Marks and stages one new base file in `city`.
async fn stage(
    table: &Table,
    instant: &str,
    city: &str,
    file_id: &str,
    rows: &[(&str, i64)],
) -> WriteStatus {
    let mut handle = create_handle(table, instant, city, file_id);
    handle.create_marker().await.unwrap();
    handle.write(&batch(city, rows)).await.unwrap();
    handle.close().await.unwrap()
}

/// Marks and stages a rewrite of `base`, a file of the group in `city`.
async fn merge(
    table: &Table,
    instant: &str,
    city: &str,
    base: &str,
    rows: &[(&str, i64)],
) -> WriteStatus {
    merge_with_token(table, instant, city, base, "0-1-0", rows).await
}

async fn merge_with_token(
    table: &Table,
    instant: &str,
    city: &str,
    base: &str,
    token: &str,
    rows: &[(&str, i64)],
) -> WriteStatus {
    merge_batch(table, instant, city, base, token, &batch(city, rows))
        .await
        .unwrap()
}

/// [`merge_with_token`] of any batch; `None` for a no-op.
async fn merge_batch(
    table: &Table,
    instant: &str,
    city: &str,
    base: &str,
    token: &str,
    rows: &RecordBatch,
) -> Option<WriteStatus> {
    let mut handle = merge_handle(table, instant, city, base, token);
    handle.create_marker().await.unwrap();
    handle.write(rows).await.unwrap();
    handle.close().await.unwrap()
}

fn merge_handle(table: &Table, instant: &str, city: &str, base: &str, token: &str) -> MergeHandle {
    let file_id = base.rsplit_once('/').unwrap().1.split('_').next().unwrap();
    MergeHandle::builder(table.base_url().as_str())
        .with_resolved_options(table.hudi_options())
        .with_data_schema(schema())
        .with_instant_time(instant)
        .with_partition_path(format!("city={city}"))
        .with_file_id(file_id)
        .with_write_token(token)
        .with_task_partition_id(0)
        .with_file_slice(Some(base), &[])
        .build()
        .unwrap()
}

/// A merge handle for the first flush into a group with no base file.
fn empty_group_handle(table: &Table, instant: &str, city: &str, file_id: &str) -> MergeHandle {
    MergeHandle::builder(table.base_url().as_str())
        .with_resolved_options(table.hudi_options())
        .with_data_schema(schema())
        .with_instant_time(instant)
        .with_partition_path(format!("city={city}"))
        .with_file_id(file_id)
        .with_write_token("0-1-0")
        .with_task_partition_id(0)
        .with_empty_file_group()
        .build()
        .unwrap()
}

fn path(status: &WriteStatus) -> String {
    status.stat().path.clone().unwrap()
}

fn file_name(path: &str) -> &str {
    path.rsplit_once('/').map_or(path, |(_, name)| name)
}

/// The instant that wrote the base file at `path`.
fn instant_of(path: &str) -> String {
    let (_, instant) = file_name(path).rsplit_once('_').unwrap();
    instant.split('.').next().unwrap().to_string()
}

/// The completion time of the completed `instant`.
fn completion_time(dir: &Path, instant: &str) -> String {
    let name = &completed_files(dir, instant)[0];
    let (_, completion) = name.split_once('_').unwrap();
    completion.split('.').next().unwrap().to_string()
}

fn commit_metadata(dir: &Path, instant: &str) -> HoodieCommitMetadata {
    let completed = dir
        .join(".hoodie/timeline")
        .join(&completed_files(dir, instant)[0]);
    HoodieCommitMetadata::from_avro_bytes(&std::fs::read(completed).unwrap()).unwrap()
}

/// `(id, value)` of every row a fresh handle reads, sorted.
async fn rows(dir: &Path) -> Vec<(String, i64)> {
    rows_with(dir, &ReadOptions::new()).await
}

/// `(id, value)` of every row a fresh handle reads with `options`, sorted.
async fn rows_with(dir: &Path, options: &ReadOptions) -> Vec<(String, i64)> {
    let table = Table::new(dir.to_str().unwrap()).await.unwrap();
    let mut rows = Vec::new();
    for batch in table.read(options).await.unwrap() {
        let ids = arrow_cast::cast(batch.column_by_name("id").unwrap(), &DataType::Utf8).unwrap();
        let ids = ids.as_any().downcast_ref::<StringArray>().unwrap();
        let values = batch.column_by_name("value").unwrap();
        let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row).to_string(), values.value(row)));
        }
    }
    rows.sort();
    rows
}

fn expected(rows: &[(&str, i64)]) -> Vec<(String, i64)> {
    let mut rows: Vec<_> = rows.iter().map(|(id, v)| (id.to_string(), *v)).collect();
    rows.sort();
    rows
}

async fn markers(table: &Table, instant: &str) -> Vec<String> {
    crate::write::markers::read_markers(&table.file_system_view.storage, instant)
        .await
        .unwrap()
}

/// Names in the timeline under `timeline` that belong to `instant`.
fn instant_files(timeline: &Path, instant: &str) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(timeline) else {
        return Vec::new();
    };
    let mut names: Vec<String> = entries
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| {
            name.starts_with(&format!("{instant}_")) || name.starts_with(&format!("{instant}."))
        })
        .collect();
    names.sort();
    names
}

/// The completed commit or replacecommit file of `instant`.
fn completed_files(dir: &Path, instant: &str) -> Vec<String> {
    instant_files(&dir.join(".hoodie/timeline"), instant)
        .into_iter()
        .filter(|name| {
            name.contains('_') && (name.ends_with(".commit") || name.ends_with(".replacecommit"))
        })
        .collect()
}

fn metadata_instant_files(dir: &Path, instant: &str) -> Vec<String> {
    instant_files(&dir.join(".hoodie/metadata/.hoodie/timeline"), instant)
}

/// Timeline files and log files of `instant` in the metadata table.
fn metadata_writes(dir: &Path, instant: &str) -> Vec<String> {
    let mut names = metadata_instant_files(dir, instant);
    let metadata = dir.join(".hoodie/metadata");
    for partition in std::fs::read_dir(&metadata).into_iter().flatten() {
        let partition = partition.unwrap();
        if partition.file_name() == ".hoodie" || !partition.path().is_dir() {
            continue;
        }
        for file in std::fs::read_dir(partition.path()).unwrap() {
            let name = file.unwrap().file_name().to_string_lossy().into_owned();
            if name.contains(&format!("_{instant}.log.")) {
                names.push(name);
            }
        }
    }
    names
}

fn completed_metadata_commits(dir: &Path, instant: &str) -> usize {
    metadata_instant_files(dir, instant)
        .iter()
        .filter(|name| name.contains('_') && name.ends_with(".deltacommit"))
        .count()
}

fn set_store(table: &mut Table, store: Arc<dyn object_store::ObjectStore>) {
    let storage = table.file_system_view.storage.clone();
    table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store,
        storage.hudi_configs.clone(),
    );
}

/// Commits one base file with `a` and `b` in `city=sf`, returning its path.
async fn commit_base(table: &mut Table) -> String {
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(table, &instant, "sf", "group-0", &[("a", 1), ("b", 2)]).await;
    let base = path(&status);
    table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap();
    base
}

/// Commits one new base file in `city`, returning its instant.
async fn commit_file(table: &mut Table, city: &str, file_id: &str, rows: &[(&str, i64)]) -> String {
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(table, &instant, city, file_id, rows).await;
    table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap();
    instant
}

/// Rollback plans stored on the timeline, completed or not.
fn rollback_plans(dir: &Path) -> usize {
    std::fs::read_dir(dir.join(".hoodie/timeline"))
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().ends_with(".rollback.requested")
        })
        .count()
}

/// Two open instants both stay pending; each commit is readable, with exact
/// rows through the storage listing and the metadata table's `files`
/// partition, and leaves no markers.
#[tokio::test]
async fn test_commit_two_open_instants_readable_without_markers() {
    for metadata in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let first = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let second = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        assert_eq!(
            table.pending_commits().await.unwrap(),
            [first.as_str(), second.as_str()]
        );

        let statuses = vec![
            stage(&table, &first, "sf", "group-0", &[("a", 1), ("b", 2)]).await,
            stage(&table, &first, "nyc", "group-1", &[("c", 3)]).await,
        ];
        let result = table
            .commit(&first, statuses, &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert_eq!(result.requested_time.as_deref(), Some(first.as_str()));
        assert!(result.completion_time.is_some());
        assert_eq!((result.num_writes, result.num_inserts), (3, 3));
        let operation = commit_metadata(dir.path(), &first).operation_type;
        assert_eq!(operation.as_deref(), Some("INSERT"));
        assert_eq!(markers(&table, &first).await, Vec::<String>::new());
        for city in ["sf", "nyc"] {
            let metafile = format!("city={city}/.hoodie_partition_metadata");
            assert!(dir.path().join(metafile).exists());
        }
        assert_eq!(table.pending_commits().await.unwrap(), [second.as_str()]);

        let statuses = vec![stage(&table, &second, "sf", "group-2", &[("d", 4)]).await];
        table
            .commit(&second, statuses, &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2), ("c", 3), ("d", 4)]),
            "metadata table enabled: {metadata}"
        );
        assert!(table.pending_commits().await.unwrap().is_empty());
    }
}

/// A file that was marked and staged but left out of the commit, as a failed
/// flush's is, is deleted and never read.
#[tokio::test]
async fn test_commit_marked_file_without_status_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let kept = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
    let dropped = dir.path().join(path(
        &stage(&table, &instant, "sf", "group-1", &[("b", 2)]).await,
    ));
    assert!(dropped.exists());

    table
        .commit(&instant, vec![kept], &schema(), &CommitOptions::default())
        .await
        .unwrap();
    assert!(!dropped.exists());
    assert!(markers(&table, &instant).await.is_empty());
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
}

/// A merge rewrites a committed file group: the rows carry the update, and
/// the commit is an UPSERT whose stat names the base file it merged from.
#[tokio::test]
async fn test_commit_merge_handle_updates_rows_as_upsert() {
    for metadata in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let base = commit_base(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = merge(&table, &instant, "sf", &base, &[("a", 10), ("c", 3)]).await;
        let result = table
            .commit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert_eq!((result.num_updates, result.num_inserts), (1, 1));
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 10), ("b", 2), ("c", 3)]),
            "metadata table enabled: {metadata}"
        );

        let metadata = commit_metadata(dir.path(), &instant);
        assert_eq!(metadata.operation_type.as_deref(), Some("UPSERT"));
        let stats: Vec<_> = metadata.iter_write_stats().map(|(_, stat)| stat).collect();
        assert_eq!(stats.len(), 1);
        assert_eq!(stats[0].prev_base_file.as_deref(), Some(file_name(&base)));
    }
}

/// Two merge flushes into one file group in one instant commit as one stat:
/// the second flush's file with both updates and its own size, merged from
/// the committed base, while the first flush's file is deleted.
#[tokio::test]
async fn test_commit_two_merge_flushes_keeps_last_file() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let base = commit_base(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let first = merge(&table, &instant, "sf", &base, &[("a", 10)]).await;
        let second = merge(&table, &instant, "sf", &path(&first), &[("b", 20)]).await;
        let (first_path, second_path) = (path(&first), path(&second));
        assert_ne!(first_path, second_path);

        let result = table
            .commit(
                &instant,
                vec![first, second],
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!((result.num_inserts, result.num_updates), (0, 2), "{ctx}");
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 10), ("b", 20)]),
            "{ctx}"
        );
        assert!(!dir.path().join(&first_path).exists(), "{ctx}");
        let size = std::fs::metadata(dir.path().join(&second_path))
            .unwrap()
            .len();
        let metadata = commit_metadata(dir.path(), &instant);
        let stats: Vec<_> = metadata.iter_write_stats().map(|(_, stat)| stat).collect();
        assert_eq!(stats.len(), 1, "{ctx}");
        assert_eq!(
            stats[0].path.as_deref(),
            Some(second_path.as_str()),
            "{ctx}"
        );
        assert_eq!(stats[0].file_size_in_bytes, Some(size as i64), "{ctx}");
        assert_eq!(
            stats[0].prev_base_file.as_deref(),
            Some(file_name(&base)),
            "{ctx}"
        );
        assert_eq!(
            stats[0].prev_commit.as_deref(),
            Some(instant.as_str()),
            "{ctx}"
        );
    }
}

/// Flushes into a file group with no base file, beside a merge of a committed
/// group in the partition, commit or recommit as one stat that creates the
/// group: the last flush's file, no `prevBaseFile`, and the flushes' summed
/// counts, while the superseded file is deleted. An earlier flush that ends
/// with every key deleted leaves only its marker, and the next one reuses it.
#[tokio::test]
async fn test_commit_empty_group_flushes_keeps_last_file() {
    for (metadata, recommit) in [(false, false), (true, false), (false, true), (true, true)] {
        let ctx = format!("metadata table enabled: {metadata}, recommit: {recommit}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let base = commit_base(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let rewrite = merge(&table, &instant, "sf", &base, &[("a", 10)]).await;
        let mut deletes = empty_group_handle(&table, &instant, "sf", "group-1");
        deletes.create_marker().await.unwrap();
        deletes.write(&delete_batch(&["x"])).await.unwrap();
        assert!(deletes.close().await.unwrap().is_none(), "{ctx}");
        let mut handle = empty_group_handle(&table, &instant, "sf", "group-1");
        handle
            .write(&batch("sf", &[("w", 1), ("w", 2), ("x", 1), ("y", 3)]))
            .await
            .unwrap();
        let first = handle.close().await.unwrap().unwrap();
        let first_path = path(&first);
        assert_eq!(first.stat().prev_commit.as_deref(), Some("null"), "{ctx}");
        let mut handle = merge_handle(&table, &instant, "sf", &first_path, "0-1-0");
        handle
            .write(&batch("sf", &[("y", 30), ("z", 4)]))
            .await
            .unwrap();
        handle.write(&delete_batch(&["x"])).await.unwrap();
        let second = handle.close().await.unwrap().unwrap();
        let second_path = path(&second);

        let statuses = vec![rewrite, first, second];
        let options = CommitOptions::default();
        let result = if recommit {
            table
                .recommit(&instant, statuses, &schema(), &options)
                .await
        } else {
            table.commit(&instant, statuses, &schema(), &options).await
        }
        .unwrap();
        assert_eq!(
            (result.num_inserts, result.num_updates, result.num_deletes),
            (4, 2, 1),
            "{ctx}"
        );
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 10), ("b", 2), ("w", 2), ("y", 30), ("z", 4)]),
            "{ctx}"
        );
        assert!(!dir.path().join(&first_path).exists(), "{ctx}");
        assert!(markers(&table, &instant).await.is_empty(), "{ctx}");
        let metadata = commit_metadata(dir.path(), &instant);
        let stats: Vec<_> = metadata
            .iter_write_stats()
            .map(|(_, stat)| stat)
            .filter(|stat| stat.file_id.as_deref() == Some("group-1"))
            .collect();
        assert_eq!(stats.len(), 1, "{ctx}");
        assert_eq!(
            stats[0].path.as_deref(),
            Some(second_path.as_str()),
            "{ctx}"
        );
        assert_eq!(stats[0].prev_base_file, None, "{ctx}");
        assert_eq!(
            stats[0].prev_commit.as_deref(),
            Some(instant.as_str()),
            "{ctx}"
        );
    }
}

/// An empty-group flush into a group that has a committed base file would hide
/// that file's rows, so its commit is refused, with or without a merge of
/// another group in the partition, and the instant stays inflight.
#[tokio::test]
async fn test_commit_empty_group_over_committed_group_conflicts() {
    for with_merge in [false, true] {
        let ctx = format!("merge in the partition: {with_merge}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), true).await;
        let base = commit_base(&mut table).await;
        commit_file(&mut table, "sf", "group-1", &[("x", 1)]).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let mut handle = empty_group_handle(&table, &instant, "sf", "group-1");
        handle.write(&batch("sf", &[("y", 2)])).await.unwrap();
        let mut statuses = vec![handle.close().await.unwrap().unwrap()];
        if with_merge {
            statuses.push(merge(&table, &instant, "sf", &base, &[("a", 10)]).await);
        }

        let error = table
            .commit(&instant, statuses, &schema(), &CommitOptions::default())
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("conflicts with"), "{ctx}: {error}");
        assert!(error.contains("group-1"), "{ctx}: {error}");
        assert_eq!(table.pending_commits().await.unwrap(), [instant], "{ctx}");
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2), ("x", 1)]),
            "{ctx}"
        );
    }
}

/// Statuses of one file group that do not chain in flush order, reversed or
/// both merged from the same base, are refused before anything is deleted,
/// and the instant then commits from the statuses in order.
#[tokio::test]
async fn test_commit_unchained_statuses_fails_and_keeps_files() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let base = commit_base(&mut table).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let first = merge(&table, &instant, "sf", &base, &[("a", 10)]).await;
    let second = merge(&table, &instant, "sf", &path(&first), &[("b", 20)]).await;
    let sibling = merge_with_token(&table, &instant, "sf", &base, "0-2-0", &[("b", 30)]).await;

    let unchained = [
        vec![second.clone(), first.clone()],
        vec![first.clone(), sibling.clone()],
    ];
    for statuses in unchained {
        let error = table
            .commit(&instant, statuses, &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("flush order"), "{error}");
        for status in [&first, &second, &sibling] {
            assert!(dir.path().join(path(status)).exists(), "{}", path(status));
        }
    }
    assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
    table
        .commit(
            &instant,
            vec![first, second],
            &schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(rows(dir.path()).await, expected(&[("a", 10), ("b", 20)]));
    assert!(!dir.path().join(path(&sibling)).exists());
}

/// A status staged under another instant is refused, and its file kept.
#[tokio::test]
async fn test_commit_status_of_other_instant_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let other = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(&table, &other, "sf", "group-0", &[("a", 1)]).await;
    let error = table
        .commit(
            &instant,
            vec![status.clone()],
            &schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("another instant"), "{error}");
    assert!(dir.path().join(path(&status)).exists());
    assert_eq!(
        table.pending_commits().await.unwrap(),
        [instant.as_str(), other.as_str()]
    );
}

/// Open instants that merge the same file group conflict with the one that
/// commits first: a merge from the same base, an insert into that group, and
/// an older instant's merge from the newer one's file all fail and stay
/// inflight, leaving nothing in the metadata table.
#[tokio::test]
async fn test_commit_overlapping_merge_conflicts_stays_inflight() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let base = commit_base(&mut table).await;
        let older = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let first = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let second = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let third = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let first_status = merge(&table, &first, "sf", &base, &[("a", 10)]).await;
        let second_status = merge(&table, &second, "sf", &base, &[("b", 20)]).await;
        let third_status = stage(&table, &third, "sf", "group-0", &[("c", 3)]).await;
        let first_name = file_name(&path(&first_status)).to_string();
        table
            .commit(
                &first,
                vec![first_status],
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap();
        // A merge handle refuses a newer base, so the checkpoint is edited.
        let mut older_status =
            serde_json::to_value(merge(&table, &older, "sf", &base, &[("d", 4)]).await).unwrap();
        older_status["stat"]["prevBaseFile"] = first_name.clone().into();
        let older_status: WriteStatus = serde_json::from_value(older_status).unwrap();

        let merged = "conflicts with a later commit to file group 'group-0'".to_string();
        let newer_base = format!("was merged from {first_name}, which {first} wrote");
        let created =
            format!("conflicts with commit {first}, which also wrote file group 'group-0'");
        for (instant, status, refusal) in [
            (&second, second_status, &merged),
            (&third, third_status, &created),
            (&older, older_status, &newer_base),
        ] {
            let error = table
                .commit(instant, vec![status], &schema(), &CommitOptions::default())
                .await
                .unwrap_err();
            assert!(
                is_conflict(
                    &error,
                    WriteConflictReason::ConflictingWrite,
                    &[refusal.as_str()]
                ),
                "{ctx}: {error}"
            );
            assert_eq!(
                metadata_writes(dir.path(), instant),
                Vec::<String>::new(),
                "{ctx}"
            );
        }
        assert_eq!(
            table.pending_commits().await.unwrap(),
            [older.as_str(), second.as_str(), third.as_str()],
            "{ctx}"
        );
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 10), ("b", 2)]),
            "{ctx}"
        );
    }
}

/// Insert-only commits into a partition of many files list it once per table
/// handle, and refuse a new file group whose ID a commit completed before or
/// after the instant started already wrote, which would hide that group's
/// rows; a merge into the partition lists it.
#[tokio::test]
async fn test_commit_insert_only_lists_partition_once() {
    use crate::storage::counting::CountingObjectStore;
    use crate::table::builder::TableBuilder;
    use object_store::local::LocalFileSystem;

    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = detecting_table(dir.path(), metadata).await;
        let base = commit_base(&mut table).await;
        for (n, key) in ["x1", "x2", "x3"].into_iter().enumerate() {
            let instant = table
                .start_commit(WriteOperationType::Upsert)
                .await
                .unwrap();
            let status = stage(&table, &instant, "sf", &format!("group-x{n}"), &[(key, 0)]).await;
            table
                .commit(&instant, vec![status], &schema(), &CommitOptions::default())
                .await
                .unwrap();
        }
        let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
        let mut table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
            .with_object_store(store)
            .with_hudi_options([SLOW_HEARTBEAT])
            .build()
            .await
            .unwrap();
        let lists_partition = |from: usize| {
            counts.listed_prefixes()[from..]
                .iter()
                .any(|prefix| !prefix.contains(".hoodie") && prefix.ends_with("city=sf"))
        };
        let refused = |error: crate::error::CoreError, file_id: &str| {
            assert!(
                is_conflict(
                    &error,
                    WriteConflictReason::ConflictingWrite,
                    &[
                        &format!("file group '{file_id}'"),
                        "that this commit creates"
                    ]
                ),
                "{ctx}: {error}"
            );
        };

        let first = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let second = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let first_status = stage(&table, &first, "sf", "group-new", &[("c", 3)]).await;
        let second_status = stage(&table, &second, "sf", "group-new", &[("d", 4)]).await;
        let from = counts.listed_prefixes().len();
        table
            .commit(
                &first,
                vec![first_status],
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap();
        assert!(lists_partition(from), "{ctx}");

        let from = counts.listed_prefixes().len();
        let error = table
            .commit(
                &second,
                vec![second_status],
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap_err();
        refused(error, "group-new");
        let reuse = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &reuse, "sf", "group-0", &[("e", 5)]).await;
        let error = table
            .commit(&reuse, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        refused(error, "group-0");
        let fresh = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &fresh, "sf", "group-fresh", &[("f", 6)]).await;
        table
            .commit(&fresh, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert!(!lists_partition(from), "{ctx}");
        assert_eq!(
            rows(dir.path()).await,
            expected(&[
                ("a", 1),
                ("b", 2),
                ("c", 3),
                ("f", 6),
                ("x1", 0),
                ("x2", 0),
                ("x3", 0)
            ]),
            "{ctx}"
        );

        let merged = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = merge(&table, &merged, "sf", &base, &[("a", 10)]).await;
        let from = counts.listed_prefixes().len();
        table
            .commit(&merged, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert!(lists_partition(from), "{ctx}");

        // Another handle's write rolls back the pending instants once their
        // heartbeats expire, which can remove files, so the next insert-only
        // commit lists again.
        for pending in [&second, &reuse] {
            age_heartbeat(dir.path(), pending);
        }
        let rows = RecordBatch::try_from_iter([
            ("id", Arc::new(StringArray::from(vec!["n"])) as ArrayRef),
            ("city", Arc::new(StringArray::from(vec!["nyc"])) as ArrayRef),
            ("value", Arc::new(Int64Array::from(vec![7])) as ArrayRef),
        ])
        .unwrap();
        let mut other = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        other.dynamic_partition_overwrite([rows]).await.unwrap();
        let last = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &last, "sf", "group-last", &[("g", 8)]).await;
        let from = counts.listed_prefixes().len();
        table
            .commit(&last, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert!(lists_partition(from), "{ctx}");
    }
}

/// An instant that is pending when a handle lists the partition, then
/// completes and is archived before the next commit, still counts: a new file
/// group that reuses its file ID is refused instead of hiding its rows.
#[tokio::test]
async fn test_commit_reuse_of_file_id_archived_since_listing_refused() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        create_table(dir.path(), metadata).await;
        let keep = [
            ("hoodie.keep.min.commits", "1"),
            ("hoodie.keep.max.commits", "1"),
            ("hoodie.metadata.compact.max.delta.commits", "1"),
        ];
        let mut table = Table::new_with_options(dir.path().to_str().unwrap(), keep)
            .await
            .unwrap();
        let first = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let second = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let first_status = stage(&table, &first, "sf", "group-f", &[("a", 1)]).await;
        let second_status = stage(&table, &second, "sf", "group-g", &[("b", 2)]).await;
        table
            .commit(
                &second,
                vec![second_status],
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap();
        table
            .commit(
                &first,
                vec![first_status],
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap();
        // The metadata table compacts once nothing is pending, and the next
        // commit archives what that compaction holds. It goes through another
        // handle, so `table` does not see `first` complete.
        let mut other = Table::new_with_options(dir.path().to_str().unwrap(), keep)
            .await
            .unwrap();
        commit_file(&mut other, "sf", "group-h", &[("d", 4)]).await;
        assert!(completed_files(dir.path(), &first).is_empty(), "{ctx}");

        let reuse = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &reuse, "sf", "group-f", &[("c", 3)]).await;
        let error = table
            .commit(&reuse, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        assert!(
            is_conflict(
                &error,
                WriteConflictReason::ConflictingWrite,
                &["file group 'group-f'", "that this commit creates"]
            ),
            "{ctx}: {error}"
        );
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2), ("d", 4)]),
            "{ctx}"
        );
    }
}

/// With keep 1/1, archival stops at the last completed commit before a
/// pending staged instant: the commit before that one is archived, it and the
/// commits completed after the pending instant stay active, and a read
/// excludes the pending instant's file.
#[tokio::test]
async fn test_commit_archival_held_back_by_pending_instant() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        create_table(dir.path(), metadata).await;
        // Archival needs a metadata compaction to have run after a commit.
        let compact = [("hoodie.metadata.compact.max.delta.commits", "1")];
        let mut table = Table::new_with_options(dir.path().to_str().unwrap(), compact)
            .await
            .unwrap();
        let oldest = commit_file(&mut table, "sf", "group-0", &[("a", 1)]).await;
        let before_pending = commit_file(&mut table, "sf", "group-1", &[("b", 2)]).await;
        let keep = [
            ("hoodie.keep.min.commits", "1"),
            ("hoodie.keep.max.commits", "1"),
        ];
        let mut table = Table::new_with_options(dir.path().to_str().unwrap(), keep)
            .await
            .unwrap();
        let pending = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let staged = path(&stage(&table, &pending, "nyc", "group-x", &[("x", 9)]).await);
        let later = [
            commit_file(&mut table, "nyc", "group-y", &[("c", 3)]).await,
            commit_file(&mut table, "nyc", "group-z", &[("d", 4)]).await,
        ];

        assert!(completed_files(dir.path(), &oldest).is_empty(), "{ctx}");
        for active in std::iter::once(&before_pending).chain(&later) {
            assert_eq!(
                completed_files(dir.path(), active).len(),
                1,
                "{ctx}: {active}"
            );
        }
        assert_eq!(
            table.pending_commits().await.unwrap(),
            [pending.as_str()],
            "{ctx}"
        );
        assert!(dir.path().join(&staged).exists(), "{ctx}");
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2), ("c", 3), ("d", 4)]),
            "{ctx}"
        );
    }
}

/// When a handle cannot read the metadata of a commit that completed since it
/// cached a partition, it lists the partition again rather than skip that
/// commit's file groups.
#[tokio::test]
async fn test_commit_unreadable_commit_metadata_lists_again() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &instant, "sf", "group-a", &[("a", 1)]).await;
        table
            .commit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap();

        let mut other = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let written = other
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&other, &written, "sf", "group-x", &[("x", 2)]).await;
        other
            .commit(&written, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap();
        // A later commit elsewhere, whose metadata the next commit reads for
        // the table schema.
        commit_file(&mut other, "nyc", "group-n", &[("n", 4)]).await;
        let completed = dir
            .path()
            .join(".hoodie/timeline")
            .join(&completed_files(dir.path(), &written)[0]);
        std::fs::write(completed, "not avro").unwrap();

        let reuse = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &reuse, "sf", "group-x", &[("y", 3)]).await;
        let error = table
            .commit(&reuse, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        assert!(
            is_conflict(
                &error,
                WriteConflictReason::ConflictingWrite,
                &["which also wrote file group 'group-x'"]
            ),
            "{ctx}: {error}"
        );
    }
}

/// A merge into a file group that a completed replacecommit retired, from a
/// base file the replacecommit left on storage, conflicts and stays inflight,
/// leaving nothing in the metadata table.
#[tokio::test]
async fn test_commit_merge_into_replaced_file_group_conflicts() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let base = commit_base(&mut table).await;
        let ids = Arc::new(StringArray::from(vec!["a"])) as ArrayRef;
        let overwrite = RecordBatch::try_from_iter([
            ("id", ids),
            ("city", Arc::new(StringArray::from(vec!["sf"])) as ArrayRef),
            ("value", Arc::new(Int64Array::from(vec![100])) as ArrayRef),
        ])
        .unwrap();
        table
            .dynamic_partition_overwrite([overwrite])
            .await
            .unwrap();
        assert!(dir.path().join(&base).exists(), "{ctx}");

        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = merge(&table, &instant, "sf", &base, &[("b", 20)]).await;
        let error = table
            .commit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        assert!(
            is_conflict(
                &error,
                WriteConflictReason::ConflictingWrite,
                &["conflicts with a later commit"]
            ),
            "{ctx}: {error}"
        );
        assert_eq!(
            metadata_writes(dir.path(), &instant),
            Vec::<String>::new(),
            "{ctx}"
        );
        assert_eq!(
            table.pending_commits().await.unwrap(),
            [instant.as_str()],
            "{ctx}"
        );
        assert_eq!(rows(dir.path()).await, expected(&[("a", 100)]), "{ctx}");
    }
}

/// A checkpoint log that repeats statuses recommits them once each, while two
/// different statuses of one file are refused.
#[tokio::test]
async fn test_recommit_repeated_status_counts_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), true).await;
    let base = commit_base(&mut table).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let created = stage(&table, &instant, "nyc", "group-1", &[("c", 3)]).await;
    let first = merge(&table, &instant, "sf", &base, &[("a", 10)]).await;
    let second = merge(&table, &instant, "sf", &path(&first), &[("b", 20)]).await;

    let mut different = serde_json::to_value(&created).unwrap();
    different["stat"]["numWrites"] = 2.into();
    let different: WriteStatus = serde_json::from_value(different).unwrap();
    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let error = table
        .recommit(
            &instant,
            vec![created.clone(), different],
            &schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("two different write statuses"),
        "{error}"
    );

    let statuses = vec![
        created.clone(),
        first.clone(),
        created,
        first.clone(),
        second.clone(),
        second,
    ];
    let result = table
        .recommit(&instant, statuses, &schema(), &CommitOptions::default())
        .await
        .unwrap();
    assert_eq!((result.num_inserts, result.num_updates), (1, 2));
    assert_eq!(
        rows(dir.path()).await,
        expected(&[("a", 10), ("b", 20), ("c", 3)])
    );
    assert!(!dir.path().join(path(&first)).exists());
}

/// After a conflict with the metadata table on, rolling the instant back
/// deletes its files and leaves a readable table with one completed metadata
/// table deltacommit for the instant that committed.
#[tokio::test]
async fn test_commit_abandon_after_conflict_reads_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), true).await;
    let base = commit_base(&mut table).await;
    let first = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let second = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let first_status = merge(&table, &first, "sf", &base, &[("a", 10)]).await;
    let second_status = merge(&table, &second, "sf", &base, &[("b", 20)]).await;
    let second_path = path(&second_status);
    table
        .commit(
            &first,
            vec![first_status],
            &schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap();
    table
        .commit(
            &second,
            vec![second_status],
            &schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap_err();

    assert!(table.rollback(&second).await.unwrap());
    assert!(!dir.path().join(second_path).exists());
    assert_eq!(rows(dir.path()).await, expected(&[("a", 10), ("b", 2)]));
    assert_eq!(completed_metadata_commits(dir.path(), &first), 1);
    assert_eq!(completed_metadata_commits(dir.path(), &second), 0);
}

/// An instant that another writer rolls back, or another handle completes,
/// after this commit's first check is refused under the lock, with no second
/// completed instant and nothing left in the metadata table.
#[tokio::test]
async fn test_commit_instant_finished_concurrently_fails() {
    let cells = [
        ("rollback", false),
        ("rollback", true),
        ("commit", false),
        ("commit", true),
    ];
    for (finisher, metadata) in cells {
        let ctx = format!("{finisher}, metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        detecting_table(dir.path(), metadata).await;
        let mut table = Table::new_with_options(&uri, [SLOW_HEARTBEAT])
            .await
            .unwrap();
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let statuses = vec![stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await];

        let (other_statuses, other_instant) = (statuses.clone(), instant.clone());
        let task = async move {
            let mut other = Table::new(&uri).await.unwrap();
            if finisher == "rollback" {
                // Stored late, as by a stalled refresher: other writers see
                // it expired while this handle's own clock does not.
                age_heartbeat(Path::new(&uri), &other_instant);
            }
            if finisher == "commit" {
                other
                    .commit(
                        &other_instant,
                        other_statuses,
                        &schema(),
                        &CommitOptions::default(),
                    )
                    .await
                    .unwrap();
            } else {
                other.append([batch("nyc", &[("b", 2)])]).await.unwrap();
            }
        };
        let marker_dir = format!(".hoodie/.temp/{instant}");
        let store = BeforeRequestStore::before_list(
            table.file_system_view.storage.object_store.clone(),
            move |prefix| prefix.as_ref().ends_with(&marker_dir),
            task.boxed(),
        );
        set_store(&mut table, store.clone());

        let error = table
            .commit(&instant, statuses, &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        assert!(!store.is_armed(), "{ctx}");
        let expected_error = if finisher == "commit" {
            "already completed"
        } else {
            "not an inflight commit"
        };
        assert!(
            is_conflict(&error, WriteConflictReason::InstantLost, &[expected_error]),
            "{ctx}: {error}"
        );
        let completed = usize::from(finisher == "commit");
        assert_eq!(
            completed_files(dir.path(), &instant).len(),
            completed,
            "{ctx}"
        );
        if metadata {
            assert_eq!(
                completed_metadata_commits(dir.path(), &instant),
                completed,
                "{ctx}"
            );
        }
        if metadata && finisher == "rollback" {
            assert_eq!(
                metadata_writes(dir.path(), &instant),
                Vec::<String>::new(),
                "{ctx}"
            );
        }
        assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new(), "{ctx}");
        assert!(!table.heartbeats.runs_unscoped(&instant), "{ctx}");
        if finisher == "commit" {
            assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]), "{ctx}");
        }
    }
}

/// A commit whose instant another process completes after this commit's
/// first check, while this commit completes its metadata table delta commit,
/// is refused right before it stores the completed instant, leaves the
/// metadata table writes of the other completion in place, and stops the
/// heartbeat it kept for the instant.
#[tokio::test]
async fn test_commit_completed_meanwhile_keeps_its_metadata_table_writes() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), true).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let statuses = vec![stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await];
    let kept = Arc::new(std::sync::Mutex::new(None));
    let (slot, other_dir, other_instant, other_statuses) = (
        kept.clone(),
        dir.path().to_path_buf(),
        instant.clone(),
        statuses.clone(),
    );
    // Opened as another process opens it, the other handle does not share this one's lock.
    let task = async move {
        let mut other = other_process(&other_dir).await;
        other
            .commit(
                &other_instant,
                other_statuses,
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap();
        *slot.lock().unwrap() = Some(metadata_writes(&other_dir, &other_instant));
    };
    let store = BeforeRequestStore::before_put(
        table.file_system_view.storage.object_store.clone(),
        |path| {
            path.as_ref().contains("/metadata/.hoodie/timeline/")
                && path.as_ref().ends_with(".deltacommit")
        },
        task.boxed(),
    );
    set_store(&mut table, store.clone());
    let error = table
        .commit(&instant, statuses, &schema(), &CommitOptions::default())
        .await
        .unwrap_err();
    assert!(!store.is_armed());
    let kept = kept.lock().unwrap().take().unwrap();
    assert!(
        kept.iter().any(|name| name.ends_with(".deltacommit")),
        "{kept:?}"
    );
    let left = metadata_writes(dir.path(), &instant);
    let missing: Vec<&String> = kept.iter().filter(|name| !left.contains(name)).collect();
    assert_eq!(
        missing,
        Vec::<&String>::new(),
        "metadata table writes removed"
    );
    assert!(
        matches!(&error, crate::error::CoreError::WriteConflict { reason: crate::error::WriteConflictReason::InstantLost, message } if message.contains("completed")),
        "{error}"
    );
    assert!(!table.heartbeats.runs_unscoped(&instant));
    assert_eq!(completed_files(dir.path(), &instant).len(), 1);
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
}

/// A commit whose instant another process rolls back while this commit
/// completes its metadata table delta commit is refused right before it
/// stores the completed instant, and stops the heartbeat it kept for the
/// instant, which guards nothing then.
#[tokio::test]
async fn test_commit_rolled_back_meanwhile_stops_its_heartbeat() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = detecting_table(dir.path(), true).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let statuses = vec![stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await];
    let (other_dir, other_instant) = (dir.path().to_path_buf(), instant.clone());
    let task = async move {
        let mut other = other_process(&other_dir).await;
        assert!(other.rollback(&other_instant).await.unwrap());
    };
    let store = BeforeRequestStore::before_put(
        table.file_system_view.storage.object_store.clone(),
        |path| {
            path.as_ref().contains("/metadata/.hoodie/timeline/")
                && path.as_ref().ends_with(".deltacommit")
        },
        task.boxed(),
    );
    set_store(&mut table, store.clone());
    let error = table
        .commit(&instant, statuses, &schema(), &CommitOptions::default())
        .await
        .unwrap_err();
    assert!(!store.is_armed());
    assert!(
        !table.heartbeats.runs_unscoped(&instant),
        "the refused commit keeps refreshing its heartbeat"
    );
    assert!(
        matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains("rolled it back")),
        "{error}"
    );
    assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
    assert_eq!(completed_files(dir.path(), &instant), Vec::<String>::new());
    assert_eq!(table.pending_commits().await.unwrap(), Vec::<String>::new());
    assert_eq!(metadata_writes(dir.path(), &instant), Vec::<String>::new());
}

/// A rollback of the instant that starts after the commit's first check, and
/// fails once it has deleted the staged file, leaves the instant inflight: the
/// commit is refused under the lock rather than completed over the missing
/// file, and resuming the rollback finishes it.
#[tokio::test]
async fn test_commit_rollback_started_after_first_check_refused() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let mut table = create_table(dir.path(), metadata).await;
        commit_base(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let statuses = vec![stage(&table, &instant, "nyc", "group-1", &[("c", 3)]).await];
        let staged = path(&statuses[0]);

        let target = instant.clone();
        let task = async move {
            let mut other = Table::new(&uri).await.unwrap();
            // Fails at the instant's own `.inflight`, after the staged file
            // and the metadata table writes are deleted.
            let store = DeleteFails(
                other.file_system_view.storage.object_store.clone(),
                |path| {
                    !path.contains(".hoodie/metadata/")
                        && path.contains(".hoodie/timeline/")
                        && path.ends_with(".inflight")
                },
            );
            set_store(&mut other, Arc::new(store));
            other.rollback(&target).await.unwrap_err();
        };
        let marker_dir = format!(".hoodie/.temp/{instant}");
        let store = BeforeRequestStore::before_list(
            table.file_system_view.storage.object_store.clone(),
            move |prefix| prefix.as_ref().ends_with(&marker_dir),
            task.boxed(),
        );
        set_store(&mut table, store.clone());

        let error = table
            .commit(&instant, statuses, &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        assert!(!store.is_armed(), "{ctx}");
        assert!(
            is_conflict(
                &error,
                WriteConflictReason::InstantLost,
                &["pending rollback"]
            ),
            "{ctx}: {error}"
        );
        assert!(!dir.path().join(&staged).exists(), "{ctx}");
        assert!(completed_files(dir.path(), &instant).is_empty(), "{ctx}");
        assert_eq!(
            table.pending_commits().await.unwrap(),
            [instant.as_str()],
            "{ctx}"
        );
        if metadata {
            assert_eq!(completed_metadata_commits(dir.path(), &instant), 0, "{ctx}");
        }

        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert!(table.rollback(&instant).await.unwrap(), "{ctx}");
        assert_eq!(rollback_plans(dir.path()), 1, "{ctx}");
        assert!(table.pending_commits().await.unwrap().is_empty(), "{ctx}");
        if metadata {
            assert_eq!(
                metadata_writes(dir.path(), &instant),
                Vec::<String>::new(),
                "{ctx}"
            );
        }
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2)]),
            "{ctx}"
        );
    }
}

/// A writer that stops after staging files completes their instant from the
/// statuses it checkpointed: the rows are exact, an unkept marked file is
/// deleted, and no marker remains.
#[tokio::test]
async fn test_recommit_inflight_instant_completes() {
    let dir = tempfile::tempdir().unwrap();
    let (instant, checkpoint) = {
        let mut table = create_table(dir.path(), false).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let kept = vec![
            stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await,
            stage(&table, &instant, "nyc", "group-1", &[("b", 2)]).await,
        ];
        stage(&table, &instant, "sf", "group-2", &[("c", 3)]).await;
        (instant, serde_json::to_string(&kept).unwrap())
    };

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
    let statuses: Vec<WriteStatus> = serde_json::from_str(&checkpoint).unwrap();
    table
        .recommit(&instant, statuses, &schema(), &CommitOptions::default())
        .await
        .unwrap();
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
    assert_eq!(markers(&table, &instant).await, Vec::<String>::new());
    assert!(table.pending_commits().await.unwrap().is_empty());
}

/// A checkpointed status whose file is gone fails the recommit, leaving the
/// instant inflight and nothing in the metadata table.
#[tokio::test]
async fn test_recommit_missing_file_fails_and_stays_inflight() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let kept = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
        let mut missing = serde_json::to_value(&kept).unwrap();
        missing["stat"]["fileId"] = "group-3".into();
        missing["stat"]["path"] = format!("city=sf/group-3_0-1-0_{instant}.parquet").into();
        let missing: WriteStatus = serde_json::from_value(missing).unwrap();

        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let error = table
            .recommit(
                &instant,
                vec![kept, missing],
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("does not exist"),
            "{ctx}: {error}"
        );
        assert_eq!(
            table.pending_commits().await.unwrap(),
            [instant.as_str()],
            "{ctx}"
        );
        assert_eq!(
            metadata_writes(dir.path(), &instant),
            Vec::<String>::new(),
            "{ctx}"
        );
    }
}

/// A writer that stops after its commit is stored, before the markers are
/// deleted, recommits the instant: the commit stays single, its files stay
/// even when the recommit names none of them and passes a schema a commit
/// would refuse, and the markers go.
#[tokio::test]
async fn test_recommit_completed_instant_only_clears_markers() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = detecting_table(dir.path(), false).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
    let committed = path(&status);
    table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap();
    create_handle(&table, &instant, "sf", "group-0")
        .create_marker()
        .await
        .unwrap();
    assert_eq!(markers(&table, &instant).await.len(), 1);

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let unusable = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "bad-name",
        arrow_schema::DataType::Int32,
        true,
    )]);
    let result = table
        .recommit(&instant, Vec::new(), &unusable, &CommitOptions::default())
        .await
        .unwrap();
    assert!(result.completion_time.is_some());
    assert_eq!(markers(&table, &instant).await, Vec::<String>::new());
    assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
    assert_eq!(completed_files(dir.path(), &instant).len(), 1);
    assert!(dir.path().join(&committed).exists());
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
}

/// Two processes can complete writes of different actions at one instant time.
/// A recommit is then refused, keeping its markers, unless one of the completed
/// commits holds its files.
#[tokio::test]
async fn test_recommit_refuses_another_writes_completed_instant() {
    for (metadata, own_completed) in [(false, false), (true, false), (false, true), (true, true)] {
        let ctx = format!("metadata table enabled: {metadata}, own completed: {own_completed}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let other = table
            .overwrite([batch("nyc", &[("x", 1)])])
            .await
            .unwrap()
            .requested_time
            .unwrap();
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
        let own = if own_completed {
            let options = CommitOptions::default();
            let result = table
                .commit(&instant, vec![status.clone()], &schema(), &options)
                .await
                .unwrap();
            create_handle(&table, &instant, "sf", "group-0")
                .create_marker()
                .await
                .unwrap();
            result.completion_time
        } else {
            None
        };
        drop(table);
        let timeline = dir.path().join(".hoodie/timeline");
        for name in instant_files(&timeline, &other) {
            let renamed = name.replacen(&other, &instant, 1);
            std::fs::rename(timeline.join(name), timeline.join(renamed)).unwrap();
        }
        let completed = completed_files(dir.path(), &instant).len();
        assert_eq!(completed, 1 + usize::from(own_completed), "{ctx}");

        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let result = table
            .recommit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await;
        if own_completed {
            assert_eq!(result.unwrap().completion_time, own, "{ctx}");
        } else {
            let error = result.unwrap_err();
            assert!(
                is_conflict(
                    &error,
                    WriteConflictReason::InstantLost,
                    &[&instant, "another write completed"]
                ),
                "{ctx}: {error}"
            );
        }
        assert!(!table.heartbeats.runs_unscoped(&instant), "{ctx}");
        assert_eq!(
            markers(&table, &instant).await.len(),
            usize::from(!own_completed),
            "{ctx}"
        );
    }
}

/// When a write verb of another process, with an instant of another action at
/// the staged commit's instant time, goes on past the start of its fencing.
#[cfg(unix)]
#[derive(Debug, Clone, Copy, PartialEq)]
enum VerbGoesOn {
    /// Before the staged commit, up to its inflight file.
    ToItsInflightFile,
    /// Before the staged commit, up to its own completed instant.
    BeforeCommit,
    /// Once the staged commit lists its markers, up to its own completed instant.
    AtMarkers,
    /// Once the staged commit lists the metadata table's timeline.
    AtMetadataTimeline,
    /// Once the staged commit stores its completed instant.
    AtCompletion,
}

/// Two processes start writes of different actions at one instant time, and
/// neither sees the other's first file. Neither write deletes the other's data
/// or metadata files: a staged commit that finds the other write is refused, and
/// so is its rollback; one that does not find it commits beside it.
#[cfg(unix)]
#[tokio::test]
async fn test_staged_commit_keeps_the_files_of_a_write_at_its_instant_time() {
    use VerbGoesOn::*;
    let on_timeline = |path: &str, state: &str| {
        path.contains("/.hoodie/timeline/") && !path.contains("/metadata/") && path.ends_with(state)
    };
    for (metadata, goes_on, commits, read) in [
        (
            false,
            ToItsInflightFile,
            [false, true],
            vec![("s", 1), ("v", 1)],
        ),
        (false, BeforeCommit, [false, true], vec![("s", 1), ("v", 1)]),
        (true, BeforeCommit, [false, true], vec![("v", 1)]),
        (false, AtMarkers, [false, true], vec![("s", 1), ("v", 1)]),
        (true, AtMetadataTimeline, [false, true], vec![("v", 1)]),
        (
            true,
            AtMarkers,
            [true, false],
            vec![("a", 1), ("b", 2), ("s", 1)],
        ),
        (false, AtCompletion, [true, true], vec![("s", 1), ("v", 1)]),
        (
            true,
            AtCompletion,
            [true, false],
            vec![("a", 1), ("b", 2), ("s", 1)],
        ),
    ] {
        let ctx = format!("metadata table enabled: {metadata}, verb goes on: {goes_on:?}");
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("table");
        std::fs::create_dir(&base).unwrap();
        commit_base(&mut create_table(&base, metadata).await).await;
        // Another path to the table shares no lock or open instant with the
        // first, as another process does not.
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(&base, &link).unwrap();
        let mut verb = Table::new(base.to_str().unwrap()).await.unwrap();
        let mut staged = Table::new(link.to_str().unwrap()).await.unwrap();

        let instant = Arc::new(std::sync::Mutex::new(String::new()));
        let [go, finish] = [(); 2].map(|()| Arc::new(tokio::sync::Notify::new()));
        let (minted_sender, minted) = tokio::sync::oneshot::channel();
        let (paused_sender, paused) = tokio::sync::oneshot::channel::<()>();
        let (seen, gate) = (instant.clone(), go.clone());
        let store = BeforeRequestStore::before_put(
            verb.file_system_view.storage.object_store.clone(),
            move |path| {
                let first = on_timeline(path.as_ref(), ".replacecommit.requested");
                if first {
                    let name = path.filename().unwrap();
                    *seen.lock().unwrap() = name.split('.').next().unwrap().to_string();
                }
                first
            },
            async move {
                minted_sender.send(()).unwrap();
                gate.notified().await;
            }
            .boxed(),
        );
        let gate = finish.clone();
        let store = BeforeRequestStore::before_put(
            store,
            move |path| {
                let state = match goes_on {
                    ToItsInflightFile => ".replacecommit.inflight",
                    _ => ".replacecommit",
                };
                on_timeline(path.as_ref(), state)
            },
            async move {
                let _ = paused_sender.send(());
                gate.notified().await;
            }
            .boxed(),
        );
        set_store(&mut verb, store);
        let verb = tokio::spawn(async move { verb.overwrite([batch("nyc", &[("v", 1)])]).await });
        minted.await.unwrap();

        let instant = instant.lock().unwrap().clone();
        let storage = staged.file_system_view.storage.clone();
        let operation = WriteOperationType::Upsert;
        let action = crate::timeline::instant::Action::Commit;
        super::fence_commit(
            &staged,
            &storage,
            &instant,
            &action,
            vec![],
            operation,
            true,
        )
        .await
        .unwrap();
        let status = stage(&staged, &instant, "sf", "group-s", &[("s", 1)]).await;
        // Ends once the verb waits before the file it goes on to, or is refused.
        let verb_goes_on = async move {
            go.notify_one();
            let _ = paused.await;
        }
        .boxed();
        let inner = storage.object_store.clone();
        let marker_dir = format!(".hoodie/.temp/{instant}");
        match goes_on {
            ToItsInflightFile | BeforeCommit => verb_goes_on.await,
            AtMarkers => {
                let markers =
                    move |path: &object_store::path::Path| path.as_ref().ends_with(&marker_dir);
                let store = BeforeRequestStore::before_list(inner, markers, verb_goes_on);
                set_store(&mut staged, store);
            }
            AtMetadataTimeline => {
                let timeline = |path: &object_store::path::Path| {
                    path.as_ref().ends_with(".hoodie/metadata/.hoodie/timeline")
                };
                let store = BeforeRequestStore::before_list(inner, timeline, verb_goes_on);
                set_store(&mut staged, store);
            }
            AtCompletion => {
                let completed =
                    move |path: &object_store::path::Path| on_timeline(path.as_ref(), ".commit");
                let store = BeforeRequestStore::before_put(inner, completed, verb_goes_on);
                set_store(&mut staged, store);
            }
        }
        let lost = |error: CoreError, message: &str| {
            assert!(
                is_conflict(
                    &error,
                    WriteConflictReason::InstantLost,
                    &[&instant, message]
                ),
                "{ctx}: {error}"
            );
        };
        let committed = staged
            .commit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await;
        let staged_commits = committed.is_ok();
        if let Err(error) = committed {
            lost(error, "another write has the same instant time");
            assert!(!staged.heartbeats.runs_unscoped(&instant), "{ctx}");
            let error = staged.rollback(&instant).await.unwrap_err();
            lost(error, "another write has the same instant time");
        }
        finish.notify_one();
        let verb = verb.await.unwrap();
        assert_eq!([staged_commits, verb.is_ok()], commits, "{ctx}: {verb:?}");
        if let Err(error) = verb {
            lost(error, "another writer started an instant");
        }
        assert_eq!(rows(&base).await, expected(&read), "{ctx}");
    }
}

/// Two writes of different actions that failed at one instant time: neither is
/// rolled back by name, and the next write removes the files of both.
#[tokio::test]
async fn test_next_write_rolls_back_two_failed_writes_of_one_instant_time() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        commit_base(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let operation = WriteOperationType::InsertOverwriteTable;
        let requested = HoodieRequestedReplaceMetadata::for_operation(operation.as_ref())
            .to_avro_bytes()
            .unwrap();
        let storage = table.file_system_view.storage.clone();
        let action = crate::timeline::instant::Action::ReplaceCommit;
        super::fence_commit(
            &table, &storage, &instant, &action, requested, operation, false,
        )
        .await
        .unwrap();
        let files = [
            path(&stage(&table, &instant, "sf", "group-s", &[("s", 1)]).await),
            path(&stage(&table, &instant, "nyc", "group-v", &[("v", 1)]).await),
        ];
        let error = table.rollback(&instant).await.unwrap_err();
        assert!(
            is_conflict(
                &error,
                WriteConflictReason::InstantLost,
                &[
                    "cannot roll back",
                    "another write has the same instant time"
                ]
            ),
            "{ctx}: {error}"
        );
        assert!(
            files.iter().all(|file| dir.path().join(file).exists()),
            "{ctx}"
        );
        drop(table);

        let mut next = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        next.append([batch("la", &[("e", 5)])]).await.unwrap();
        assert!(
            files.iter().all(|file| !dir.path().join(file).exists()),
            "{ctx}"
        );
        let timeline = dir.path().join(".hoodie/timeline");
        assert_eq!(
            instant_files(&timeline, &instant),
            Vec::<String>::new(),
            "{ctx}"
        );
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2), ("e", 5)]),
            "{ctx}"
        );
    }
}

/// A recommit of a completed instant compares the files the commit kept: the
/// statuses it was committed with pass, also when several flushes rewrote one
/// file group, and one more staged file is refused. When the commit file
/// cannot be read, the recommit fails and can be repeated.
#[tokio::test]
async fn test_recommit_of_a_completed_instant_compares_every_file() {
    use crate::table::builder::TableBuilder;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = create_table(dir.path(), true).await;
    let base = commit_base(&mut table).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let created = stage(&table, &instant, "nyc", "group-1", &[("c", 3)]).await;
    let first = merge(&table, &instant, "sf", &base, &[("a", 10)]).await;
    let second = merge(&table, &instant, "sf", &path(&first), &[("b", 20)]).await;
    let uncommitted = stage(&table, &instant, "nyc", "group-2", &[("d", 4)]).await;
    let statuses = vec![created, first, second];
    let options = CommitOptions::default();
    let committed = table
        .commit(&instant, statuses.clone(), &schema(), &options)
        .await
        .unwrap();
    drop(table);

    let store = crate::storage::fault::GetFails(
        Arc::new(object_store::local::LocalFileSystem::new()),
        |path| path.ends_with(".commit"),
    );
    let mut unreadable = TableBuilder::from_base_uri(uri)
        .with_object_store(Arc::new(store))
        .build()
        .await
        .unwrap();
    let error = unreadable
        .recommit(&instant, statuses.clone(), &schema(), &options)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("get failed"), "{error}");
    drop(unreadable);

    let mut table = Table::new(uri).await.unwrap();
    let again = table
        .recommit(&instant, statuses.clone(), &schema(), &options)
        .await
        .unwrap();
    assert_eq!(again.completion_time, committed.completion_time);
    let more = [statuses, vec![uncommitted]].concat();
    let error = table
        .recommit(&instant, more, &schema(), &options)
        .await
        .unwrap_err();
    assert!(
        is_conflict(
            &error,
            WriteConflictReason::InstantLost,
            &[&instant, "other statuses"]
        ),
        "{error}"
    );
    assert_eq!(
        rows(dir.path()).await,
        expected(&[("a", 10), ("b", 20), ("c", 3)])
    );
}

/// A commit that failed once its metadata table deltacommit was fenced and
/// its `files` log written completes on recommit, or is abandoned, with one
/// completed metadata table deltacommit and a readable table.
#[tokio::test]
async fn test_recommit_after_metadata_fence_completes_once() {
    recommit_after_failed_put(|path, _| {
        path.contains(".hoodie/metadata/.hoodie/timeline/") && path.ends_with(".deltacommit")
    })
    .await;
}

/// A commit that failed with its metadata table deltacommit only requested
/// completes on recommit, or is abandoned, with one completed metadata table
/// deltacommit.
#[tokio::test]
async fn test_recommit_after_partial_metadata_fence_completes_once() {
    recommit_after_failed_put(|path, _| {
        path.contains(".hoodie/metadata/.hoodie/timeline/")
            && path.ends_with(".deltacommit.inflight")
    })
    .await;
}

/// A commit that failed after its metadata table deltacommit completed, and
/// before its data instant did, completes on recommit, or is abandoned, with
/// one completed metadata table deltacommit.
#[tokio::test]
async fn test_recommit_after_metadata_commit_completes_once() {
    recommit_after_failed_put(|path, action| {
        !path.contains(".hoodie/metadata/")
            && path.contains(".hoodie/timeline/")
            && path.ends_with(&format!(".{action}"))
    })
    .await;
}

/// Tables with a metadata table: `files` only, every default partition at
/// table versions 9 and 8, the record index only, and column stats only.
async fn metadata_table_layout(dir: &Path, layout: &str) -> Table {
    let builder = Table::create(dir.to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"]);
    let builder = match layout {
        "files" => builder
            .with_record_index_enabled(false)
            .with_column_stats_enabled(false),
        "record_index" => builder.with_column_stats_enabled(false),
        "column_stats" => builder.with_record_index_enabled(false),
        "all_v8" => builder.with_table_version(8),
        _ => builder,
    };
    builder.create().await.unwrap();
    store_policy(dir, DETECT_WRITERS);
    Table::new(dir.to_str().unwrap()).await.unwrap()
}

/// Fails the first put `fails` matches, given the path and the instant's
/// action, during a commit, then, from a reopened table, recommits the
/// instant, abandons it with no statuses, or rolls it back: an upsert on each
/// [`metadata_table_layout`], and an insert overwrite, which replaces
/// `city=sf`'s file group, on the `files` layout, since a replacecommit
/// refuses the indexes.
async fn recommit_after_failed_put(fails: fn(&str, &str) -> bool) {
    let layouts = ["files", "all", "all_v8", "record_index", "column_stats"];
    let cases = layouts
        .into_iter()
        .map(|layout| (layout, WriteOperationType::Upsert))
        .chain([("files", WriteOperationType::InsertOverwrite)]);
    for (layout, operation, mode) in cases.flat_map(|(layout, operation)| {
        ["recommit", "abandon", "rollback"].map(|mode| (layout, operation, mode))
    }) {
        let dir = tempfile::tempdir().unwrap();
        let mut table = metadata_table_layout(dir.path(), layout).await;
        commit_base(&mut table).await;
        let instant = table.start_commit(operation).await.unwrap();
        let action = operation.commit_action_type(false);
        let statuses = vec![
            stage(&table, &instant, "sf", "group-1", &[("c", 3)]).await,
            stage(&table, &instant, "nyc", "group-2", &[("d", 4)]).await,
        ];
        let store = FaultyPutStore::new(
            table.file_system_view.storage.object_store.clone(),
            PutFault::NotLanded,
            move |path| fails(path.as_ref(), action.as_ref()),
        );
        set_store(&mut table, store.clone());
        table
            .commit(
                &instant,
                statuses.clone(),
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap_err();
        let ctx = format!("layout: {layout}, {operation:?}, mode: {mode}");
        assert!(!store.is_armed(), "{ctx}");
        assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2)]),
            "{ctx}: read before recovery"
        );

        // A restart: the instant's heartbeat is left, still live.
        drop(table);
        assert_eq!(heartbeat_files(dir.path()), [instant.as_str()]);
        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let (expected_rows, completed) = match mode {
            "recommit" => {
                table
                    .recommit(
                        &instant,
                        statuses.clone(),
                        &schema(),
                        &CommitOptions::default(),
                    )
                    .await
                    .unwrap();
                let written = if operation.is_replace() {
                    expected(&[("c", 3), ("d", 4)])
                } else {
                    expected(&[("a", 1), ("b", 2), ("c", 3), ("d", 4)])
                };
                (written, 1)
            }
            "abandon" => {
                table
                    .commit(&instant, Vec::new(), &schema(), &CommitOptions::default())
                    .await
                    .unwrap();
                (expected(&[("a", 1), ("b", 2)]), 1)
            }
            _ => {
                assert!(table.rollback(&instant).await.unwrap());
                assert!(table.pending_commits().await.unwrap().is_empty(), "{ctx}");
                (expected(&[("a", 1), ("b", 2)]), 0)
            }
        };
        if mode != "recommit" {
            for status in &statuses {
                assert!(!dir.path().join(path(status)).exists(), "{ctx}");
            }
        }
        assert_eq!(
            completed_metadata_commits(dir.path(), &instant),
            completed,
            "{ctx}"
        );
        assert_eq!(
            completed_files(dir.path(), &instant).len(),
            completed,
            "{ctx}"
        );
        assert_eq!(rows(dir.path()).await, expected_rows, "{ctx}");
        assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new(), "{ctx}");
        index::check_against_rows(dir.path()).await;
    }
}

/// A commit whose completed-instant put lands and then reports a failure is
/// complete: `recommit` returns the completion time on the timeline without
/// completing the instant again, and each row reads once.
#[tokio::test]
async fn test_recommit_after_landed_completed_instant_put() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        commit_base(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let statuses = vec![
            stage(&table, &instant, "sf", "group-1", &[("c", 3)]).await,
            stage(&table, &instant, "nyc", "group-2", &[("d", 4)]).await,
        ];
        let store = FaultyPutStore::new(
            table.file_system_view.storage.object_store.clone(),
            PutFault::LandedThenError,
            |path| {
                let path = path.as_ref();
                !path.contains(".hoodie/metadata/")
                    && path.contains(".hoodie/timeline/")
                    && path.ends_with(".commit")
            },
        );
        set_store(&mut table, store.clone());
        table
            .commit(
                &instant,
                statuses.clone(),
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap_err();
        assert!(!store.is_armed(), "{ctx}");
        let completed = completed_files(dir.path(), &instant);
        assert_eq!(completed.len(), 1, "{ctx}");
        let completion = completed[0]
            .strip_prefix(&format!("{instant}_"))
            .and_then(|name| name.strip_suffix(".commit"))
            .unwrap();

        let result = table
            .recommit(&instant, statuses, &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert_eq!(
            result.requested_time.as_deref(),
            Some(instant.as_str()),
            "{ctx}"
        );
        assert_eq!(result.completion_time.as_deref(), Some(completion), "{ctx}");
        assert_eq!(completed_files(dir.path(), &instant), completed, "{ctx}");
        if metadata {
            assert_eq!(completed_metadata_commits(dir.path(), &instant), 1, "{ctx}");
        }
        assert_eq!(
            markers(&table, &instant).await,
            Vec::<String>::new(),
            "{ctx}"
        );
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2), ("c", 3), ("d", 4)]),
            "{ctx}"
        );
    }
}

/// A failed inflight put leaves no requested-only instant behind, whether or
/// not the inflight file landed.
#[tokio::test]
async fn test_start_commit_inflight_put_failure_leaves_no_instant() {
    for fault in [PutFault::NotLanded, PutFault::LandedThenError] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = detecting_table(dir.path(), false).await;
        let store = FaultyPutStore::new(
            table.file_system_view.storage.object_store.clone(),
            fault,
            |path| path.as_ref().ends_with(".inflight"),
        );
        set_store(&mut table, store.clone());
        table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap_err();
        assert!(!store.is_armed());
        let fencing: Vec<String> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".requested") || name.ends_with(".inflight"))
            .collect();
        assert_eq!(fencing, Vec::<String>::new(), "{fault:?}");
        assert_eq!(
            heartbeat_files(dir.path()),
            Vec::<String>::new(),
            "{fault:?}"
        );
    }
}

/// A failed listing beside the inflight file fails the start and leaves nothing
/// on the timeline, so the next start succeeds.
#[tokio::test]
async fn test_start_commit_listing_failure_leaves_no_instant() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let store = table.file_system_view.storage.object_store.clone();
    set_store(
        &mut table,
        Arc::new(crate::storage::fault::GetFails(store.clone(), |path| {
            path.ends_with("/.hoodie/timeline")
        })),
    );
    let error = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("list failed"), "{error}");
    let left: Vec<String> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".requested") || name.ends_with(".inflight"))
        .collect();
    assert_eq!(left, Vec::<String>::new());

    set_store(&mut table, store);
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    assert_eq!(table.pending_commits().await.unwrap(), [instant]);
}

#[tokio::test]
async fn test_commit_unknown_instant_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = detecting_table(dir.path(), false).await;
    let error = table
        .commit(
            "20260101000000000",
            Vec::new(),
            &schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(
        is_conflict(
            &error,
            WriteConflictReason::InstantLost,
            &["not an inflight commit"]
        ),
        "{error}"
    );
    assert!(!table.heartbeats.runs_unscoped("20260101000000000"));
    assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
}

#[tokio::test]
async fn test_commit_completed_instant_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = detecting_table(dir.path(), false).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
    table
        .commit(
            &instant,
            vec![status.clone()],
            &schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap();
    let error = table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap_err();
    assert!(
        is_conflict(
            &error,
            WriteConflictReason::InstantLost,
            &["already completed"]
        ),
        "{error}"
    );
    assert!(!table.heartbeats.runs_unscoped(&instant));
    assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
    assert_eq!(completed_files(dir.path(), &instant).len(), 1);
}

/// A record index on a table that does not populate meta fields has no
/// record key column to read, so no instant is started.
#[tokio::test]
async fn test_start_commit_record_index_without_meta_fields_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_populates_meta_fields(false)
        .create()
        .await
        .unwrap();
    let error = table
        .start_commit(WriteOperationType::Insert)
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("hoodie.populate.meta.fields=false"),
        "{error}"
    );
    assert!(table.pending_commits().await.unwrap().is_empty());
}

/// A second `create_marker` for the same file keeps the one marker.
#[tokio::test]
async fn test_create_marker_existing_marker_kept() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let handle = create_handle(&table, &instant, "sf", "group-0");
    handle.create_marker().await.unwrap();
    handle.create_marker().await.unwrap();
    assert_eq!(
        markers(&table, &instant).await,
        [format!("{}.marker.CREATE", handle.path())]
    );
}

/// Both handles' `create_marker` futures run on a spawned task, which needs
/// them `Send` and `'static` although the handles are not `Sync`.
#[tokio::test]
async fn test_create_marker_runs_on_spawned_task() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let base = commit_base(&mut table).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let create = create_handle(&table, &instant, "nyc", "group-1");
    let merge = MergeHandle::builder(table.base_url().as_str())
        .with_resolved_options(table.hudi_options())
        .with_data_schema(schema())
        .with_instant_time(&instant)
        .with_partition_path("city=sf")
        .with_file_id("group-0")
        .with_write_token("0-1-0")
        .with_task_partition_id(0)
        .with_file_slice(Some(&base), &[])
        .build()
        .unwrap();
    let spawned = [
        tokio::spawn(create.create_marker()),
        tokio::spawn(merge.create_marker()),
    ];
    for task in spawned {
        task.await.unwrap().unwrap();
    }
    let mut expected = vec![
        format!("{}.marker.CREATE", create.path()),
        format!("{}.marker.MERGE", merge.path()),
    ];
    expected.sort();
    let mut written = markers(&table, &instant).await;
    written.sort();
    assert_eq!(written, expected);
}

/// A checkpointed status in its JSON form reads back as a status.
#[test]
fn test_write_status_deserializes_checkpointed_json() {
    let json = r#"{"stat": {
        "fileId": "group-0",
        "path": "city=sf/group-0_0-1-0_20260101000000000.parquet",
        "prevCommit": "null",
        "numWrites": 2,
        "numDeletes": 0,
        "numUpdateWrites": 0,
        "numInserts": 2,
        "totalWriteBytes": 435,
        "totalWriteErrors": 0,
        "partitionPath": "city=sf",
        "fileSizeInBytes": 435,
        "baseFile": "group-0_0-1-0_20260101000000000.parquet"
    }}"#;
    let status: WriteStatus = serde_json::from_str(json).unwrap();
    let stat = status.stat();
    assert_eq!(stat.file_id.as_deref(), Some("group-0"));
    assert_eq!(
        stat.path.as_deref(),
        Some("city=sf/group-0_0-1-0_20260101000000000.parquet")
    );
    assert_eq!(stat.partition_path.as_deref(), Some("city=sf"));
    assert_eq!((stat.num_writes, stat.num_inserts), (Some(2), Some(2)));
    assert_eq!(stat.file_size_in_bytes, Some(435));
    assert_eq!(stat.prev_base_file, None);
}

/// The commit records the operation `start_commit` was given, not one
/// inferred from the statuses: an upsert or bulk insert that only creates
/// file groups keeps its own operation.
#[tokio::test]
async fn test_commit_records_started_operation() {
    for operation in [
        WriteOperationType::Upsert,
        WriteOperationType::BulkInsert,
        WriteOperationType::Insert,
        WriteOperationType::Delete,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), false).await;
        let instant = table.start_commit(operation).await.unwrap();
        let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
        table
            .commit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap();
        let metadata = commit_metadata(dir.path(), &instant);
        assert_eq!(metadata.operation_type.as_deref(), Some(operation.as_ref()));
    }
}

/// An inflight commit with no recorded operation, as a writer that does not
/// record one leaves it, is refused before the metadata table is touched.
#[tokio::test]
async fn test_commit_instant_not_started_here_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), true).await;
    let instant = "20261201000000001";
    let timeline = dir.path().join(".hoodie/timeline");
    std::fs::write(timeline.join(format!("{instant}.commit.requested")), b"").unwrap();
    // UNKNOWN, as Java writes before it sets the operation, and an empty
    // file, as Flink's coordinator leaves it.
    let unknown = crate::write::inflight_commit_metadata_bytes("UNKNOWN", true).unwrap();
    for inflight in [unknown, Vec::new()] {
        std::fs::write(timeline.join(format!("{instant}.inflight")), inflight).unwrap();
        let error = table
            .commit(instant, Vec::new(), &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("records no write operation"),
            "{error}"
        );
        assert_eq!(table.pending_commits().await.unwrap(), [instant]);
        assert!(metadata_instant_files(dir.path(), instant).is_empty());
    }
}

/// Extra metadata lands in the commit metadata, and the commit's own schema
/// entry wins over a caller entry of the same key.
#[tokio::test]
async fn test_commit_extra_metadata_recorded_under_schema() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let instant = table
        .start_commit(WriteOperationType::Insert)
        .await
        .unwrap();
    let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
    let options = CommitOptions::new()
        .with_extra_metadata("checkpoint", "42")
        .with_extra_metadata("schema", "not a schema");
    table
        .commit(&instant, vec![status], &schema(), &options)
        .await
        .unwrap();
    let extra = commit_metadata(dir.path(), &instant)
        .extra_metadata
        .unwrap();
    assert_eq!(extra.get("checkpoint").map(String::as_str), Some("42"));
    let stored = extra.get("schema").unwrap();
    assert!(stored.contains("\"value\""), "{stored}");
}

/// Rolling back one open instant deletes its staged files and completes a
/// rollback, leaves another open instant pending, and keeps committed rows.
#[tokio::test]
async fn test_rollback_one_pending_instant() {
    for metadata in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        commit_base(&mut table).await;
        let failed = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let open = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let staged = path(&stage(&table, &failed, "nyc", "group-1", &[("c", 3)]).await);
        let kept = stage(&table, &open, "nyc", "group-2", &[("d", 4)]).await;

        assert!(table.rollback(&failed).await.unwrap());
        assert!(!table.rollback(&failed).await.unwrap());
        let ctx = format!("metadata table enabled: {metadata}");
        assert!(!dir.path().join(&staged).exists(), "{ctx}");
        assert_eq!(
            table.pending_commits().await.unwrap(),
            [open.as_str()],
            "{ctx}"
        );
        let timeline = instant_files(&dir.path().join(".hoodie/timeline"), &failed);
        assert!(timeline.is_empty(), "{ctx}: {timeline:?}");
        let rollbacks = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
            .unwrap()
            .filter(|entry| {
                let name = entry.as_ref().unwrap().file_name();
                let name = name.to_string_lossy();
                name.contains('_') && name.ends_with(".rollback")
            })
            .count();
        assert_eq!(rollbacks, 1, "{ctx}");
        assert!(markers(&table, &failed).await.is_empty(), "{ctx}");
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2)]),
            "{ctx}"
        );

        table
            .commit(&open, vec![kept], &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2), ("d", 4)]),
            "{ctx}"
        );
    }
}

/// A rollback writes no base file, so it clears a pending instant on a table
/// whose base file format is lance, where starting or committing an instant
/// is refused.
#[tokio::test]
async fn test_rollback_pending_instant_on_lance_table() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let pending = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &pending, "nyc", "group-1", &[("c", 3)]).await;
        let staged = path(&status);
        let props = dir.path().join(".hoodie/hoodie.properties");
        let text = std::fs::read_to_string(&props).unwrap();
        let parquet = "hoodie.table.base.file.format=PARQUET";
        assert!(text.contains(parquet), "{ctx}");
        let text = text.replace(parquet, "hoodie.table.base.file.format=LANCE");
        std::fs::write(&props, text).unwrap();
        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();

        let refused = |error: crate::error::CoreError| {
            assert!(
                matches!(&error, crate::error::CoreError::Unsupported(message)
                    if message.contains("base file format is lance")),
                "{ctx}: {error}"
            );
        };
        refused(
            table
                .start_commit(WriteOperationType::Upsert)
                .await
                .unwrap_err(),
        );
        refused(
            table
                .commit(&pending, vec![status], &schema(), &CommitOptions::default())
                .await
                .unwrap_err(),
        );
        assert_eq!(table.pending_commits().await.unwrap(), [pending.as_str()]);

        assert!(table.rollback(&pending).await.unwrap(), "{ctx}");
        assert!(!dir.path().join(&staged).exists(), "{ctx}");
        assert!(table.pending_commits().await.unwrap().is_empty(), "{ctx}");
        assert!(markers(&table, &pending).await.is_empty(), "{ctx}");
        assert!(metadata_writes(dir.path(), &pending).is_empty(), "{ctx}");
    }
}

/// A completed instant is refused, and one that is not pending is not
/// rolled back.
#[tokio::test]
async fn test_rollback_completed_or_unknown_instant_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let completed = commit_base(&mut table).await;
    let completed = super::base_file_instant(&completed).unwrap();
    let error = table.rollback(&completed).await.unwrap_err();
    assert!(
        matches!(&error, CoreError::Write(message) if message.contains("already completed")),
        "{error}"
    );
    assert!(!table.rollback("20991231000000000").await.unwrap());
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
}

/// A rollback that failed after storing its plan blocks a commit of its
/// target, is left alone by a rollback of another instant, and completes
/// when its target is rolled back again.
#[tokio::test]
async fn test_rollback_pending_rollback_scoped_and_resumed() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    commit_base(&mut table).await;
    let failed = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let other = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let failed_status = stage(&table, &failed, "nyc", "group-1", &[("c", 3)]).await;
    let other_path = path(&stage(&table, &other, "nyc", "group-2", &[("d", 4)]).await);
    let store = FaultyPutStore::new(
        table.file_system_view.storage.object_store.clone(),
        PutFault::NotLanded,
        |path| path.as_ref().ends_with(".rollback.inflight"),
    );
    set_store(&mut table, store.clone());
    table.rollback(&failed).await.unwrap_err();
    assert!(!store.is_armed());
    // Pending rollbacks: a requested plan with no completed rollback.
    let rollback_plans = || {
        let names: Vec<String> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names
            .iter()
            .filter_map(|name| name.strip_suffix(".rollback.requested"))
            .filter(|ts| {
                !names
                    .iter()
                    .any(|name| name.starts_with(&format!("{ts}_")) && name.ends_with(".rollback"))
            })
            .count()
    };
    assert_eq!(rollback_plans(), 1);

    let error = table
        .commit(
            &failed,
            vec![failed_status],
            &schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(
        is_conflict(
            &error,
            WriteConflictReason::InstantLost,
            &["pending rollback"]
        ),
        "{error}"
    );
    assert!(!table.heartbeats.runs_unscoped(&failed));

    assert!(table.rollback(&other).await.unwrap());
    assert!(!dir.path().join(&other_path).exists());
    assert_eq!(rollback_plans(), 1);
    assert_eq!(table.pending_commits().await.unwrap(), [failed.as_str()]);

    assert!(table.rollback(&failed).await.unwrap());
    assert_eq!(rollback_plans(), 0);
    assert!(table.pending_commits().await.unwrap().is_empty());
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
}

/// Staged commits on a table with the default metadata table partitions,
/// whose `record_index`, `column_stats` and `partition_stats` are compared
/// with what the write verbs produce for the same rows and with the rows read
/// back.
mod index {
    use std::collections::{BTreeMap, BTreeSet};

    use arrow::util::display::{ArrayFormatter, FormatOptions};
    use arrow_array::{BooleanArray, StructArray};

    use super::*;
    use crate::file_group::base_file::BaseFile;

    /// Indexed columns whose stats do not depend on the instant or the file name.
    const COLUMNS: [&str; 5] = [
        "_hoodie_record_key",
        "_hoodie_partition_path",
        "id",
        "city",
        "value",
    ];

    async fn index_table(dir: &Path) -> Table {
        Table::create(dir.to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::CopyOnWrite)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap()
    }

    /// Rows for a handle: `(id, value, deleted)`.
    fn mutations(city: &str, rows: &[(&str, i64, bool)]) -> RecordBatch {
        let ids = Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef;
        RecordBatch::try_from_iter([
            ("_hoodie_record_key", ids.clone()),
            ("id", ids),
            ("city", Arc::new(StringArray::from(vec![city; rows.len()]))),
            (
                "value",
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            ),
            (
                "_hoodie_is_deleted",
                Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.2)))),
            ),
        ])
        .unwrap()
    }

    /// Rows for a write verb: `(id, city, value)`.
    fn verb_rows(rows: &[(&str, &str, i64)]) -> RecordBatch {
        let column = |values: Vec<&str>| Arc::new(StringArray::from(values)) as ArrayRef;
        RecordBatch::try_from_iter([
            ("id", column(rows.iter().map(|r| r.0).collect())),
            ("city", column(rows.iter().map(|r| r.1).collect())),
            (
                "value",
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))) as ArrayRef,
            ),
        ])
        .unwrap()
    }

    /// `upsert` of `rows`, then `delete_keys` of `deleted` as `(id, city)`.
    async fn verb_upsert(table: &mut Table, rows: &[(&str, &str, i64)], deleted: &[(&str, &str)]) {
        if !rows.is_empty() {
            table.upsert([verb_rows(rows)]).await.unwrap();
        }
        if !deleted.is_empty() {
            let keys = deleted.iter().map(|(id, city)| crate::index::HoodieKey {
                record_key: id.to_string(),
                partition_path: format!("city={city}"),
            });
            table.delete_keys(keys).await.unwrap();
        }
    }

    async fn stage_create(
        table: &Table,
        instant: &str,
        city: &str,
        file_id: &str,
        rows: &[(&str, i64, bool)],
    ) -> WriteStatus {
        let mut handle = create_handle(table, instant, city, file_id);
        handle.create_marker().await.unwrap();
        handle.write(&mutations(city, rows)).await.unwrap();
        handle.close().await.unwrap()
    }

    async fn stage_merge(
        table: &Table,
        instant: &str,
        city: &str,
        base: &str,
        rows: &[(&str, i64, bool)],
    ) -> WriteStatus {
        merge_batch(table, instant, city, base, "0-1-0", &mutations(city, rows))
            .await
            .unwrap()
    }

    async fn commit_staged(table: &mut Table, instant: &str, statuses: Vec<WriteStatus>) {
        table
            .commit(instant, statuses, &schema(), &CommitOptions::default())
            .await
            .unwrap();
    }

    fn cell(array: &ArrayRef, row: usize) -> String {
        ArrayFormatter::try_new(array.as_ref(), &FormatOptions::default())
            .unwrap()
            .value(row)
            .to_string()
    }

    fn struct_column<'a>(batch: &'a RecordBatch, name: &str) -> &'a StructArray {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
    }

    /// `(fileName, columnName, "min|max|valueCount|nullCount|isDeleted")` of
    /// every record of a stats partition, for the columns in [`COLUMNS`].
    async fn stats_records(table: &Table, partition: &str) -> Vec<(String, String, String)> {
        if !table
            .get_metadata_table_partitions()
            .iter()
            .any(|p| p == partition)
        {
            return Vec::new();
        }
        let batch = table
            .read_metadata_table_partition_arrow(partition, &[])
            .await
            .unwrap();
        if batch.num_rows() == 0 {
            return Vec::new();
        }
        let stats = struct_column(&batch, "ColumnStatsMetadata");
        (0..batch.num_rows())
            .map(|row| {
                let field = |name: &str| cell(stats.column_by_name(name).unwrap(), row);
                let values = [
                    "minValue",
                    "maxValue",
                    "valueCount",
                    "nullCount",
                    "isDeleted",
                ];
                (
                    field("fileName"),
                    field("columnName"),
                    values.map(field).join("|"),
                )
            })
            .filter(|(_, column, _)| COLUMNS.contains(&column.as_str()))
            .collect()
    }

    /// The integer a formatted stats wrapper such as `{LongWrapper={value: 5}}` holds.
    fn wrapped_value(formatted: &str) -> i64 {
        let start = formatted.rfind("value: ").unwrap() + "value: ".len();
        formatted[start..].trim_end_matches('}').parse().unwrap()
    }

    struct Row {
        key: String,
        partition: String,
        file_name: String,
        value: i64,
    }

    async fn snapshot(table: &Table) -> Vec<Row> {
        let mut rows = Vec::new();
        for batch in table.read(&ReadOptions::new()).await.unwrap() {
            let text = |name: &str| {
                let column = batch.column_by_name(name).unwrap();
                let column = arrow_cast::cast(column, &DataType::Utf8).unwrap();
                let column = column.as_any().downcast_ref::<StringArray>().unwrap();
                column
                    .iter()
                    .map(|v| v.unwrap().to_string())
                    .collect::<Vec<_>>()
            };
            let (keys, partitions, files) = (
                text("_hoodie_record_key"),
                text("_hoodie_partition_path"),
                text("_hoodie_file_name"),
            );
            let values = batch.column_by_name("value").unwrap();
            let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
            for row in 0..batch.num_rows() {
                rows.push(Row {
                    key: keys[row].clone(),
                    partition: partitions[row].clone(),
                    file_name: files[row].clone(),
                    value: values.value(row),
                });
            }
        }
        rows
    }

    /// The three index partitions with file names replaced by the rows their
    /// file holds, so tables written with different file IDs compare equal.
    /// Column stats are those of the live base files.
    #[derive(Debug, PartialEq)]
    struct IndexView {
        record_index: BTreeMap<String, String>,
        column_stats: BTreeSet<String>,
        partition_stats: BTreeSet<String>,
    }

    async fn index_view(dir: &Path) -> IndexView {
        let table = Table::new(dir.to_str().unwrap()).await.unwrap();
        let mut files: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for row in snapshot(&table).await {
            files
                .entry(row.file_name)
                .or_default()
                .push(format!("{}/{}={}", row.partition, row.key, row.value));
        }
        let labels: BTreeMap<String, String> = files
            .into_iter()
            .map(|(file, mut rows)| {
                rows.sort();
                (file, rows.join(","))
            })
            .collect();

        let batch = table
            .read_metadata_table_partition_arrow("record_index", &[])
            .await
            .unwrap();
        let keys = batch.column_by_name("key").unwrap();
        let locations = struct_column(&batch, "recordIndexMetadata");
        let partitions = locations.column_by_name("partitionName").unwrap();
        let record_index = (0..batch.num_rows())
            .map(|row| (cell(keys, row), cell(partitions, row)))
            .collect();

        let column_stats = stats_records(&table, "column_stats")
            .await
            .into_iter()
            .filter_map(|(file, column, stats)| {
                Some(format!("{}|{column}|{stats}", labels.get(&file)?))
            })
            .collect();
        let partition_stats = stats_records(&table, "partition_stats")
            .await
            .into_iter()
            .map(|(partition, column, stats)| format!("{partition}|{column}|{stats}"))
            .collect();
        IndexView {
            record_index,
            column_stats,
            partition_stats,
        }
    }

    /// Checks the index partitions against the rows a snapshot reads: the
    /// record index holds exactly the live keys, and a key lookup plans only
    /// the file group holding the key; `value` bounds of each live file's
    /// column stats and of each partition's stats are the rows' bounds, and a
    /// range filter skips the files outside it.
    pub(super) async fn check_against_rows(dir: &Path) {
        let table = Table::new(dir.to_str().unwrap()).await.unwrap();
        let rows = snapshot(&table).await;
        let partitions = table.get_metadata_table_partitions();
        if partitions.iter().any(|p| p == "record_index") {
            check_record_index(&table, &rows, dir).await;
        }
        if partitions.iter().any(|p| p == "column_stats") {
            check_stats(
                &table,
                &rows,
                partitions.iter().any(|p| p == "partition_stats"),
            )
            .await;
        }
    }

    async fn check_record_index(table: &Table, rows: &[Row], dir: &Path) {
        let view = index_view(dir).await;
        let live: BTreeMap<String, String> = rows
            .iter()
            .map(|row| (row.key.clone(), row.partition.clone()))
            .collect();
        assert_eq!(view.record_index, live, "record index keys");
        for row in rows {
            let options = ReadOptions::new()
                .with_filters([("id", "=", row.key.as_str())])
                .unwrap();
            let slices = table.get_file_slices(&options).await.unwrap();
            let file_id = row.file_name.parse::<BaseFile>().unwrap().file_id;
            let planned: Vec<&str> = slices.iter().map(|slice| slice.file_id()).collect();
            assert_eq!(planned, [file_id.as_str()], "lookup of {}", row.key);
        }
    }

    async fn check_stats(table: &Table, rows: &[Row], partition_stats: bool) {
        let mut file_bounds: BTreeMap<&str, (i64, i64)> = BTreeMap::new();
        let mut partition_bounds: BTreeMap<&str, (i64, i64)> = BTreeMap::new();
        for row in rows {
            for (key, bounds) in [
                (row.file_name.as_str(), &mut file_bounds),
                (row.partition.as_str(), &mut partition_bounds),
            ] {
                let entry = bounds.entry(key).or_insert((row.value, row.value));
                *entry = (entry.0.min(row.value), entry.1.max(row.value));
            }
        }
        let value_bounds =
            |records: Vec<(String, String, String)>| -> BTreeMap<String, (i64, i64)> {
                records
                    .into_iter()
                    .filter(|(_, column, _)| column == "value")
                    .map(|(name, _, stats)| {
                        let mut parts = stats.split('|');
                        let min = wrapped_value(parts.next().unwrap());
                        let max = wrapped_value(parts.next().unwrap());
                        (name, (min, max))
                    })
                    .collect()
            };
        let column_stats = value_bounds(stats_records(table, "column_stats").await);
        for (file, bounds) in &file_bounds {
            assert_eq!(
                column_stats.get(*file),
                Some(bounds),
                "column stats of {file}"
            );
        }
        if partition_stats {
            let partition_stats = value_bounds(stats_records(table, "partition_stats").await);
            let expected: BTreeMap<String, (i64, i64)> = partition_bounds
                .iter()
                .map(|(partition, bounds)| (partition.to_string(), *bounds))
                .collect();
            assert_eq!(partition_stats, expected, "partition stats");
        }
        for (_, max) in file_bounds.values() {
            let threshold = max.to_string();
            let options = ReadOptions::new()
                .with_filters([("value", ">=", threshold.as_str())])
                .unwrap();
            let planned = table.get_file_slices(&options).await.unwrap().len();
            let expected = file_bounds.values().filter(|(_, m)| m >= max).count();
            assert_eq!(planned, expected, "files with a value >= {max}");
        }
    }

    /// A staged insert into two partitions indexes like `append`.
    #[tokio::test]
    async fn test_index_staged_insert_matches_append() {
        let staged = tempfile::tempdir().unwrap();
        let mut table = index_table(staged.path()).await;
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let statuses = vec![
            stage_create(
                &table,
                &instant,
                "sf",
                "group-0",
                &[("a", 1, false), ("b", 2, false)],
            )
            .await,
            stage_create(&table, &instant, "nyc", "group-1", &[("c", 3, false)]).await,
        ];
        assert!(
            statuses
                .iter()
                .all(|status| status.column_ranges().is_some())
        );
        commit_staged(&mut table, &instant, statuses).await;

        let verb = tempfile::tempdir().unwrap();
        let mut oracle = index_table(verb.path()).await;
        let rows = [("a", "sf", 1), ("b", "sf", 2), ("c", "nyc", 3)];
        oracle.append([verb_rows(&rows)]).await.unwrap();

        assert_eq!(
            index_view(staged.path()).await,
            index_view(verb.path()).await
        );
        check_against_rows(staged.path()).await;
    }

    /// One merge flush that updates, deletes and inserts keys indexes like the
    /// upsert of the same rows: the deleted key leaves the record index.
    #[tokio::test]
    async fn test_index_staged_merge_matches_upsert() {
        let (staged, verb) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (mut table, base) = staged_base(staged.path()).await;
        let mut oracle = verb_base(verb.path()).await;

        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let rows = [("a", 10, false), ("b", 2, true), ("d", 4, false)];
        let status = stage_merge(&table, &instant, "sf", &base, &rows).await;
        commit_staged(&mut table, &instant, vec![status]).await;
        verb_upsert(
            &mut oracle,
            &[("a", "sf", 10), ("d", "sf", 4)],
            &[("b", "sf")],
        )
        .await;

        let view = index_view(staged.path()).await;
        assert!(!view.record_index.contains_key("b"));
        assert_eq!(view, index_view(verb.path()).await);
        // Java's index records: the insert of `d` and the delete of `b`, not
        // the update of `a`.
        assert_eq!(record_index_writes(staged.path(), &instant), 2);
        check_against_rows(staged.path()).await;
    }

    /// Records the metadata table deltacommit of `instant` wrote to `record_index`.
    fn record_index_writes(dir: &Path, instant: &str) -> i64 {
        let timeline = dir.join(".hoodie/metadata/.hoodie/timeline");
        let name = metadata_instant_files(dir, instant)
            .into_iter()
            .find(|name| name.contains('_') && name.ends_with(".deltacommit"))
            .unwrap();
        let bytes = std::fs::read(timeline.join(name)).unwrap();
        let metadata = HoodieCommitMetadata::from_avro_bytes(&bytes).unwrap();
        metadata
            .iter_write_stats()
            .filter(|(partition, _)| *partition == "record_index")
            .map(|(_, stat)| stat.num_writes.unwrap_or_default())
            .sum()
    }

    /// `sf` holds `a=1, b=2, c=3` in one staged file group; returns its path.
    async fn staged_base(dir: &Path) -> (Table, String) {
        let mut table = index_table(dir).await;
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let rows = [("a", 1, false), ("b", 2, false), ("c", 3, false)];
        let status = stage_create(&table, &instant, "sf", "group-0", &rows).await;
        let base = path(&status);
        commit_staged(&mut table, &instant, vec![status]).await;
        (table, base)
    }

    async fn verb_base(dir: &Path) -> Table {
        let mut table = index_table(dir).await;
        let rows = [("a", "sf", 1), ("b", "sf", 2), ("c", "sf", 3)];
        table.append([verb_rows(&rows)]).await.unwrap();
        table
    }

    /// Two flushes into one file group, a create and then a merge of its
    /// output, and two chained merges of a committed base file, each index
    /// like one write verb of the flushes' net rows.
    #[tokio::test]
    async fn test_index_two_flushes_into_one_file_group() {
        let (staged, verb) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut table = index_table(staged.path()).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let first = stage_create(
            &table,
            &instant,
            "sf",
            "group-0",
            &[("a", 1, false), ("b", 2, false)],
        )
        .await;
        let second = stage_merge(
            &table,
            &instant,
            "sf",
            &path(&first),
            &[("a", 10, false), ("c", 3, false)],
        )
        .await;
        let base = path(&second);
        commit_staged(&mut table, &instant, vec![first, second]).await;
        let mut oracle = index_table(verb.path()).await;
        let rows = [("a", "sf", 10), ("b", "sf", 2), ("c", "sf", 3)];
        oracle.append([verb_rows(&rows)]).await.unwrap();
        assert_eq!(
            index_view(staged.path()).await,
            index_view(verb.path()).await
        );

        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let first = stage_merge(&table, &instant, "sf", &base, &[("d", 4, false)]).await;
        let second = merge_batch(
            &table,
            &instant,
            "sf",
            &path(&first),
            "0-1-0",
            &mutations("sf", &[("b", 2, true)]),
        )
        .await
        .unwrap();
        commit_staged(&mut table, &instant, vec![first, second]).await;
        verb_upsert(&mut oracle, &[("d", "sf", 4)], &[("b", "sf")]).await;
        assert_eq!(
            index_view(staged.path()).await,
            index_view(verb.path()).await
        );
        check_against_rows(staged.path()).await;
    }

    /// A recommit from checkpointed JSON statuses indexes like the upsert,
    /// with column ranges in the JSON, and with ranges the commit replaces by
    /// the file's footer: none, as in a status written before they were added,
    /// ranges in a form this release does not read or missing a count or
    /// `rangeKnown`, ranges that leave out indexed columns, and known ranges
    /// of columns with values that lack a bound.
    #[tokio::test]
    async fn test_index_recommit_from_json_with_and_without_ranges() {
        let verb = tempfile::tempdir().unwrap();
        let mut oracle = verb_base(verb.path()).await;
        verb_upsert(
            &mut oracle,
            &[("a", "sf", 10), ("e", "nyc", 5)],
            &[("b", "sf")],
        )
        .await;
        let expected = index_view(verb.path()).await;

        let variants = [
            "kept",
            "removed",
            "unreadable",
            "no_counts",
            "no_range_known",
            "empty",
            "subset",
            "no_min",
        ];
        for ranges in variants {
            let parsed = matches!(ranges, "kept" | "empty" | "subset" | "no_min");
            let staged = tempfile::tempdir().unwrap();
            let (table, base) = staged_base(staged.path()).await;
            let mut table = table;
            let instant = table
                .start_commit(WriteOperationType::Upsert)
                .await
                .unwrap();
            let statuses = [
                stage_merge(
                    &table,
                    &instant,
                    "sf",
                    &base,
                    &[("a", 10, false), ("b", 2, true)],
                )
                .await,
                stage_create(&table, &instant, "nyc", "group-1", &[("e", 5, false)]).await,
            ];
            let checkpointed: Vec<String> = statuses
                .iter()
                .map(|status| {
                    let mut json = serde_json::to_value(status).unwrap();
                    let object = json.as_object_mut().unwrap();
                    assert!(object.contains_key("columnRanges"));
                    let items = object["columnRanges"].as_array_mut().unwrap();
                    match ranges {
                        "unreadable" => items[0]["minValue"] = serde_json::json!({"uuid": "x"}),
                        "no_counts" => items.iter_mut().for_each(|item| {
                            item.as_object_mut().unwrap().remove("valueCount");
                        }),
                        "no_range_known" => items.iter_mut().for_each(|item| {
                            item.as_object_mut().unwrap().remove("rangeKnown");
                        }),
                        "empty" => items.clear(),
                        "subset" => items.truncate(1),
                        "no_min" => items.iter_mut().for_each(|item| {
                            item["minValue"] = serde_json::Value::Null;
                        }),
                        _ => {}
                    }
                    if ranges == "removed" {
                        object.remove("columnRanges");
                    }
                    json.to_string()
                })
                .collect();
            drop(table);

            let mut restarted = Table::new(staged.path().to_str().unwrap()).await.unwrap();
            let statuses: Vec<WriteStatus> = checkpointed
                .iter()
                .map(|json| serde_json::from_str(json).unwrap())
                .collect();
            assert!(
                statuses
                    .iter()
                    .all(|status| status.column_ranges().is_some() == parsed),
                "ranges: {ranges}"
            );
            restarted
                .recommit(&instant, statuses, &schema(), &CommitOptions::default())
                .await
                .unwrap();
            assert_eq!(
                index_view(staged.path()).await,
                expected,
                "ranges: {ranges}"
            );
            check_against_rows(staged.path()).await;
        }
    }

    /// A double bound survives the checkpoint's JSON exactly, so an equality
    /// filter on the file's only value still plans it after a recommit. A
    /// bound written as a JSON number does not parse exactly, so the commit
    /// reads the file's footer instead.
    #[tokio::test]
    async fn test_index_recommit_keeps_exact_double_bounds() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("value", DataType::Float64, false),
        ]));
        let value = 1.1234567890123461_f64;
        for numeric in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut table = index_table(dir.path()).await;
            let instant = table
                .start_commit(WriteOperationType::Insert)
                .await
                .unwrap();
            let mut handle = CreateHandle::builder(table.base_url().as_str())
                .with_resolved_options(table.hudi_options())
                .with_data_schema(schema.clone())
                .with_instant_time(&instant)
                .with_partition_path(partition("sf"))
                .with_file_id("group-0")
                .with_write_token("0-1-0")
                .with_task_partition_id(0)
                .build()
                .unwrap();
            handle.create_marker().await.unwrap();
            let ids = Arc::new(StringArray::from(vec!["a"])) as ArrayRef;
            let rows = RecordBatch::try_from_iter([
                ("_hoodie_record_key", ids.clone()),
                ("id", ids),
                ("city", Arc::new(StringArray::from(vec!["sf"])) as ArrayRef),
                (
                    "value",
                    Arc::new(arrow_array::Float64Array::from(vec![value])),
                ),
            ])
            .unwrap();
            handle.write(&rows).await.unwrap();
            let status = handle.close().await.unwrap();
            let mut json = serde_json::to_value(&status).unwrap();
            if numeric {
                let items = json["columnRanges"].as_array_mut().unwrap();
                let item = items
                    .iter_mut()
                    .find(|item| item["columnName"] == "value")
                    .unwrap();
                for bound in ["minValue", "maxValue"] {
                    item[bound] = serde_json::json!({ "double": value });
                }
            }
            let checkpoint = json.to_string();
            drop(table);

            let mut restarted = Table::new(dir.path().to_str().unwrap()).await.unwrap();
            let status: WriteStatus = serde_json::from_str(&checkpoint).unwrap();
            assert_eq!(status.column_ranges().is_some(), !numeric, "{checkpoint}");
            restarted
                .recommit(&instant, vec![status], &schema, &CommitOptions::default())
                .await
                .unwrap();
            let options = ReadOptions::new()
                .with_filters([("value", "=", "1.1234567890123461")])
                .unwrap();
            let rows: usize = restarted
                .read(&options)
                .await
                .unwrap()
                .iter()
                .map(RecordBatch::num_rows)
                .sum();
            assert_eq!(rows, 1, "numeric: {numeric}");
        }
    }

    /// A commit refused for a conflict after its metadata table updates, then
    /// rolled back, leaves the index partitions as the other commit left them.
    #[tokio::test]
    async fn test_index_rollback_after_conflict_restores_indexes() {
        let (staged, verb) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let (mut table, base) = staged_base(staged.path()).await;
        let first = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let second = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let winner = stage_merge(&table, &first, "sf", &base, &[("a", 10, false)]).await;
        let loser = merge_batch(
            &table,
            &second,
            "sf",
            &base,
            "0-2-0",
            &mutations("sf", &[("b", 2, true), ("f", 6, false)]),
        )
        .await
        .unwrap();
        commit_staged(&mut table, &first, vec![winner]).await;
        let error = table
            .commit(&second, vec![loser], &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        assert!(error.to_string().contains("conflicts"), "{error}");
        assert!(table.rollback(&second).await.unwrap());

        let mut oracle = verb_base(verb.path()).await;
        verb_upsert(&mut oracle, &[("a", "sf", 10)], &[]).await;
        assert_eq!(
            index_view(staged.path()).await,
            index_view(verb.path()).await
        );
        check_against_rows(staged.path()).await;
    }

    /// Partition stats count a file another handle committed after the
    /// committing handle loaded its timeline.
    #[tokio::test]
    async fn test_index_partition_stats_include_commits_since_the_handle_loaded() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = index_table(dir.path()).await;
        let mut other = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        other
            .append([verb_rows(&[("z", "sf", 1000)])])
            .await
            .unwrap();

        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let status = stage_create(&table, &instant, "sf", "group-0", &[("a", 5, false)]).await;
        commit_staged(&mut table, &instant, vec![status]).await;
        check_against_rows(dir.path()).await;
    }

    /// Two open instants insert into one partition and complete out of order:
    /// the partition stats of the later-completing, earlier-requested commit,
    /// which count both files, are the ones a reader sees.
    #[tokio::test]
    async fn test_index_partition_stats_of_commits_completed_out_of_order() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = index_table(dir.path()).await;
        let first = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let second = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let early = stage_create(&table, &first, "sf", "group-0", &[("a", 1, false)]).await;
        let late = stage_create(&table, &second, "sf", "group-1", &[("b", 100, false)]).await;
        commit_staged(&mut table, &second, vec![late]).await;
        commit_staged(&mut table, &first, vec![early]).await;
        check_against_rows(dir.path()).await;
    }

    /// A key a create flush holds twice is one record index insert, as Java
    /// reads a base file's keys into a set.
    #[tokio::test]
    async fn test_index_key_twice_in_one_file_inserted_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = index_table(dir.path()).await;
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let rows = [("a", 1, false), ("a", 2, false)];
        let status = stage_create(&table, &instant, "sf", "group-0", &rows).await;
        commit_staged(&mut table, &instant, vec![status]).await;
        let view = index_view(dir.path()).await;
        assert_eq!(
            view.record_index,
            BTreeMap::from([("a".to_string(), "city=sf".to_string())])
        );
        assert_eq!(record_index_writes(dir.path(), &instant), 1);
    }

    /// Whether the `partition_stats` record of `value` in `partition` is a
    /// tight bound.
    async fn tight_partition_stats(dir: &Path, partition: &str) -> bool {
        let table = Table::new(dir.to_str().unwrap()).await.unwrap();
        let batch = table
            .read_metadata_table_partition_arrow("partition_stats", &[])
            .await
            .unwrap();
        let stats = struct_column(&batch, "ColumnStatsMetadata");
        let (files, columns, tight) = (
            stats.column_by_name("fileName").unwrap(),
            stats.column_by_name("columnName").unwrap(),
            stats.column_by_name("isTightBound").unwrap(),
        );
        let row = (0..batch.num_rows())
            .find(|&row| cell(files, row) == partition && cell(columns, row) == "value")
            .unwrap();
        cell(tight, row) == "true"
    }

    /// Partition stats stay tight bounds when the only pending instants are
    /// requested after the commit's, or do not write index records, such as
    /// an earlier pending clean.
    #[tokio::test]
    async fn test_index_partition_stats_stay_tight_without_earlier_pending_writes() {
        for pending in ["later commit", "earlier clean"] {
            let dir = tempfile::tempdir().unwrap();
            let mut table = index_table(dir.path()).await;
            let instant = table
                .start_commit(WriteOperationType::Insert)
                .await
                .unwrap();
            if pending == "later commit" {
                table
                    .start_commit(WriteOperationType::Insert)
                    .await
                    .unwrap();
            } else {
                let earlier = instant.parse::<u64>().unwrap() - 1;
                let clean = dir
                    .path()
                    .join(format!(".hoodie/timeline/{earlier:017}.clean.requested"));
                std::fs::write(clean, b"").unwrap();
            }
            let status = stage_create(&table, &instant, "sf", "group-0", &[("a", 1, false)]).await;
            commit_staged(&mut table, &instant, vec![status]).await;
            assert!(
                tight_partition_stats(dir.path(), "city=sf").await,
                "{pending}"
            );
            check_against_rows(dir.path()).await;
        }
    }

    /// A merge-on-read compaction that completes while a delta commit
    /// requested before it is pending keeps that delta commit's values in the
    /// partition stats, which readers merge in requested-instant order.
    #[tokio::test]
    async fn test_index_compaction_beside_a_pending_delta_commit_keeps_its_partition_stats() {
        use crate::storage::fault::BeforeRequestStore;
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let mut table = Table::create(&uri)
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table.append([verb_rows(&[("a", "sf", 1)])]).await.unwrap();
        table.upsert([verb_rows(&[("a", "sf", 2)])]).await.unwrap();
        let compaction_uri = uri.clone();
        let compaction = Box::pin(async move {
            let mut compactor = Table::new(&compaction_uri).await.unwrap();
            assert!(compactor.compact().await.unwrap().requested_time.is_some());
        });
        let mut writer = Table::new(&uri).await.unwrap();
        let store = BeforeRequestStore::before_put(
            writer.file_system_view.storage.object_store.clone(),
            |path| !path.as_ref().contains("/.hoodie/"),
            compaction,
        );
        set_store(&mut writer, store.clone());
        writer
            .upsert([verb_rows(&[("b", "sf", 1000)])])
            .await
            .unwrap();
        assert!(!store.is_armed(), "the compaction did not run");

        let table = Table::new(&uri).await.unwrap();
        let bounds = stats_records(&table, "partition_stats")
            .await
            .into_iter()
            .find(|(partition, column, _)| partition == "city=sf" && column == "value")
            .map(|(_, _, stats)| {
                let mut parts = stats.split('|');
                (
                    wrapped_value(parts.next().unwrap()),
                    wrapped_value(parts.next().unwrap()),
                )
            });
        let max = snapshot(&table).await.iter().map(|row| row.value).max();
        assert_eq!(max, Some(1000));
        assert!(bounds.is_some_and(|(_, high)| high >= 1000), "{bounds:?}");
    }

    /// A key deleted from one partition and inserted into another is indexed
    /// at its new file group only.
    #[tokio::test]
    async fn test_index_key_moved_across_partitions() {
        let dir = tempfile::tempdir().unwrap();
        let (mut table, base) = staged_base(dir.path()).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let statuses = vec![
            stage_merge(&table, &instant, "sf", &base, &[("a", 1, true)]).await,
            stage_create(&table, &instant, "nyc", "group-1", &[("a", 7, false)]).await,
        ];
        commit_staged(&mut table, &instant, statuses).await;
        let view = index_view(dir.path()).await;
        assert_eq!(
            view.record_index.get("a").map(String::as_str),
            Some("city=nyc")
        );
        check_against_rows(dir.path()).await;
    }

    /// A key inserted into two file groups fails the commit, as Java's
    /// `reduceByKeys` fails it, before any side effect: the instant can then be
    /// recommitted with one of the files, or rolled back.
    #[tokio::test]
    async fn test_index_key_inserted_into_two_file_groups_refused() {
        for then in ["recommit", "rollback"] {
            let dir = tempfile::tempdir().unwrap();
            let mut table = index_table(dir.path()).await;
            let instant = table
                .start_commit(WriteOperationType::Insert)
                .await
                .unwrap();
            let statuses = vec![
                stage_create(&table, &instant, "sf", "group-0", &[("a", 1, false)]).await,
                stage_create(&table, &instant, "nyc", "group-1", &[("a", 2, false)]).await,
            ];
            let error = table
                .commit(
                    &instant,
                    statuses.clone(),
                    &schema(),
                    &CommitOptions::default(),
                )
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("'a' is inserted into two file groups"),
                "{error}"
            );
            assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
            assert_eq!(metadata_writes(dir.path(), &instant), Vec::<String>::new());
            assert_eq!(markers(&table, &instant).await.len(), 2);

            if then == "recommit" {
                table
                    .recommit(
                        &instant,
                        statuses[..1].to_vec(),
                        &schema(),
                        &CommitOptions::default(),
                    )
                    .await
                    .unwrap();
                assert!(!dir.path().join(path(&statuses[1])).exists());
                assert_eq!(completed_metadata_commits(dir.path(), &instant), 1);
            } else {
                assert!(table.rollback(&instant).await.unwrap());
                assert!(table.pending_commits().await.unwrap().is_empty());
                assert_eq!(metadata_writes(dir.path(), &instant), Vec::<String>::new());
            }
            check_against_rows(dir.path()).await;
        }
    }

    /// A merge that only updates keys reads neither its new nor its previous
    /// base file for the record index.
    #[tokio::test]
    async fn test_index_update_only_merge_reads_no_base_file() {
        let dir = tempfile::tempdir().unwrap();
        let (mut table, base) = staged_base(dir.path()).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage_merge(&table, &instant, "sf", &base, &[("a", 10, false)]).await;
        let store = Arc::new(crate::storage::fault::GetFails(
            table.file_system_view.storage.object_store.clone(),
            |path| path.contains("/group-0_") && path.ends_with(".parquet"),
        ));
        set_store(&mut table, store);
        commit_staged(&mut table, &instant, vec![status]).await;
        check_against_rows(dir.path()).await;
    }

    /// Statuses carry column ranges only when the handle's options list the
    /// `column_stats` partition.
    #[tokio::test]
    async fn test_status_column_ranges_follow_column_stats() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), true).await;
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
        assert!(status.column_ranges().is_none());
        let json = serde_json::to_value(&status).unwrap();
        assert!(json.get("columnRanges").is_none(), "{json}");

        let dir = tempfile::tempdir().unwrap();
        let mut table = index_table(dir.path()).await;
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let status = stage(&table, &instant, "sf", "group-0", &[("a", 1), ("b", 7)]).await;
        let ranges = status.column_ranges().unwrap();
        let value = ranges.iter().find(|r| r.column_name == "value").unwrap();
        assert_eq!(
            (value.min_value.clone(), value.max_value.clone()),
            (
                Some(crate::metadata::table::encode::ColumnStatValue::Long(1)),
                Some(crate::metadata::table::encode::ColumnStatValue::Long(7))
            )
        );
    }
}

/// A file to stage: its city, file ID and rows.
type StagedFile<'a> = (&'a str, &'a str, &'a [(&'a str, i64)]);

/// The completed replacecommit metadata of `instant`.
fn replace_commit_metadata(dir: &Path, instant: &str) -> HoodieReplaceCommitMetadata {
    let timeline = dir.join(".hoodie/timeline");
    let completed: Vec<_> = instant_files(&timeline, instant)
        .into_iter()
        .filter(|name| name.contains('_') && name.ends_with(".replacecommit"))
        .collect();
    assert_eq!(completed.len(), 1, "{completed:?}");
    HoodieReplaceCommitMetadata::from_avro_bytes(
        &std::fs::read(timeline.join(&completed[0])).unwrap(),
    )
    .unwrap()
}

/// `partitionToReplaceFileIds` with each partition's file IDs sorted.
fn replaced(metadata: &HoodieReplaceCommitMetadata) -> BTreeMap<String, Vec<String>> {
    let mut replaced: BTreeMap<String, Vec<String>> = metadata
        .partition_to_replace_file_ids
        .clone()
        .unwrap()
        .into_iter()
        .collect();
    replaced.values_mut().for_each(|ids| ids.sort());
    replaced
}

/// The partition paths a requested file records, none when it has no entry.
fn recorded_partition_paths(requested: &HoodieRequestedReplaceMetadata) -> Vec<String> {
    requested
        .extra_metadata
        .as_ref()
        .and_then(|extra| extra.get("partitionPaths"))
        .map(|paths| serde_json::from_str(paths).unwrap())
        .unwrap_or_default()
}

fn replace_map(entries: &[(&str, &[&str])]) -> BTreeMap<String, Vec<String>> {
    entries
        .iter()
        .map(|(partition, ids)| {
            (
                partition.to_string(),
                ids.iter().map(|id| id.to_string()).collect(),
            )
        })
        .collect()
}

/// Starts `operation` with `options`, stages `files` as (city, file id,
/// rows), and commits, checking the replacecommit's requested metadata names
/// the operation and records the partition paths, and its completed metadata
/// names the operation; returns its `partitionToReplaceFileIds`.
async fn commit_replace(
    table: &mut Table,
    dir: &Path,
    operation: WriteOperationType,
    files: &[StagedFile<'_>],
    options: &StartCommitOptions,
) -> BTreeMap<String, Vec<String>> {
    let instant = table
        .start_commit_with_options(operation, options)
        .await
        .unwrap();
    assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
    let requested = dir
        .join(".hoodie/timeline")
        .join(format!("{instant}.replacecommit.requested"));
    let requested =
        HoodieRequestedReplaceMetadata::from_avro_bytes(&std::fs::read(requested).unwrap())
            .unwrap();
    assert_eq!(
        requested.operation_type.as_deref(),
        Some(operation.as_ref())
    );
    assert_eq!(
        recorded_partition_paths(&requested),
        options.partition_paths
    );
    let mut statuses = Vec::new();
    for (city, file_id, rows) in files {
        statuses.push(stage(table, &instant, city, file_id, rows).await);
    }
    table
        .commit(&instant, statuses, &schema(), &CommitOptions::new())
        .await
        .unwrap();
    assert!(table.pending_commits().await.unwrap().is_empty());
    assert!(markers(table, &instant).await.is_empty());
    let metadata = replace_commit_metadata(dir, &instant);
    assert_eq!(metadata.operation_type.as_deref(), Some(operation.as_ref()));
    replaced(&metadata)
}

/// Insert overwrite replaces the file groups of the partitions its statuses
/// write, a partition delete those of the partitions it names (one with no
/// file group keeps an empty entry, as in Java), and insert overwrite table
/// every latest file group; each completes as a replacecommit whose rows
/// read back exactly, with the metadata table off and on.
#[tokio::test]
async fn test_commit_replace_operations_partitioned() {
    use WriteOperationType::*;
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let instant = table.start_commit(Insert).await.unwrap();
        let statuses = vec![
            stage(&table, &instant, "sf", "group-0", &[("a", 1), ("b", 2)]).await,
            stage(&table, &instant, "nyc", "group-1", &[("c", 3)]).await,
            stage(&table, &instant, "la", "group-2", &[("d", 4)]).await,
        ];
        table
            .commit(&instant, statuses, &schema(), &CommitOptions::new())
            .await
            .unwrap();

        let files: &[StagedFile] = &[("sf", "group-3", &[("a", 10), ("e", 5)])];
        let replaced = commit_replace(
            &mut table,
            dir.path(),
            InsertOverwrite,
            files,
            &StartCommitOptions::new(),
        )
        .await;
        assert_eq!(replaced, replace_map(&[("city=sf", &["group-0"])]), "{ctx}");
        let after_overwrite = expected(&[("a", 10), ("e", 5), ("c", 3), ("d", 4)]);
        assert_eq!(rows(dir.path()).await, after_overwrite, "{ctx}");

        let options = StartCommitOptions::new().with_partition_paths(["city=la", "city=none"]);
        let replaced = commit_replace(&mut table, dir.path(), DeletePartition, &[], &options).await;
        let expected_replaced = replace_map(&[("city=la", &["group-2"]), ("city=none", &[])]);
        assert_eq!(replaced, expected_replaced, "{ctx}");
        let after_delete = expected(&[("a", 10), ("e", 5), ("c", 3)]);
        assert_eq!(rows(dir.path()).await, after_delete, "{ctx}");

        // A static overwrite replaces only the partition it names: its rows
        // in a new partition and in an existing one, sf, are plain inserts,
        // and sf keeps its file group.
        let files: &[StagedFile] = &[
            ("new", "group-5", &[("m", 7)]),
            ("sf", "group-6", &[("q", 8)]),
        ];
        let options = StartCommitOptions::new().with_partition_paths(["city=nyc"]);
        let replaced =
            commit_replace(&mut table, dir.path(), InsertOverwrite, files, &options).await;
        assert_eq!(
            replaced,
            replace_map(&[("city=nyc", &["group-1"])]),
            "{ctx}"
        );
        let after_static = expected(&[("a", 10), ("e", 5), ("q", 8), ("m", 7)]);
        assert_eq!(rows(dir.path()).await, after_static, "{ctx}");

        // An overwrite with no statuses empties the partitions it names.
        let options = StartCommitOptions::new().with_partition_paths(["city=sf"]);
        let replaced = commit_replace(&mut table, dir.path(), InsertOverwrite, &[], &options).await;
        let expected_replaced = replace_map(&[("city=sf", &["group-3", "group-6"])]);
        assert_eq!(replaced, expected_replaced, "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("m", 7)]), "{ctx}");

        // Every partition the table lists, with or without file groups.
        let files: &[StagedFile] = &[("nyc", "group-4", &[("f", 6)])];
        let replaced = commit_replace(
            &mut table,
            dir.path(),
            InsertOverwriteTable,
            files,
            &StartCommitOptions::new(),
        )
        .await;
        let expected_replaced = replace_map(&[
            ("city=sf", &[]),
            ("city=nyc", &[]),
            ("city=la", &[]),
            ("city=new", &["group-5"]),
        ]);
        assert_eq!(replaced, expected_replaced, "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("f", 6)]), "{ctx}");
    }
}

/// The three replace operations on an unpartitioned table, with the
/// metadata table off and on.
#[tokio::test]
async fn test_commit_replace_operations_unpartitioned() {
    use WriteOperationType::*;
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table =
            create_table_with(dir.path(), metadata, false, TableTypeValue::CopyOnWrite).await;
        let instant = table.start_commit(Insert).await.unwrap();
        let status = stage(&table, &instant, "", "group-0", &[("a", 1), ("b", 2)]).await;
        table
            .commit(&instant, vec![status], &schema(), &CommitOptions::new())
            .await
            .unwrap();

        let files: &[StagedFile] = &[("", "group-1", &[("a", 10)])];
        let replaced = commit_replace(
            &mut table,
            dir.path(),
            InsertOverwrite,
            files,
            &StartCommitOptions::new(),
        )
        .await;
        assert_eq!(replaced, replace_map(&[("", &["group-0"])]), "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("a", 10)]), "{ctx}");

        let files: &[StagedFile] = &[("", "group-2", &[("c", 3)])];
        let replaced = commit_replace(
            &mut table,
            dir.path(),
            InsertOverwriteTable,
            files,
            &StartCommitOptions::new(),
        )
        .await;
        assert_eq!(replaced, replace_map(&[("", &["group-1"])]), "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("c", 3)]), "{ctx}");

        let options = StartCommitOptions::new().with_partition_paths([""]);
        let replaced = commit_replace(&mut table, dir.path(), DeletePartition, &[], &options).await;
        assert_eq!(replaced, replace_map(&[("", &["group-2"])]), "{ctx}");
        assert!(rows(dir.path()).await.is_empty(), "{ctx}");
    }
}

/// Against a commit that completed after the replacecommit started, whether
/// requested before or after it: a merge into a file group it replaces, or
/// another overwrite of its partition, is refused, leaving it inflight with
/// nothing on the metadata table; a file group a plain commit created in a
/// replaced partition, in one flush or merged into again in the same
/// instant, is not replaced and survives; and one in another
/// partition does not conflict. Once committed, a time-travel read before
/// the replacecommit returns the rows it replaced, an incremental read from
/// it the rows it and that commit wrote, and one ending when that commit
/// completed only that commit's rows.
#[tokio::test]
async fn test_commit_replace_with_concurrent_commit() {
    for requested in ["before", "after"] {
        let writes = [
            "other partition",
            "merge",
            "new file group",
            "create then merge",
            "overwrite",
        ];
        for later_write in writes {
            let ctx = format!("later commit requested {requested}, writes {later_write}");
            let dir = tempfile::tempdir().unwrap();
            let mut table = create_table(dir.path(), true).await;
            let base = commit_base(&mut table).await;
            let later_operation = if later_write == "overwrite" {
                WriteOperationType::InsertOverwrite
            } else {
                WriteOperationType::Upsert
            };
            let mut operations = [later_operation, WriteOperationType::InsertOverwrite];
            if requested == "after" {
                operations.reverse();
            }
            let mut started = Vec::new();
            for operation in operations {
                started.push(table.start_commit(operation).await.unwrap());
            }
            if requested == "after" {
                started.reverse();
            }
            let (later, overwrite) = (started[0].clone(), started[1].clone());
            let staged = stage(&table, &overwrite, "sf", "group-9", &[("z", 26)]).await;
            let statuses = match later_write {
                "merge" => vec![merge(&table, &later, "sf", &base, &[("a", 100)]).await],
                "new file group" | "overwrite" => {
                    vec![stage(&table, &later, "sf", "group-1", &[("c", 3)]).await]
                }
                // The merged status keeps this flush's previous commit, the
                // later instant itself.
                "create then merge" => {
                    let created = stage(&table, &later, "sf", "group-1", &[("c", 0)]).await;
                    let merged = merge(&table, &later, "sf", &path(&created), &[("c", 3)]).await;
                    vec![created, merged]
                }
                _ => vec![stage(&table, &later, "nyc", "group-1", &[("c", 3)]).await],
            };
            table
                .commit(&later, statuses, &schema(), &CommitOptions::new())
                .await
                .unwrap();
            let before = rows(dir.path()).await;

            let committed = table
                .commit(&overwrite, vec![staged], &schema(), &CommitOptions::new())
                .await;
            if let Some(group) = match later_write {
                "merge" => Some("group-0"),
                "overwrite" => Some("group-1"),
                _ => None,
            } {
                let error = committed.unwrap_err();
                assert!(
                    is_conflict(
                        &error,
                        WriteConflictReason::ConflictingWrite,
                        &[
                            &format!("conflicts with commit {later}"),
                            &format!("wrote file group '{group}' in partition 'city=sf'"),
                        ]
                    ),
                    "{ctx}: {error}"
                );
                assert_eq!(table.pending_commits().await.unwrap(), [overwrite.as_str()]);
                assert!(metadata_writes(dir.path(), &overwrite).is_empty(), "{ctx}");
                assert_eq!(rows(dir.path()).await, before, "{ctx}");
                assert!(table.rollback(&overwrite).await.unwrap());
                assert!(table.pending_commits().await.unwrap().is_empty());
                assert_eq!(rows(dir.path()).await, before, "{ctx}");
                continue;
            }
            committed.unwrap();
            let replaced = replaced(&replace_commit_metadata(dir.path(), &overwrite));
            assert_eq!(replaced, replace_map(&[("city=sf", &["group-0"])]), "{ctx}");
            let written = expected(&[("c", 3), ("z", 26)]);
            assert_eq!(rows(dir.path()).await, written, "{ctx}");
            // As of the instant requested last before the replacecommit,
            // whose requested time bounds a time-travel read.
            let (as_of, before_overwrite) = if requested == "before" {
                (later.clone(), expected(&[("a", 1), ("b", 2), ("c", 3)]))
            } else {
                (instant_of(&base), expected(&[("a", 1), ("b", 2)]))
            };
            let as_of = ReadOptions::new().with_as_of_timestamp(&as_of);
            let as_of = rows_with(dir.path(), &as_of).await;
            assert_eq!(as_of, before_overwrite, "{ctx}: time travel");
            let incremental = ReadOptions::new()
                .with_query_type(QueryType::Incremental)
                .with_start_timestamp(&overwrite);
            let incremental = rows_with(dir.path(), &incremental).await;
            assert_eq!(incremental, written, "{ctx}: incremental");
            // A window ending between the replacecommit's requested and
            // completion times holds only the other commit.
            let window = ReadOptions::new()
                .with_query_type(QueryType::Incremental)
                .with_start_timestamp(completion_time(dir.path(), &instant_of(&base)))
                .with_end_timestamp(completion_time(dir.path(), &later));
            let window = rows_with(dir.path(), &window).await;
            assert_eq!(window, expected(&[("c", 3)]), "{ctx}: bounded incremental");
        }
    }
}

/// A replacecommit that lands between the commit's two critical sections
/// and replaces a file group this commit replaces conflicts with it.
#[tokio::test]
async fn test_commit_replace_conflicts_with_replacecommit_between_locks() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        detecting_table(dir.path(), metadata).await;
        let mut table = Table::new_with_options(&uri, [SLOW_HEARTBEAT])
            .await
            .unwrap();
        commit_base(&mut table).await;
        let overwrite = table
            .start_commit(WriteOperationType::InsertOverwrite)
            .await
            .unwrap();
        let staged = stage(&table, &overwrite, "sf", "group-9", &[("z", 26)]).await;
        let (delete_tx, delete_rx) = futures::channel::oneshot::channel();
        let aged = overwrite.clone();
        let task = async move {
            // Stored late, as by a stalled refresher: the other handle sees it
            // expired and starts its instant, while this handle's own clock
            // does not.
            age_heartbeat(Path::new(&uri), &aged);
            let mut other = Table::new(&uri).await.unwrap();
            let options = StartCommitOptions::new().with_partition_paths(["city=sf"]);
            let delete = other
                .start_commit_with_options(WriteOperationType::DeletePartition, &options)
                .await
                .unwrap();
            other
                .commit(&delete, Vec::new(), &schema(), &CommitOptions::new())
                .await
                .unwrap();
            delete_tx.send(delete).unwrap();
        };
        // The marker listing runs after the first critical section.
        let marker_dir = format!(".hoodie/.temp/{overwrite}");
        let store = BeforeRequestStore::before_list(
            table.file_system_view.storage.object_store.clone(),
            move |prefix| prefix.as_ref().ends_with(&marker_dir),
            task.boxed(),
        );
        set_store(&mut table, store.clone());
        let error = table
            .commit(&overwrite, vec![staged], &schema(), &CommitOptions::new())
            .await
            .unwrap_err();
        assert!(!store.is_armed(), "{ctx}");
        let delete = delete_rx.await.unwrap();
        assert!(
            is_conflict(
                &error,
                WriteConflictReason::ConflictingWrite,
                &[
                    &format!("conflicts with commit {delete}"),
                    "replaced file group 'group-0' in partition 'city=sf'",
                ]
            ),
            "{ctx}: {error}"
        );
        assert_eq!(table.pending_commits().await.unwrap(), [overwrite.as_str()]);
        assert!(metadata_writes(dir.path(), &overwrite).is_empty(), "{ctx}");
        assert!(rows(dir.path()).await.is_empty(), "{ctx}");
    }
}

/// While a clustering is pending, whose plan this crate does not read, a
/// replacecommit and a merge into an existing file group are refused, and a
/// commit that only creates file groups is not; once it is gone, both
/// commit.
#[tokio::test]
async fn test_commit_refused_while_clustering_pending() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), true).await;
    let base = commit_base(&mut table).await;
    let overwrite = table
        .start_commit(WriteOperationType::InsertOverwrite)
        .await
        .unwrap();
    let replacement = stage(&table, &overwrite, "nyc", "group-9", &[("z", 26)]).await;
    let upsert = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let merged = merge(&table, &upsert, "sf", &base, &[("a", 10), ("b", 2)]).await;
    let clustering = dir
        .path()
        .join(".hoodie/timeline/20200101000000000.clustering.requested");
    std::fs::write(&clustering, b"").unwrap();
    for (instant, status) in [(&overwrite, &replacement), (&upsert, &merged)] {
        let error = table
            .commit(
                instant,
                vec![status.clone()],
                &schema(),
                &CommitOptions::new(),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("clustering 20200101000000000 is pending"),
            "{error}"
        );
        assert!(metadata_writes(dir.path(), instant).is_empty());
    }
    let insert = table
        .start_commit(WriteOperationType::Insert)
        .await
        .unwrap();
    let created = stage(&table, &insert, "la", "group-2", &[("d", 4)]).await;
    table
        .commit(&insert, vec![created], &schema(), &CommitOptions::new())
        .await
        .unwrap();
    std::fs::remove_file(&clustering).unwrap();
    for (instant, status) in [(&overwrite, replacement), (&upsert, merged)] {
        table
            .commit(instant, vec![status], &schema(), &CommitOptions::new())
            .await
            .unwrap();
    }
    assert_eq!(
        rows(dir.path()).await,
        expected(&[("a", 10), ("b", 2), ("d", 4), ("z", 26)])
    );
}

/// What lands between the commit's two critical sections: a clustering
/// requested then refuses the replacecommit at the second, and a file group
/// another commit creates then in a replaced partition is not among the
/// replaced ones and survives the overwrite, as in Java.
#[tokio::test]
async fn test_commit_replace_between_locks() {
    for landing in ["clustering", "new file group"] {
        let ctx = format!("between the locks: {landing}");
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        detecting_table(dir.path(), true).await;
        let mut table = Table::new_with_options(&uri, [SLOW_HEARTBEAT])
            .await
            .unwrap();
        commit_base(&mut table).await;
        let overwrite = table
            .start_commit(WriteOperationType::InsertOverwrite)
            .await
            .unwrap();
        let staged = stage(&table, &overwrite, "sf", "group-9", &[("z", 26)]).await;
        let timeline = dir.path().join(".hoodie/timeline");
        let aged = overwrite.clone();
        let task = async move {
            if landing == "clustering" {
                let requested = timeline.join("20200101000000000.clustering.requested");
                std::fs::write(requested, b"").unwrap();
                return;
            }
            // Stored late, as by a stalled refresher: the other handle sees it
            // expired and starts its instant, while this handle's own clock
            // does not.
            age_heartbeat(Path::new(&uri), &aged);
            let mut other = Table::new(&uri).await.unwrap();
            let insert = other
                .start_commit(WriteOperationType::Insert)
                .await
                .unwrap();
            let created = stage(&other, &insert, "sf", "group-1", &[("c", 3)]).await;
            other
                .commit(&insert, vec![created], &schema(), &CommitOptions::new())
                .await
                .unwrap();
        };
        // The marker listing runs after the first critical section.
        let marker_dir = format!(".hoodie/.temp/{overwrite}");
        let store = BeforeRequestStore::before_list(
            table.file_system_view.storage.object_store.clone(),
            move |prefix| prefix.as_ref().ends_with(&marker_dir),
            task.boxed(),
        );
        set_store(&mut table, store.clone());
        let committed = table
            .commit(&overwrite, vec![staged], &schema(), &CommitOptions::new())
            .await;
        assert!(!store.is_armed(), "{ctx}");
        if landing == "clustering" {
            let error = committed.unwrap_err().to_string();
            assert!(
                error.contains("clustering 20200101000000000 is pending"),
                "{ctx}: {error}"
            );
            assert_eq!(table.pending_commits().await.unwrap(), [overwrite.as_str()]);
            assert!(metadata_writes(dir.path(), &overwrite).is_empty(), "{ctx}");
            continue;
        }
        committed.unwrap();
        let replaced = replaced(&replace_commit_metadata(dir.path(), &overwrite));
        assert_eq!(replaced, replace_map(&[("city=sf", &["group-0"])]), "{ctx}");
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("c", 3), ("z", 26)]),
            "{ctx}"
        );
    }
}

/// The replaced file groups are listed when the commit runs, not from the
/// timeline the handle loaded: a file group another handle committed before
/// the overwrite started is replaced.
#[tokio::test]
async fn test_commit_replace_lists_file_groups_at_commit() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        commit_base(&mut table).await;
        let mut other = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let instant = other
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let status = stage(&other, &instant, "sf", "group-1", &[("c", 3)]).await;
        other
            .commit(&instant, vec![status], &schema(), &CommitOptions::new())
            .await
            .unwrap();
        let files: &[StagedFile] = &[("sf", "group-2", &[("z", 26)])];
        let replaced = commit_replace(
            &mut table,
            dir.path(),
            WriteOperationType::InsertOverwrite,
            files,
            &StartCommitOptions::new(),
        )
        .await;
        let expected_replaced = replace_map(&[("city=sf", &["group-0", "group-1"])]);
        assert_eq!(replaced, expected_replaced, "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("z", 26)]), "{ctx}");
    }
}

/// An inflight replacecommit is recommitted from its statuses, and a
/// recommit of the completed one keeps its commit; another one is listed
/// as pending and rolled back, deleting its staged file and its instant.
#[tokio::test]
async fn test_recommit_and_rollback_replacecommit() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        commit_base(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::InsertOverwriteTable)
            .await
            .unwrap();
        let status = stage(&table, &instant, "nyc", "group-1", &[("c", 3)]).await;
        let mut restarted = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let first = restarted
            .recommit(
                &instant,
                vec![status.clone()],
                &schema(),
                &CommitOptions::new(),
            )
            .await
            .unwrap();
        let replaced = replaced(&replace_commit_metadata(dir.path(), &instant));
        // Storage lists the partition the staged file created; the metadata
        // table lists it only once a commit adds it, as in Java.
        let expected_replaced = if metadata {
            replace_map(&[("city=sf", &["group-0"])])
        } else {
            replace_map(&[("city=sf", &["group-0"]), ("city=nyc", &[])])
        };
        assert_eq!(replaced, expected_replaced, "{ctx}");
        let again = restarted
            .recommit(&instant, vec![status], &schema(), &CommitOptions::new())
            .await
            .unwrap();
        assert_eq!(again.completion_time, first.completion_time, "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("c", 3)]), "{ctx}");

        let abandoned = table
            .start_commit(WriteOperationType::InsertOverwrite)
            .await
            .unwrap();
        let staged = path(&stage(&table, &abandoned, "nyc", "group-2", &[("d", 4)]).await);
        assert_eq!(table.pending_commits().await.unwrap(), [abandoned.as_str()]);
        assert!(table.rollback(&abandoned).await.unwrap());
        assert!(!dir.path().join(&staged).exists(), "{ctx}");
        let timeline = instant_files(&dir.path().join(".hoodie/timeline"), &abandoned);
        assert!(timeline.is_empty(), "{ctx}: {timeline:?}");
        assert!(table.pending_commits().await.unwrap().is_empty(), "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("c", 3)]), "{ctx}");
    }
}

/// Partition paths an operation does not take, a partition delete with
/// none, and a malformed path are refused before anything is stored.
#[tokio::test]
async fn test_start_commit_partition_paths_refused() {
    use WriteOperationType::*;
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), true).await;
    commit_base(&mut table).await;
    let timeline = || {
        std::fs::read_dir(dir.path().join(".hoodie/timeline"))
            .unwrap()
            .count()
    };
    let before = timeline();
    let paths = |path: &str| StartCommitOptions::new().with_partition_paths([path]);
    let not_taken = "partition paths are for INSERT_OVERWRITE and DELETE_PARTITION";
    let malformed = "is not a partition path";
    let cases: Vec<(WriteOperationType, StartCommitOptions, &str)> = vec![
        (Insert, paths("city=sf"), not_taken),
        (Upsert, paths("city=sf"), not_taken),
        (InsertOverwriteTable, paths("city=sf"), not_taken),
        (
            DeletePartition,
            StartCommitOptions::new(),
            "names no partitions",
        ),
        (DeletePartition, paths(""), malformed),
        (DeletePartition, paths("/city=sf"), malformed),
        (InsertOverwrite, paths("city=sf/"), malformed),
        (InsertOverwrite, paths("a//b"), malformed),
        (DeletePartition, paths("city=sf/.."), malformed),
        (DeletePartition, paths("./city=sf"), malformed),
    ];
    for (operation, options, message) in cases {
        let error = table
            .start_commit_with_options(operation, &options)
            .await
            .unwrap_err()
            .to_string();
        let ctx = format!("{operation:?} {:?}: {error}", options.partition_paths);
        assert!(error.contains(message), "{ctx}");
        assert!(table.pending_commits().await.unwrap().is_empty(), "{ctx}");
        assert_eq!(timeline(), before, "{ctx}");
    }
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table_with(dir.path(), true, false, TableTypeValue::CopyOnWrite).await;
    let error = table
        .start_commit_with_options(DeletePartition, &paths("city=sf"))
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains(malformed), "unpartitioned: {error}");
}

/// Input an operation does not take is refused at commit before any side
/// effect, leaving the instant inflight and its staged file in place: a
/// status of a partition delete, one merged from a base file in an
/// overwrite, and a partition delete whose requested file, as another writer
/// may store it, records no partitions, is empty, or records malformed ones.
#[tokio::test]
async fn test_commit_replace_input_refused() {
    use WriteOperationType::*;
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), true).await;
    let base = commit_base(&mut table).await;
    let delete_sf = StartCommitOptions::new().with_partition_paths(["city=sf"]);
    let cases = [
        (DeletePartition, "status", "writes no files"),
        (InsertOverwrite, "merge", "writes only new file groups"),
        (DeletePartition, "unrecorded", "names no partitions"),
        (
            DeletePartition,
            "empty requested file",
            "names no partitions",
        ),
        (
            DeletePartition,
            "garbled",
            "records unreadable partition paths",
        ),
    ];
    for (operation, input, message) in cases {
        let options = if operation == DeletePartition {
            delete_sf.clone()
        } else {
            StartCommitOptions::new()
        };
        let instant = table
            .start_commit_with_options(operation, &options)
            .await
            .unwrap();
        let requested = dir
            .path()
            .join(".hoodie/timeline")
            .join(format!("{instant}.replacecommit.requested"));
        let mut rewritten = HoodieRequestedReplaceMetadata::for_operation(operation.as_ref());
        match input {
            "unrecorded" => std::fs::write(&requested, rewritten.to_avro_bytes().unwrap()).unwrap(),
            "empty requested file" => std::fs::write(&requested, b"").unwrap(),
            "garbled" => {
                rewritten
                    .extra_metadata
                    .get_or_insert_default()
                    .insert("partitionPaths".into(), "city=sf".into());
                std::fs::write(&requested, rewritten.to_avro_bytes().unwrap()).unwrap();
            }
            _ => {}
        }
        let status = if input == "merge" {
            merge(&table, &instant, "sf", &base, &[("a", 100)]).await
        } else {
            stage(&table, &instant, "nyc", "group-1", &[("c", 3)]).await
        };
        let staged = path(&status);
        let statuses = if matches!(input, "status" | "merge") {
            vec![status]
        } else {
            Vec::new()
        };
        let error = table
            .commit(&instant, statuses, &schema(), &CommitOptions::new())
            .await
            .unwrap_err()
            .to_string();
        let ctx = format!("{operation:?} {input}: {error}");
        assert!(error.contains(message), "{ctx}");
        assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
        assert!(dir.path().join(&staged).exists(), "{ctx}");
        assert!(metadata_writes(dir.path(), &instant).is_empty(), "{ctx}");
        assert!(table.rollback(&instant).await.unwrap());
    }
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
}

/// The data schema of an append handle, with the delete marker.
fn mor_schema() -> SchemaRef {
    let mut fields = schema().fields().to_vec();
    fields.push(Arc::new(Field::new(
        "_hoodie_is_deleted",
        DataType::Boolean,
        false,
    )));
    Arc::new(Schema::new(fields))
}

/// Marks and stages log `version` of the group `file_id` in `city`, upserting
/// `rows` and deleting `deletes`, from the group's latest `slice` of base
/// and log paths.
#[allow(clippy::too_many_arguments)]
async fn append(
    table: &Table,
    instant: &str,
    city: &str,
    file_id: &str,
    slice: (Option<&str>, &[&str]),
    version: i32,
    rows: &[(&str, i64)],
    deletes: &[&str],
) -> WriteStatus {
    let mut handle = AppendHandle::builder(table.base_url().as_str())
        .with_resolved_options(table.hudi_options())
        .with_data_schema(mor_schema())
        .with_instant_time(instant)
        .with_partition_path(partition(city))
        .with_file_id(file_id)
        .with_write_token("0-1-0")
        .with_task_partition_id(0)
        .with_file_slice(slice.0, slice.1)
        .with_log_version(version)
        .build()
        .unwrap();
    handle.create_marker().await.unwrap();
    let keys: Vec<&str> = rows
        .iter()
        .map(|r| r.0)
        .chain(deletes.iter().copied())
        .collect();
    let ids = Arc::new(StringArray::from(keys.clone())) as ArrayRef;
    let values = rows.iter().map(|r| r.1).chain(deletes.iter().map(|_| 0));
    let deleted = rows
        .iter()
        .map(|_| false)
        .chain(deletes.iter().map(|_| true));
    let batch = RecordBatch::try_from_iter([
        ("_hoodie_record_key", ids.clone()),
        ("id", ids),
        ("city", Arc::new(StringArray::from(vec![city; keys.len()]))),
        ("value", Arc::new(Int64Array::from_iter_values(values))),
        (
            "_hoodie_is_deleted",
            Arc::new(BooleanArray::from_iter(deleted.map(Some))),
        ),
    ])
    .unwrap();
    handle.write(&batch).await.unwrap();
    handle.close().await.unwrap()
}

/// The completed deltacommit metadata of `instant`.
fn delta_commit_metadata(dir: &Path, instant: &str) -> HoodieCommitMetadata {
    let timeline = dir.join(".hoodie/timeline");
    let completed: Vec<_> = instant_files(&timeline, instant)
        .into_iter()
        .filter(|name| name.contains('_') && name.ends_with(".deltacommit"))
        .collect();
    assert_eq!(completed.len(), 1, "{completed:?}");
    HoodieCommitMetadata::from_avro_bytes(&std::fs::read(timeline.join(&completed[0])).unwrap())
        .unwrap()
}

async fn create_mor_table(dir: &Path, metadata: bool, partitioned: bool) -> Table {
    create_table_with(dir, metadata, partitioned, TableTypeValue::MergeOnRead).await
}

/// Commits `statuses` of `instant` with default options.
async fn commit_all(table: &mut Table, instant: &str, statuses: Vec<WriteStatus>) {
    table
        .commit(instant, statuses, &schema(), &CommitOptions::new())
        .await
        .unwrap();
}

/// On a merge-on-read table, create and append statuses complete as a
/// deltacommit whose rows the merged view reads back exactly, with the
/// metadata table off and on: inserts into new base files, a log of updates
/// and a delete beside a new file group, and two flushes into one group.
/// Each log keeps its own delta write stat, as Java's version 8 append
/// handle writes it.
#[tokio::test]
async fn test_commit_mor_create_and_append_statuses() {
    use WriteOperationType::*;
    for (partitioned, metadata) in [(true, false), (true, true), (false, false), (false, true)] {
        let ctx = format!("partitioned: {partitioned}, metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_mor_table(dir.path(), metadata, partitioned).await;
        let (sf, nyc) = if partitioned { ("sf", "nyc") } else { ("", "") };
        let first = table.start_commit(Insert).await.unwrap();
        let requested = format!(".hoodie/timeline/{first}.deltacommit.requested");
        assert!(dir.path().join(requested).exists(), "{ctx}");
        assert_eq!(table.pending_commits().await.unwrap(), [first.as_str()]);
        let statuses = vec![
            stage(&table, &first, sf, "group-0", &[("a", 1), ("b", 2)]).await,
            stage(&table, &first, nyc, "group-1", &[("c", 3)]).await,
        ];
        let (base_0, base_1) = (path(&statuses[0]), path(&statuses[1]));
        commit_all(&mut table, &first, statuses).await;
        let after_insert = expected(&[("a", 1), ("b", 2), ("c", 3)]);
        assert_eq!(rows(dir.path()).await, after_insert, "{ctx}");

        let second = table.start_commit(Upsert).await.unwrap();
        let log = append(
            &table,
            &second,
            sf,
            "group-0",
            (Some(&base_0), &[]),
            1,
            &[("a", 10)],
            &["b"],
        )
        .await;
        let insert = stage(&table, &second, sf, "group-2", &[("d", 4)]).await;
        let log_path = path(&log);
        commit_all(&mut table, &second, vec![log, insert]).await;
        let after_upsert = expected(&[("a", 10), ("c", 3), ("d", 4)]);
        assert_eq!(rows(dir.path()).await, after_upsert, "{ctx}");
        let metadata_two = delta_commit_metadata(dir.path(), &second);
        assert_eq!(
            metadata_two.operation_type.as_deref(),
            Some("UPSERT"),
            "{ctx}"
        );
        let (_, stat) = metadata_two
            .iter_write_stats()
            .find(|(_, stat)| stat.path.as_deref() == Some(log_path.as_str()))
            .unwrap();
        assert_eq!(
            stat.log_files,
            Some(vec![file_name(&log_path).to_string()]),
            "{ctx}"
        );
        assert_eq!(stat.log_version, Some(1), "{ctx}");
        assert_eq!(stat.base_file.as_deref(), Some(""), "{ctx}");
        assert_eq!(stat.prev_commit.as_deref(), Some(second.as_str()), "{ctx}");
        assert_eq!(
            (stat.num_update_writes, stat.num_deletes),
            (Some(1), Some(1)),
            "{ctx}"
        );

        let third = table.start_commit(Upsert).await.unwrap();
        let flushes = vec![
            append(
                &table,
                &third,
                nyc,
                "group-1",
                (Some(&base_1), &[]),
                1,
                &[("c", 30)],
                &[],
            )
            .await,
            append(
                &table,
                &third,
                nyc,
                "group-1",
                (Some(&base_1), &[]),
                2,
                &[("h", 8)],
                &[],
            )
            .await,
        ];
        let mut paths: Vec<String> = flushes.iter().map(path).collect();
        commit_all(&mut table, &third, flushes).await;
        let mut stats: Vec<String> = delta_commit_metadata(dir.path(), &third)
            .iter_write_stats()
            .map(|(_, stat)| stat.path.clone().unwrap())
            .collect();
        stats.sort();
        paths.sort();
        assert_eq!(stats, paths, "{ctx}");
        let after_flushes = expected(&[("a", 10), ("c", 30), ("d", 4), ("h", 8)]);
        assert_eq!(rows(dir.path()).await, after_flushes, "{ctx}");

        // A new file group of a log only, as an append handle with no slice
        // writes it.
        let fourth = table.start_commit(Upsert).await.unwrap();
        let log_only = append(
            &table,
            &fourth,
            nyc,
            "group-3",
            (None, &[]),
            1,
            &[("k", 11)],
            &[],
        )
        .await;
        let log_only_path = path(&log_only);
        assert_eq!(log_only.stat().num_inserts, Some(1), "{ctx}");
        commit_all(&mut table, &fourth, vec![log_only]).await;
        let after_log_only = expected(&[("a", 10), ("c", 30), ("d", 4), ("h", 8), ("k", 11)]);
        assert_eq!(rows(dir.path()).await, after_log_only, "{ctx}");
        assert!(table.pending_commits().await.unwrap().is_empty(), "{ctx}");
        if metadata {
            for log in [&log_path, &log_only_path] {
                let on_disk = std::fs::metadata(dir.path().join(log)).unwrap().len();
                let recorded = metadata_file_size(dir.path(), log).await;
                assert_eq!(recorded, on_disk as i64, "{ctx}: {log}");
            }
        }
    }
}

/// The size the metadata table's `files` partition records for `path`.
async fn metadata_file_size(dir: &Path, path: &str) -> i64 {
    let table = Table::new(dir.to_str().unwrap()).await.unwrap();
    let schema = table.get_partition_schema().await.unwrap();
    let pruner =
        crate::table::partition::PartitionPruner::new(&[], &schema, table.hudi_configs.as_ref())
            .unwrap();
    let records = table
        .read_metadata_table_files_partition(&pruner)
        .await
        .unwrap();
    let (partition, name) = path.rsplit_once('/').unwrap_or(("", path));
    records[partition].files[name].size
}

/// Commits one base file with `a` in `city=sf` and a log updating it,
/// returning the base and log paths.
async fn commit_mor_base_and_log(table: &mut Table) -> (String, String) {
    let first = table
        .start_commit(WriteOperationType::Insert)
        .await
        .unwrap();
    let status = stage(table, &first, "sf", "group-0", &[("a", 1)]).await;
    let base = path(&status);
    commit_all(table, &first, vec![status]).await;
    let second = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let log = append(
        table,
        &second,
        "sf",
        "group-0",
        (Some(&base), &[]),
        1,
        &[("a", 2)],
        &[],
    )
    .await;
    let log_path = path(&log);
    commit_all(table, &second, vec![log]).await;
    (base, log_path)
}

/// A log an append handle marked and staged but the commit leaves out, as
/// a failed flush's is, is deleted and never read.
#[tokio::test]
async fn test_commit_mor_marked_log_without_status_deleted() {
    for metadata in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_mor_table(dir.path(), metadata, true).await;
        let (base, _) = commit_mor_base_and_log(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let kept = append(
            &table,
            &instant,
            "sf",
            "group-0",
            (Some(&base), &[]),
            1,
            &[("a", 3)],
            &[],
        )
        .await;
        let failed = append(
            &table,
            &instant,
            "sf",
            "group-0",
            (Some(&base), &[]),
            2,
            &[("a", 4)],
            &[],
        )
        .await;
        let failed = path(&failed);
        assert!(dir.path().join(&failed).exists());
        commit_all(&mut table, &instant, vec![kept]).await;
        assert!(!dir.path().join(&failed).exists());
        assert_eq!(rows(dir.path()).await, expected(&[("a", 3)]));
    }
}

/// An inflight deltacommit is recommitted from its statuses, and a recommit
/// of the completed one keeps its commit; another one is listed as pending
/// and rolled back, deleting its log and its instant.
#[tokio::test]
async fn test_recommit_and_rollback_deltacommit() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_mor_table(dir.path(), metadata, true).await;
        let (base, _) = commit_mor_base_and_log(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = append(
            &table,
            &instant,
            "sf",
            "group-0",
            (Some(&base), &[]),
            1,
            &[("a", 3)],
            &[],
        )
        .await;
        let mut restarted = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let first = restarted
            .recommit(
                &instant,
                vec![status.clone()],
                &schema(),
                &CommitOptions::new(),
            )
            .await
            .unwrap();
        let again = restarted
            .recommit(&instant, vec![status], &schema(), &CommitOptions::new())
            .await
            .unwrap();
        assert_eq!(again.completion_time, first.completion_time, "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("a", 3)]), "{ctx}");

        let abandoned = table
            .start_commit(WriteOperationType::Delete)
            .await
            .unwrap();
        let staged = append(
            &table,
            &abandoned,
            "sf",
            "group-0",
            (Some(&base), &[]),
            1,
            &[],
            &["a"],
        )
        .await;
        let staged = path(&staged);
        assert_eq!(table.pending_commits().await.unwrap(), [abandoned.as_str()]);
        assert!(table.rollback(&abandoned).await.unwrap());
        assert!(!dir.path().join(&staged).exists(), "{ctx}");
        let timeline = instant_files(&dir.path().join(".hoodie/timeline"), &abandoned);
        assert!(timeline.is_empty(), "{ctx}: {timeline:?}");
        assert!(metadata_writes(dir.path(), &abandoned).is_empty(), "{ctx}");
        assert!(table.pending_commits().await.unwrap().is_empty(), "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("a", 3)]), "{ctx}");
    }
}

/// A log is refused when a replacecommit that completed after its instant
/// started retired its file group, and stays inflight. A compaction that
/// completed meanwhile does not conflict, as on Java's version 8 timeline:
/// the log attaches to the compacted slice by its completion time. Nor does
/// a compaction conflict with an overwrite, since Java leaves compactions
/// out of a merge-on-read table's candidate instants.
#[tokio::test]
async fn test_commit_mor_conflicts() {
    for metadata in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_mor_table(dir.path(), metadata, true).await;
        let (base, log) = commit_mor_base_and_log(&mut table).await;

        let upsert = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let slice = (Some(base.as_str()), &[log.as_str()][..]);
        let staged = append(&table, &upsert, "sf", "group-0", slice, 1, &[("a", 3)], &[]).await;
        let compacted = table.compact().await.unwrap().requested_time.unwrap();
        assert!(compacted > upsert);
        commit_all(&mut table, &upsert, vec![staged]).await;
        assert_eq!(rows(dir.path()).await, expected(&[("a", 3)]));

        let overwrite = table
            .start_commit(WriteOperationType::InsertOverwrite)
            .await
            .unwrap();
        let replacement = stage(&table, &overwrite, "sf", "group-1", &[("z", 26)]).await;
        let compacted = table.compact().await.unwrap().requested_time.unwrap();
        assert!(compacted > overwrite);
        commit_all(&mut table, &overwrite, vec![replacement]).await;
        let replaced = replaced(&replace_commit_metadata(dir.path(), &overwrite));
        assert_eq!(replaced, replace_map(&[("city=sf", &["group-0"])]));
        assert_eq!(rows(dir.path()).await, expected(&[("z", 26)]));

        let late = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let retired = append(
            &table,
            &late,
            "sf",
            "group-0",
            (Some(&base), &[]),
            1,
            &[("a", 4)],
            &[],
        )
        .await;
        let error = table
            .commit(&late, vec![retired], &schema(), &CommitOptions::new())
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("retired file group 'group-0'"), "{error}");
        assert_eq!(table.pending_commits().await.unwrap(), [late.as_str()]);
        assert!(metadata_writes(dir.path(), &late).is_empty());
        assert_eq!(rows(dir.path()).await, expected(&[("z", 26)]));
    }
}

/// On a merge-on-read table a merged base file is refused, and so is a log
/// in an overwrite, before any side effect.
#[tokio::test]
async fn test_commit_mor_input_refused() {
    use WriteOperationType::*;
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_mor_table(dir.path(), true, true).await;
    let (base, _) = commit_mor_base_and_log(&mut table).await;
    for (operation, message) in [
        (Upsert, "takes no merged base file"),
        (InsertOverwrite, "is not a new base file"),
    ] {
        let instant = table.start_commit(operation).await.unwrap();
        let status = if operation == Upsert {
            // A merge handle refuses a merge-on-read table, so the status is
            // one another writer could hand over.
            let created = stage(&table, &instant, "sf", "group-0", &[("a", 5)]).await;
            let mut json = serde_json::to_value(&created).unwrap();
            json["stat"]["prevBaseFile"] = file_name(&base).into();
            serde_json::from_value(json).unwrap()
        } else {
            append(
                &table,
                &instant,
                "sf",
                "group-0",
                (Some(&base), &[]),
                1,
                &[("a", 5)],
                &[],
            )
            .await
        };
        let staged = path(&status);
        let error = table
            .commit(&instant, vec![status], &schema(), &CommitOptions::new())
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(message), "{operation:?}: {error}");
        assert!(dir.path().join(&staged).exists());
        assert!(metadata_writes(dir.path(), &instant).is_empty());
        assert!(table.rollback(&instant).await.unwrap());
    }
    assert_eq!(rows(dir.path()).await, expected(&[("a", 2)]));

    // An append handle refuses a copy-on-write table, so the log status is
    // one another writer could hand over.
    let cow = tempfile::tempdir().unwrap();
    let mut table = create_table(cow.path(), false).await;
    let instant = table.start_commit(Upsert).await.unwrap();
    let created = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
    let mut json = serde_json::to_value(&created).unwrap();
    json["stat"]["path"] = format!("city=sf/.group-0_{instant}.log.1_0-1-0").into();
    let status: WriteStatus = serde_json::from_value(json).unwrap();
    let error = table
        .commit(&instant, vec![status], &schema(), &CommitOptions::new())
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("copy-on-write commit takes no log file"),
        "{error}"
    );
    assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
    assert!(cow.path().join(path(&created)).exists());
}

/// A table below version 8 is refused before an instant is created.
#[tokio::test]
async fn test_start_commit_table_version_below_eight_refused() {
    let dir = tempfile::tempdir().unwrap();
    create_mor_table(dir.path(), false, true).await;
    let properties = dir.path().join(".hoodie/hoodie.properties");
    let text = std::fs::read_to_string(&properties).unwrap();
    let downgraded = text
        .replace("hoodie.table.version=9", "hoodie.table.version=6")
        .replace(
            "hoodie.timeline.layout.version=2",
            "hoodie.timeline.layout.version=1",
        );
    assert_ne!(downgraded, text);
    std::fs::write(&properties, downgraded).unwrap();
    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let error = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("table version 6"), "{error}");
    assert!(table.pending_commits().await.unwrap().is_empty());
}

/// On a merge-on-read table a handle lists a partition where it only
/// creates file groups once: the file IDs of later deltacommits come from
/// their commit metadata, so a reused one is refused without a listing.
#[tokio::test]
async fn test_commit_mor_insert_only_lists_partition_once() {
    use crate::storage::counting::CountingObjectStore;
    use crate::table::builder::TableBuilder;
    use object_store::local::LocalFileSystem;

    let dir = tempfile::tempdir().unwrap();
    let mut table = create_mor_table(dir.path(), false, true).await;
    commit_mor_base_and_log(&mut table).await;
    let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
    let mut table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
        .with_object_store(store)
        .build()
        .await
        .unwrap();
    let lists_partition = |from: usize| {
        counts.listed_prefixes()[from..]
            .iter()
            .any(|prefix| !prefix.contains(".hoodie") && prefix.ends_with("city=sf"))
    };
    let create = async |table: &mut Table, file_id: &str, key: &str| {
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let status = stage(table, &instant, "sf", file_id, &[(key, 0)]).await;
        let from = counts.listed_prefixes().len();
        let committed = table
            .commit(&instant, vec![status], &schema(), &CommitOptions::new())
            .await;
        (committed, lists_partition(from))
    };
    let (committed, listed) = create(&mut table, "group-1", "b").await;
    committed.unwrap();
    assert!(listed);
    let (committed, listed) = create(&mut table, "group-2", "c").await;
    committed.unwrap();
    assert!(!listed);
    let (committed, listed) = create(&mut table, "group-1", "d").await;
    let error = committed.unwrap_err().to_string();
    assert!(
        error.contains("'group-1'") && error.contains("that this commit creates"),
        "{error}"
    );
    assert!(!listed);
    assert_eq!(
        rows(dir.path()).await,
        expected(&[("a", 2), ("b", 0), ("c", 0)])
    );
}

/// A new file group whose ID a committed log-only group already has is
/// refused, whether the handle learned the ID from that commit's metadata or
/// lists the partition, and the group's rows stay readable.
#[tokio::test]
async fn test_commit_create_reusing_log_only_file_group_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_mor_table(dir.path(), false, true).await;
    let first = table
        .start_commit(WriteOperationType::Insert)
        .await
        .unwrap();
    let status = stage(&table, &first, "sf", "group-1", &[("a", 1)]).await;
    commit_all(&mut table, &first, vec![status]).await;
    let second = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let log = append(
        &table,
        &second,
        "sf",
        "group-0",
        (None, &[]),
        1,
        &[("b", 2)],
        &[],
    )
    .await;
    commit_all(&mut table, &second, vec![log]).await;

    let mut fresh = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    for (handle, table) in [("cached", &mut table), ("listing", &mut fresh)] {
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let status = stage(table, &instant, "sf", "group-0", &[("c", 3)]).await;
        let error = table
            .commit(&instant, vec![status], &schema(), &CommitOptions::new())
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("file group 'group-0'") && error.contains("that this commit creates"),
            "{handle}: {error}"
        );
        assert!(table.rollback(&instant).await.unwrap());
    }
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
}

/// A log is refused while a clustering is pending, as a merge is.
#[tokio::test]
async fn test_commit_log_refused_while_clustering_pending() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_mor_table(dir.path(), true, true).await;
    let (base, _) = commit_mor_base_and_log(&mut table).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let log = append(
        &table,
        &instant,
        "sf",
        "group-0",
        (Some(&base), &[]),
        1,
        &[("a", 3)],
        &[],
    )
    .await;
    let clustering = dir
        .path()
        .join(".hoodie/timeline/20200101000000000.clustering.requested");
    std::fs::write(&clustering, b"").unwrap();
    let error = table
        .commit(
            &instant,
            vec![log.clone()],
            &schema(),
            &CommitOptions::new(),
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("clustering 20200101000000000 is pending"),
        "{error}"
    );
    assert!(metadata_writes(dir.path(), &instant).is_empty());
    std::fs::remove_file(&clustering).unwrap();
    commit_all(&mut table, &instant, vec![log]).await;
    assert_eq!(rows(dir.path()).await, expected(&[("a", 3)]));
}

/// A table whose metadata table indexes only `index`, of the record index
/// and column stats.
async fn indexed_table(dir: &Path, table_type: TableTypeValue, index: &str) -> Table {
    Table::create(dir.to_str().unwrap())
        .with_table_name("t")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_record_index_enabled(index == "record_index")
        .with_column_stats_enabled(index == "column_stats")
        .with_partition_stats_enabled(false)
        .create()
        .await
        .unwrap()
}

/// The index updates read only the base files a commit writes, so a
/// merge-on-read table whose metadata table holds an index is refused
/// before an instant is created, and its commit before the instant's state
/// is read.
#[tokio::test]
async fn test_merge_on_read_table_with_indexes_refused() {
    for index in ["record_index", "column_stats"] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = indexed_table(dir.path(), TableTypeValue::MergeOnRead, index).await;
        let error = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("MERGE_ON_READ"), "{error}");
        assert!(error.contains(&format!("'{index}'")), "{error}");
        assert!(table.pending_commits().await.unwrap().is_empty());
        for recommit in [false, true] {
            let options = CommitOptions::default();
            let commit = if recommit {
                table
                    .recommit("20260101000000000", Vec::new(), &schema(), &options)
                    .await
            } else {
                table
                    .commit("20260101000000000", Vec::new(), &schema(), &options)
                    .await
            };
            let error = commit.unwrap_err().to_string();
            assert!(error.contains(&format!("'{index}'")), "{error}");
        }
    }
}

/// The index updates do not drop the record keys of the file groups a
/// replacecommit replaces, so a replace operation on a table whose metadata
/// table holds an index is refused before an instant is created, and the
/// commit of a replacecommit another writer started is refused before any
/// side effect, leaving the instant to roll back.
#[tokio::test]
async fn test_replace_operations_with_indexes_refused() {
    use WriteOperationType::*;
    for index in ["record_index", "column_stats"] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = indexed_table(dir.path(), TableTypeValue::CopyOnWrite, index).await;
        for operation in [InsertOverwrite, InsertOverwriteTable, DeletePartition] {
            // A partition delete names its partitions, or it is refused first.
            let options = match operation {
                DeletePartition => StartCommitOptions::new().with_partition_paths(["city=sf"]),
                _ => StartCommitOptions::new(),
            };
            let error = table
                .start_commit_with_options(operation, &options)
                .await
                .unwrap_err()
                .to_string();
            assert!(error.contains("replacecommits"), "{operation:?}: {error}");
            assert!(error.contains(&format!("'{index}'")), "{error}");
        }
        assert!(table.pending_commits().await.unwrap().is_empty());

        let other = tempfile::tempdir().unwrap();
        let mut unindexed = create_table(other.path(), true).await;
        let instant = unindexed.start_commit(InsertOverwrite).await.unwrap();
        for name in instant_files(&other.path().join(".hoodie/timeline"), &instant) {
            std::fs::copy(
                other.path().join(".hoodie/timeline").join(&name),
                dir.path().join(".hoodie/timeline").join(&name),
            )
            .unwrap();
        }
        let staged = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
        let error = table
            .commit(
                &instant,
                vec![staged.clone()],
                &schema(),
                &CommitOptions::new(),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("replacecommits"), "{error}");
        assert!(error.contains(&format!("'{index}'")), "{error}");
        assert!(dir.path().join(path(&staged)).exists());
        assert!(metadata_writes(dir.path(), &instant).is_empty());
        assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
        assert!(table.rollback(&instant).await.unwrap());
        assert!(!dir.path().join(path(&staged)).exists());
    }
}

/// A heartbeat interval no test outlasts, so a heartbeat a test backdates
/// is not stored again by its refresher.
const SLOW_HEARTBEAT: (&str, &str) = ("hoodie.client.heartbeat.interval_in_ms", "3600000");

/// File names under `.hoodie/.heartbeat`.
fn heartbeat_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join(".hoodie/.heartbeat"))
        .into_iter()
        .flatten()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// Sets the heartbeat of `instant` an hour old, past any expiry the tests
/// use, and returns the time it was set to.
fn age_heartbeat(dir: &Path, instant: &str) -> std::time::SystemTime {
    let aged = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    std::fs::File::options()
        .write(true)
        .open(dir.join(".hoodie/.heartbeat").join(instant))
        .unwrap()
        .set_modified(aged)
        .unwrap();
    aged
}

/// A handle on `dir` as another process opens it: through a symlink, which this
/// process takes for another table, so the handle shares neither the in-process
/// lock nor the completed write count with handles opened on `dir`.
async fn other_process(dir: &Path) -> Table {
    Table::new(&other_process_uri(dir)).await.unwrap()
}

/// The symlink is under `.hoodie`, where it is no partition of the table.
fn other_process_uri(dir: &Path) -> String {
    let link = dir.join(".hoodie/other-process");
    if !link.exists() {
        #[cfg(unix)]
        std::os::unix::fs::symlink(dir, &link).unwrap();
        #[cfg(windows)]
        std::os::windows::fs::symlink_dir(dir, &link).unwrap();
    }
    link.to_str().unwrap().to_string()
}

/// An instant keeps its heartbeat from before its requested file is stored
/// until it is committed or rolled back.
#[tokio::test]
async fn test_staged_heartbeat_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = detecting_table(dir.path(), false).await;
    let seen = Arc::new(std::sync::Mutex::new(None));
    let (slot, observed) = (seen.clone(), dir.path().to_path_buf());
    let store = BeforeRequestStore::before_put(
        table.file_system_view.storage.object_store.clone(),
        |path| path.as_ref().ends_with(".commit.requested"),
        Box::pin(async move {
            *slot.lock().unwrap() = Some(heartbeat_files(&observed));
        }),
    );
    set_store(&mut table, store.clone());
    let committed = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    assert!(!store.is_armed());
    assert_eq!(seen.lock().unwrap().take().unwrap(), [committed.as_str()]);
    let rolled_back = table
        .start_commit(WriteOperationType::Insert)
        .await
        .unwrap();
    assert_eq!(
        heartbeat_files(dir.path()),
        [committed.as_str(), rolled_back.as_str()]
    );

    let status = stage(&table, &committed, "sf", "group-0", &[("a", 1)]).await;
    table
        .commit(
            &committed,
            vec![status],
            &schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(heartbeat_files(dir.path()), [rolled_back.as_str()]);

    stage(&table, &rolled_back, "sf", "group-1", &[("b", 2)]).await;
    assert!(table.rollback(&rolled_back).await.unwrap());
    assert!(!table.heartbeats.runs_unscoped(&rolled_back));
    assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
}

/// `has_live_heartbeat` reads another process's heartbeat by its age, a missing
/// one as not live, and a heartbeat the handle keeps by its own record.
#[tokio::test]
async fn test_has_live_heartbeat() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    detecting_table(dir.path(), false).await;
    let mut writer = Table::new_with_options(&uri, [SLOW_HEARTBEAT])
        .await
        .unwrap();
    let instant = writer
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let other = other_process(dir.path()).await;
    assert!(writer.has_live_heartbeat(&instant).await.unwrap());
    assert!(other.has_live_heartbeat(&instant).await.unwrap());
    assert!(
        !other.has_live_heartbeat("20000101000000000").await.unwrap(),
        "an instant with no heartbeat"
    );

    // Stored late, as by a stalled refresher: older than either handle's
    // expiry, so expired for the other process and live for the writer only
    // by its own record.
    let heartbeat = dir.path().join(".hoodie/.heartbeat").join(&instant);
    let set_stored = |at: std::time::SystemTime| {
        std::fs::File::options()
            .write(true)
            .open(&heartbeat)
            .unwrap()
            .set_modified(at)
            .unwrap();
    };
    let hours_ago =
        |hours: u64| std::time::SystemTime::now() - std::time::Duration::from_secs(hours * 3600);
    // Each handle judges the age by its own settings: ten minutes by default,
    // ten hours with the slow interval.
    let slow_other = Table::new_with_options(&other_process_uri(dir.path()), [SLOW_HEARTBEAT])
        .await
        .unwrap();
    set_stored(hours_ago(1));
    assert!(!other.has_live_heartbeat(&instant).await.unwrap());
    assert!(slow_other.has_live_heartbeat(&instant).await.unwrap());
    set_stored(hours_ago(48));
    assert!(!slow_other.has_live_heartbeat(&instant).await.unwrap());
    assert!(writer.has_live_heartbeat(&instant).await.unwrap());

    // Stored again, then gone, as after its writer's rollback elsewhere.
    set_stored(std::time::SystemTime::now());
    assert!(other.has_live_heartbeat(&instant).await.unwrap());
    std::fs::remove_file(&heartbeat).unwrap();
    assert!(!other.has_live_heartbeat(&instant).await.unwrap());

    // Abandoned, as by a dropped write: not live for the writer while a fresh
    // file is still stored, as its next write reads it.
    std::fs::write(&heartbeat, b"").unwrap();
    writer.heartbeats.abandon(&instant);
    for _ in 0..100_000 {
        if !heartbeat.exists() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(!heartbeat.exists(), "the abandoned heartbeat is deleted");
    std::fs::write(&heartbeat, b"").unwrap();
    assert!(other.has_live_heartbeat(&instant).await.unwrap());
    assert!(!writer.has_live_heartbeat(&instant).await.unwrap());
    std::fs::remove_file(&heartbeat).unwrap();

    // Only reads: the writer's instant is still pending.
    assert_eq!(other.pending_commits().await.unwrap(), [instant.as_str()]);
    for malformed in ["", "../hoodie.properties", "2026-01-01"] {
        assert!(
            matches!(
                other.has_live_heartbeat(malformed).await,
                Err(CoreError::InvalidValue(_))
            ),
            "{malformed:?}"
        );
    }
}

/// `last_heartbeat_time` reports the stored heartbeat's last-modified time,
/// read from the store by every handle, the writer's included, and `None`
/// once the heartbeat is gone.
#[tokio::test]
async fn test_last_heartbeat_time() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    detecting_table(dir.path(), false).await;
    let mut writer = Table::new_with_options(&uri, [SLOW_HEARTBEAT])
        .await
        .unwrap();
    let instant = writer
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let other = other_process(dir.path()).await;
    let heartbeat = dir.path().join(".hoodie/.heartbeat").join(&instant);
    let stored = |path: &Path| {
        chrono::DateTime::<chrono::Utc>::from(std::fs::metadata(path).unwrap().modified().unwrap())
    };
    let first = other.last_heartbeat_time(&instant).await.unwrap().unwrap();
    assert_eq!(first, stored(&heartbeat));

    // Stored again later, as a refresh does: the time moves forward for every
    // handle, though the writer's own record of its last refresh does not.
    std::fs::File::options()
        .write(true)
        .open(&heartbeat)
        .unwrap()
        .set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(60))
        .unwrap();
    let refreshed = other.last_heartbeat_time(&instant).await.unwrap().unwrap();
    assert!(refreshed > first);
    assert_eq!(refreshed, stored(&heartbeat));
    assert_eq!(
        writer.last_heartbeat_time(&instant).await.unwrap(),
        Some(refreshed)
    );

    std::fs::remove_file(&heartbeat).unwrap();
    assert_eq!(other.last_heartbeat_time(&instant).await.unwrap(), None);
    assert!(matches!(
        other.last_heartbeat_time("../hoodie.properties").await,
        Err(CoreError::InvalidValue(_))
    ));
}

/// One heartbeat refresh that hangs longer than the expiry is one missed
/// beat: the next tick stores the heartbeat again, and the instant commits.
/// Tokio's clock is paused.
#[tokio::test(start_paused = true)]
async fn test_heartbeat_outlives_one_hung_refresh() {
    let settings = [
        ("hoodie.client.heartbeat.interval_in_ms", "1000"),
        ("hoodie.client.heartbeat.tolerable.misses", "6"),
    ];
    let dir = tempfile::tempdir().unwrap();
    detecting_table(dir.path(), false).await;
    let mut table = Table::new_with_options(dir.path().to_str().unwrap(), settings)
        .await
        .unwrap();
    // The heartbeat's first refresh, after the put that starts it, hangs.
    let heartbeat_puts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = heartbeat_puts.clone();
    let store = BeforeRequestStore::before_put(
        table.file_system_view.storage.object_store.clone(),
        move |path: &object_store::path::Path| {
            path.as_ref().contains(".hoodie/.heartbeat/")
                && counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1
        },
        Box::pin(tokio::time::sleep(std::time::Duration::from_secs(8))),
    );
    set_store(&mut table, store.clone());
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
    tokio::time::sleep(std::time::Duration::from_secs(12)).await;
    assert!(!store.is_armed());
    table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap();
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
}

/// While an instant is open, a write verb on another handle, or on the one
/// that started it, fails with `WriteConflict` and leaves the staged files;
/// the instant then commits.
#[tokio::test]
async fn test_staged_instant_survives_another_writer() {
    for metadata in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = detecting_table(dir.path(), metadata).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
        let staged = path(&status);

        let mut other = other_process(dir.path()).await;
        let refusals = [
            (
                "other append",
                other.append([batch("nyc", &[("b", 2)])]).await,
            ),
            (
                "other upsert",
                other.upsert([batch("nyc", &[("b", 2)])]).await,
            ),
            (
                "own append",
                table.append([batch("nyc", &[("b", 2)])]).await,
            ),
        ];
        for (writer, result) in refusals {
            let error = result.unwrap_err();
            assert!(
                matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains(&instant)),
                "metadata {metadata}, {writer}: {error}"
            );
            assert_eq!(
                error.to_string().contains("open on this table handle"),
                writer.starts_with("own"),
                "metadata {metadata}, {writer}: {error}"
            );
        }
        assert!(dir.path().join(&staged).exists(), "metadata {metadata}");
        assert_eq!(markers(&table, &instant).await.len(), 1);

        table
            .commit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
        assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
    }
}

/// A commit whose heartbeat expires while it holds the table lock, here while
/// it stores its metadata table deltacommit, is refused before its completed
/// instant: what it wrote to the metadata table is rolled back, the heartbeat
/// stops, and the instant stays inflight for its caller's rollback.
#[tokio::test(start_paused = true)]
async fn test_commit_heartbeat_expired_under_lock_refused() {
    let short = [
        ("hoodie.client.heartbeat.interval_in_ms", "60000"),
        ("hoodie.client.heartbeat.tolerable.misses", "2"),
    ];
    let dir = tempfile::tempdir().unwrap();
    detecting_table(dir.path(), true).await;
    let mut table = Table::new_with_options(dir.path().to_str().unwrap(), short)
        .await
        .unwrap();
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
    let completed_metadata = {
        let instant = instant.clone();
        move |path: &object_store::path::Path| {
            let path = path.as_ref();
            path.contains(".hoodie/metadata/.hoodie/timeline/")
                && path.ends_with(".deltacommit")
                && path.contains(&format!("/{instant}_"))
        }
    };
    let store = BeforeRequestStore::before_put(
        table.file_system_view.storage.object_store.clone(),
        completed_metadata,
        Box::pin(async {
            tokio::time::advance(std::time::Duration::from_secs(180)).await;
        }),
    );
    set_store(&mut table, store.clone());

    let error = table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap_err();
    assert!(!store.is_armed());
    assert!(
        matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains("heartbeat expired, so another writer")),
        "{error}"
    );
    assert!(completed_files(dir.path(), &instant).is_empty());
    assert_eq!(completed_metadata_commits(dir.path(), &instant), 0);
    assert!(!table.heartbeats.runs_unscoped(&instant));
    assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
}

/// An instant whose own heartbeat expired fails to commit before any side
/// effect; once another writer, which sees the heartbeat expired too, rolls
/// it back, its commit still fails. Tokio's clock is paused, so time moves
/// only when the test moves it.
#[tokio::test(start_paused = true)]
async fn test_staged_expired_heartbeat_is_rolled_back_by_another_writer() {
    let short = [
        ("hoodie.client.heartbeat.interval_in_ms", "1000"),
        ("hoodie.client.heartbeat.tolerable.misses", "2"),
    ];
    let dir = tempfile::tempdir().unwrap();
    detecting_table(dir.path(), false).await;
    let mut table = Table::new_with_options(dir.path().to_str().unwrap(), short)
        .await
        .unwrap();
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
    let staged = path(&status);
    assert_eq!(heartbeat_files(dir.path()), [instant.as_str()]);
    // The stored heartbeat stops being refreshed, as when the runtime stalls.
    let aged = age_heartbeat(dir.path(), &instant);
    tokio::time::advance(std::time::Duration::from_secs(3)).await;
    for _ in 0..10 {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    let heartbeat = dir.path().join(".hoodie/.heartbeat").join(&instant);
    assert_eq!(
        std::fs::metadata(&heartbeat).unwrap().modified().unwrap(),
        aged
    );
    // Expired by this handle's own record, which a fresh file does not
    // override; aged again for the other writer.
    std::fs::File::options()
        .write(true)
        .open(&heartbeat)
        .unwrap()
        .set_modified(std::time::SystemTime::now())
        .unwrap();
    assert!(!table.has_live_heartbeat(&instant).await.unwrap());
    age_heartbeat(dir.path(), &instant);

    let error = table
        .commit(
            &instant,
            vec![status.clone()],
            &schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains("expired")),
        "{error}"
    );
    assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
    assert!(dir.path().join(&staged).exists());

    other_process(dir.path())
        .await
        .append([batch("nyc", &[("b", 2)])])
        .await
        .unwrap();
    assert!(table.pending_commits().await.unwrap().is_empty());
    assert!(!dir.path().join(&staged).exists());
    let error = table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains("expired")),
        "{error}"
    );
    assert_eq!(completed_files(dir.path(), &instant), Vec::<String>::new());
    assert_eq!(rows(dir.path()).await, expected(&[("b", 2)]));
}

/// A process that stopped with an instant open leaves its heartbeat, no
/// longer refreshed, and its files. Once the heartbeat has expired, a
/// recommit from a restarted process restarts it before reading the
/// timeline, so a writer that comes along meanwhile fails rather than roll
/// the instant back, and the recommit completes and deletes the heartbeat.
#[tokio::test(start_paused = true)]
async fn test_recommit_after_restart_restarts_heartbeat() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut stopped = detecting_table(dir.path(), metadata).await;
        let instant = stopped
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&stopped, &instant, "sf", "group-0", &[("a", 1)]).await;
        drop(stopped);
        assert_eq!(heartbeat_files(dir.path()), [instant.as_str()], "{ctx}");
        let aged = age_heartbeat(dir.path(), &instant);
        tokio::time::advance(std::time::Duration::from_secs(120)).await;
        for _ in 0..10 {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let heartbeat = dir.path().join(".hoodie/.heartbeat").join(&instant);
        assert_eq!(
            std::fs::metadata(&heartbeat).unwrap().modified().unwrap(),
            aged,
            "{ctx}: a dropped handle refreshed its heartbeat"
        );

        let mut restarted = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let other_result = Arc::new(std::sync::Mutex::new(None));
        let (slot, other_dir) = (other_result.clone(), dir.path().to_path_buf());
        let store = BeforeRequestStore::before_list(
            restarted.file_system_view.storage.object_store.clone(),
            |prefix| prefix.as_ref().ends_with(".hoodie/timeline"),
            Box::pin(async move {
                let mut other = other_process(&other_dir).await;
                *slot.lock().unwrap() = Some(other.append([batch("nyc", &[("b", 2)])]).await);
            }),
        );
        set_store(&mut restarted, store.clone());
        restarted
            .recommit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert!(!store.is_armed(), "{ctx}");
        let error = other_result.lock().unwrap().take().unwrap().unwrap_err();
        assert!(
            matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains(&instant)),
            "{ctx}: {error}"
        );
        assert_eq!(completed_files(dir.path(), &instant).len(), 1, "{ctx}");
        assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new(), "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]), "{ctx}");
    }
}

/// A rollback or a commit of an instant that a write verb on a clone of the
/// handle is still writing is refused, and the write completes with its rows.
#[tokio::test]
async fn test_rollback_and_commit_refuse_an_instant_a_clone_is_writing() {
    let dir = tempfile::tempdir().unwrap();
    let mut rolling_back = create_table(dir.path(), false).await;
    let mut writer = rolling_back.clone();
    let outcome = Arc::new(std::sync::Mutex::new(None));
    let slot = outcome.clone();
    let store = BeforeRequestStore::before_put(
        writer.file_system_view.storage.object_store.clone(),
        |path| path.as_ref().contains("/.hoodie/.temp/") && !path.as_ref().contains("metadata"),
        Box::pin(async move {
            let pending = rolling_back.pending_commits().await.unwrap();
            let committed = rolling_back
                .commit(
                    &pending[0],
                    Vec::new(),
                    &schema(),
                    &CommitOptions::default(),
                )
                .await
                .map(|_| ());
            let rolled_back = rolling_back.rollback(&pending[0]).await.map(|_| ());
            *slot.lock().unwrap() = Some((pending[0].clone(), [committed, rolled_back]));
        }),
    );
    set_store(&mut writer, store.clone());
    let written = writer.upsert([batch("nyc", &[("b", 2)])]).await.unwrap();
    assert!(!store.is_armed());
    let (instant, results) = outcome.lock().unwrap().take().unwrap();
    assert_eq!(written.requested_time, Some(instant));
    for result in results {
        let error = result.unwrap_err();
        assert!(
            matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains("still writing")),
            "{error}"
        );
    }
    assert_eq!(rows(dir.path()).await, expected(&[("b", 2)]));
}

/// A `start_commit` dropped after its heartbeat started and before its
/// inflight file is stored abandons the heartbeat, so the requested-only
/// instant it leaves refuses no writer: the next start on the handle passes
/// over it, and a write verb rolls it back.
#[tokio::test]
async fn test_start_commit_dropped_mid_fence_abandons_heartbeat() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = detecting_table(dir.path(), false).await;
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let store = BeforeRequestStore::before_put(
        table.file_system_view.storage.object_store.clone(),
        |path| path.as_ref().ends_with(".inflight"),
        Box::pin(async move {
            reached_tx.send(()).unwrap();
            futures::future::pending::<()>().await;
        }),
    );
    set_store(&mut table, store);
    {
        let start = std::pin::pin!(table.start_commit(WriteOperationType::Upsert));
        match futures::future::select(start, reached_rx).await {
            futures::future::Either::Right((reached, _)) => reached.unwrap(),
            futures::future::Either::Left((result, _)) => panic!("not dropped: {result:?}"),
        }
    }
    let requested: Vec<String> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            name.strip_suffix(".commit.requested").map(str::to_string)
        })
        .collect();
    assert_eq!(requested.len(), 1);
    assert!(!table.heartbeats.runs_unscoped(&requested[0]));
    // The abandoned heartbeat is deleted in the background.
    for _ in 0..1000 {
        if heartbeat_files(dir.path()).is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
    let next = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let left = dir
        .path()
        .join(".hoodie/timeline")
        .join(format!("{}.commit.requested", requested[0]));
    assert!(left.exists());
    assert!(table.rollback(&next).await.unwrap());
    other_process(dir.path())
        .await
        .append([batch("nyc", &[("b", 2)])])
        .await
        .unwrap();
    assert!(!left.exists());
    assert_eq!(rows(dir.path()).await, expected(&[("b", 2)]));
}

/// `start_commit` refuses while another handle keeps an instant with a live
/// heartbeat, before it stores anything, while one handle may keep several
/// instants open.
#[tokio::test]
async fn test_start_commit_refuses_another_live_writer() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = detecting_table(dir.path(), false).await;
    let first = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let mut other = other_process(dir.path()).await;
    let error = other
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains(&first)),
        "{error}"
    );
    assert_eq!(table.pending_commits().await.unwrap(), [first.as_str()]);
    assert_eq!(heartbeat_files(dir.path()), [first.as_str()]);

    let second = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    assert_eq!(
        table.pending_commits().await.unwrap(),
        [first.as_str(), second.as_str()]
    );
    assert!(table.rollback(&first).await.unwrap());
    assert!(table.rollback(&second).await.unwrap());
    other
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
}

/// A writer that fences an instant between `start_commit`'s timeline listing
/// and its requested file is found once `start_commit`'s fencing files are
/// stored: the start fails and removes its fencing files and heartbeat.
#[tokio::test]
async fn test_start_commit_refuses_a_writer_found_after_fencing() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = detecting_table(dir.path(), false).await;
    let other = Arc::new(std::sync::Mutex::new(None));
    let (slot, other_dir) = (other.clone(), dir.path().to_path_buf());
    let store = BeforeRequestStore::before_put(
        table.file_system_view.storage.object_store.clone(),
        |path| path.as_ref().ends_with(".commit.requested"),
        Box::pin(async move {
            let mut other = other_process(&other_dir).await;
            let instant = other
                .start_commit(WriteOperationType::Upsert)
                .await
                .unwrap();
            // Kept, so the other instant's heartbeat keeps refreshing.
            *slot.lock().unwrap() = Some((instant, other));
        }),
    );
    set_store(&mut table, store.clone());
    let error = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap_err();
    assert!(!store.is_armed());
    let (other_instant, _other) = other.lock().unwrap().take().unwrap();
    assert!(
        matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains(&other_instant)),
        "{error}"
    );
    let requested: Vec<String> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".commit.requested"))
        .collect();
    assert_eq!(requested, [format!("{other_instant}.commit.requested")]);
    assert_eq!(
        table.pending_commits().await.unwrap(),
        [other_instant.as_str()]
    );
    assert_eq!(heartbeat_files(dir.path()), [other_instant.as_str()]);
}

/// Starts an instant on a new table in `dir`, and a start of `operation` in
/// another process that mints the same instant time, as two processes can
/// within one millisecond: both list the timeline before either fences, and
/// the other start waits before its requested file until `go` is sent.
async fn same_instant_time_starts(
    dir: &Path,
    operation: WriteOperationType,
) -> (
    Table,
    String,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<crate::Result<String>>,
) {
    use crate::storage::fault::SameInstantTimeStore;
    let is_requested = |path: &object_store::path::Path| {
        path.as_ref().contains("/.hoodie/timeline/") && path.as_ref().ends_with(".requested")
    };
    let mut table = detecting_table(dir, false).await;
    let instant_time = Arc::new(std::sync::Mutex::new(None::<String>));
    let mut other = other_process(dir).await;
    let store = SameInstantTimeStore::new(
        other.file_system_view.storage.object_store.clone(),
        instant_time.clone(),
    );
    set_store(&mut other, store);
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
    let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
    let store = BeforeRequestStore::before_put(
        other.file_system_view.storage.object_store.clone(),
        is_requested,
        Box::pin(async move {
            ready_tx.send(()).unwrap();
            go_rx.await.unwrap();
        }),
    );
    set_store(&mut other, store);
    let other_task = Arc::new(std::sync::Mutex::new(None));
    let task_slot = other_task.clone();
    let recorded = instant_time.clone();
    let store = BeforeRequestStore::before_put(
        table.file_system_view.storage.object_store.clone(),
        move |path| {
            let matched = is_requested(path);
            if matched {
                let name = path.as_ref().rsplit('/').next().unwrap();
                *recorded.lock().unwrap() =
                    Some(name.chars().take_while(char::is_ascii_digit).collect());
            }
            matched
        },
        Box::pin(async move {
            *task_slot.lock().unwrap() = Some(tokio::spawn(async move {
                let mut other = other;
                other.start_commit(operation).await
            }));
            ready_rx.await.unwrap();
        }),
    );
    set_store(&mut table, store);
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    assert_eq!(
        instant_time.lock().unwrap().as_deref(),
        Some(instant.as_str())
    );
    let other_task = other_task.lock().unwrap().take().unwrap();
    (table, instant, go_tx, other_task)
}

/// A start that mints the instant time of an instant another start keeps
/// open is refused and leaves the heartbeat, which is the open instant's too:
/// it loses the requested file to a start of the same action, and finds a
/// start of another action when it lists the timeline. A start that comes
/// next is refused while the instant is open, and succeeds once it is rolled
/// back.
#[tokio::test]
async fn test_start_commit_same_instant_time_keeps_the_open_instants_heartbeat() {
    for operation in [
        WriteOperationType::Upsert,
        WriteOperationType::InsertOverwrite,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (mut table, instant, go, lost) = same_instant_time_starts(dir.path(), operation).await;
        go.send(()).unwrap();
        let error = lost.await.unwrap().unwrap_err();

        let next = other_process(dir.path())
            .await
            .start_commit(WriteOperationType::Upsert)
            .await;
        let next_error = next.expect_err(&format!(
            "{operation:?}: the next start took the open instant for a failed write"
        ));
        assert!(
            matches!(&next_error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains(&instant)),
            "{operation:?}: {next_error}"
        );
        assert!(
            matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains("same")),
            "{operation:?}: {error}"
        );
        assert_eq!(
            heartbeat_files(dir.path()),
            [instant.as_str()],
            "{operation:?}"
        );
        assert_eq!(
            table.pending_commits().await.unwrap(),
            [instant.as_str()],
            "{operation:?}"
        );

        assert!(table.rollback(&instant).await.unwrap());
        other_process(dir.path())
            .await
            .start_commit(operation)
            .await
            .unwrap();
    }
}

/// A start whose instant time another write completed under before the start
/// fenced it is refused: the timeline lists no pending instant at a completed
/// instant's time, so the start's own instant would never be seen.
#[tokio::test]
async fn test_start_commit_refuses_the_instant_time_of_a_completed_write() {
    let dir = tempfile::tempdir().unwrap();
    let (mut table, instant, go, lost) =
        same_instant_time_starts(dir.path(), WriteOperationType::InsertOverwrite).await;
    let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
    table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap();
    go.send(()).unwrap();
    let error = lost
        .await
        .unwrap()
        .expect_err("a start at a completed write's instant time");
    assert!(
        matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains("completed")),
        "{error}"
    );
    let replace_files: Vec<String> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains("replacecommit"))
        .collect();
    assert_eq!(replace_files, Vec::<String>::new());
    assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
}

/// By default too, a start is refused when another process fenced or completed
/// an instant of another action at its instant time after the handle listed the
/// timeline. On a table without a metadata table, readers would take files
/// staged at that time for the completed instant's, and neither a commit nor a
/// rollback of the start's instant could follow.
#[tokio::test]
async fn test_start_commit_refuses_the_instant_time_of_an_unlisted_instant_by_default() {
    for completed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut other = create_table(dir.path(), false).await;
        let mut table = other_process(dir.path()).await;
        let written = other
            .overwrite([batch("nyc", &[("x", 1)])])
            .await
            .unwrap()
            .requested_time
            .unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        let files = {
            let timeline = timeline.clone();
            move || {
                let mut names: Vec<String> = std::fs::read_dir(&timeline)
                    .unwrap()
                    .map(|entry| entry.unwrap().file_name().into_string().unwrap())
                    .filter(|name| name.starts_with(char::is_numeric))
                    .collect();
                names.sort();
                names
            }
        };
        if !completed {
            for name in files().iter().filter(|name| !name.ends_with(".requested")) {
                std::fs::remove_file(timeline.join(name)).unwrap();
            }
        }
        let minted = Arc::new(std::sync::Mutex::new(String::new()));
        let store = BeforeRequestStore::before_put(
            table.file_system_view.storage.object_store.clone(),
            {
                let minted = minted.clone();
                move |path| {
                    let name = path.as_ref().rsplit('/').next().unwrap();
                    let matched = name.ends_with(".commit.requested");
                    if matched {
                        *minted.lock().unwrap() =
                            name.chars().take_while(char::is_ascii_digit).collect();
                    }
                    matched
                }
            },
            {
                let (minted, files) = (minted.clone(), files.clone());
                Box::pin(async move {
                    let minted = minted.lock().unwrap().clone();
                    for name in files() {
                        let renamed = name.replacen(&written, &minted, 1);
                        std::fs::rename(timeline.join(name), timeline.join(renamed)).unwrap();
                    }
                })
            },
        );
        set_store(&mut table, store.clone());
        let error = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap_err();
        assert!(!store.is_armed());
        assert!(
            is_conflict(
                &error,
                WriteConflictReason::InstantLost,
                &[&minted.lock().unwrap(), "at the same time"]
            ),
            "completed: {completed}: {error}"
        );
        let left = files();
        assert_eq!(left.len(), if completed { 3 } else { 1 }, "{left:?}");
        assert!(
            left.iter().all(|name| name.contains("replacecommit")),
            "{left:?}"
        );
    }
}

/// A failed write found pending at the start, here another process's instant
/// whose heartbeat expired, is neither rolled back nor taken for another
/// writer: the start succeeds and leaves it for a write verb or a rollback.
#[tokio::test]
async fn test_start_commit_passes_over_a_failed_instant() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = detecting_table(dir.path(), false).await;
    let crashed = other_process(dir.path())
        .await
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    age_heartbeat(dir.path(), &crashed);
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    assert_eq!(
        table.pending_commits().await.unwrap(),
        [crashed.as_str(), instant.as_str()]
    );
    assert!(table.rollback(&crashed).await.unwrap());
    let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
    table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap();
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
}

/// A clone that completes an open instant of the handle while `start_commit`
/// is between its fencing files and its second timeline listing does not
/// refuse the start: nothing is planned yet, so a completed write is not
/// another writer to it.
#[tokio::test]
async fn test_start_commit_beside_a_clone_completing_an_instant() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = detecting_table(dir.path(), false).await;
    let first = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(&table, &first, "sf", "group-0", &[("a", 1)]).await;
    let mut clone = table.clone();
    let (committed, timeline) = (first.clone(), dir.path().join(".hoodie/timeline"));
    // The listing after the new instant's requested file is stored.
    let fenced = move |prefix: &object_store::path::Path| {
        prefix.as_ref().ends_with(".hoodie/timeline")
            && std::fs::read_dir(&timeline)
                .unwrap()
                .filter(|entry| {
                    let name = entry.as_ref().unwrap().file_name();
                    name.to_string_lossy().ends_with(".commit.requested")
                })
                .count()
                == 2
    };
    let store = BeforeRequestStore::before_list(
        table.file_system_view.storage.object_store.clone(),
        fenced,
        Box::pin(async move {
            clone
                .commit(
                    &committed,
                    vec![status],
                    &schema(),
                    &CommitOptions::default(),
                )
                .await
                .unwrap();
        }),
    );
    set_store(&mut table, store.clone());
    let second = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    assert!(!store.is_armed());
    assert_eq!(completed_files(dir.path(), &first).len(), 1);
    assert_eq!(table.pending_commits().await.unwrap(), [second.as_str()]);
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
}

/// A rollback plan that cannot be read fails the commit, rather than letting
/// it complete under a rollback it could not see.
#[tokio::test]
async fn test_commit_refused_when_a_rollback_plan_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let inner = table.file_system_view.storage.object_store.clone();
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
    let faulty = FaultyPutStore::new(inner.clone(), PutFault::NotLanded, |path| {
        path.as_ref().ends_with(".rollback.inflight")
    });
    set_store(&mut table, faulty);
    table.rollback(&instant).await.unwrap_err();
    set_store(
        &mut table,
        Arc::new(crate::storage::fault::GetFails(inner, |path| {
            path.ends_with(".rollback.requested")
        })),
    );
    let error = table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("get failed"), "{error}");
    assert_eq!(completed_files(dir.path(), &instant), Vec::<String>::new());
}

/// A rollback plan stored while a recommit does its marker and metadata table
/// work refuses the completion, and the instant's heartbeat stops, since the
/// instant can no longer commit.
#[tokio::test]
async fn test_recommit_refused_by_a_rollback_planned_meanwhile() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
        let (other_dir, target) = (dir.path().to_path_buf(), instant.clone());
        let marker_dir = format!(".hoodie/.temp/{instant}");
        let store = BeforeRequestStore::before_list(
            table.file_system_view.storage.object_store.clone(),
            move |prefix| prefix.as_ref().ends_with(&marker_dir),
            Box::pin(async move {
                let mut other = other_process(&other_dir).await;
                let faulty = FaultyPutStore::new(
                    other.file_system_view.storage.object_store.clone(),
                    PutFault::NotLanded,
                    |path| path.as_ref().ends_with(".rollback.inflight"),
                );
                set_store(&mut other, faulty);
                other.rollback(&target).await.unwrap_err();
            }),
        );
        set_store(&mut table, store.clone());
        let error = table
            .recommit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        assert!(!store.is_armed(), "{ctx}");
        assert!(
            matches!(&error, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message } if message.contains("pending rollback")),
            "{ctx}: {error}"
        );
        assert!(!table.heartbeats.runs_unscoped(&instant), "{ctx}");
        assert_eq!(
            completed_files(dir.path(), &instant),
            Vec::<String>::new(),
            "{ctx}"
        );
    }
}

/// A deltacommit on a merge-on-read table and a replacecommit keep a
/// heartbeat as a staged commit does: while they are open, a write verb on
/// another handle fails with `WriteConflict` and leaves their staged files,
/// and each heartbeat is deleted once its instant commits or is rolled back.
#[tokio::test]
async fn test_staged_deltacommit_and_replacecommit_keep_heartbeats() {
    use WriteOperationType::*;
    for (mor, metadata) in [(true, false), (true, true), (false, false), (false, true)] {
        let ctx = format!("merge-on-read: {mor}, metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let (mut table, operations, action) = if mor {
            create_mor_table(dir.path(), metadata, true).await;
            let uri = dir.path().to_str().unwrap();
            let table = Table::new_with_options(uri, [DETECT_WRITERS])
                .await
                .unwrap();
            (table, [Upsert, Insert], "deltacommit")
        } else {
            let table = detecting_table(dir.path(), metadata).await;
            (
                table,
                [InsertOverwrite, InsertOverwriteTable],
                "replacecommit",
            )
        };
        let base = if mor {
            commit_mor_base_and_log(&mut table).await.0
        } else {
            commit_base(&mut table).await
        };
        let committed = table.start_commit(operations[0]).await.unwrap();
        let rolled_back = table.start_commit(operations[1]).await.unwrap();
        for instant in [&committed, &rolled_back] {
            let fencing = instant_files(&dir.path().join(".hoodie/timeline"), instant);
            assert_eq!(fencing.len(), 2, "{ctx}: {fencing:?}");
            assert!(
                fencing.iter().all(|name| name.contains(action)),
                "{ctx}: {fencing:?}"
            );
        }
        assert_eq!(
            heartbeat_files(dir.path()),
            [committed.as_str(), rolled_back.as_str()],
            "{ctx}"
        );
        let status = if mor {
            let slice = (Some(base.as_str()), &[][..]);
            append(
                &table,
                &committed,
                "sf",
                "group-0",
                slice,
                1,
                &[("a", 3)],
                &[],
            )
            .await
        } else {
            stage(&table, &committed, "nyc", "group-1", &[("c", 3)]).await
        };
        let staged = path(&stage(&table, &rolled_back, "nyc", "group-2", &[("d", 4)]).await);

        let mut other = other_process(dir.path()).await;
        let error = other.upsert([batch("nyc", &[("x", 9)])]).await.unwrap_err();
        assert!(
            matches!(&error, CoreError::WriteConflict { .. }),
            "{ctx}: {error}"
        );
        assert!(dir.path().join(path(&status)).exists(), "{ctx}");
        assert!(dir.path().join(&staged).exists(), "{ctx}");
        assert_eq!(
            table.pending_commits().await.unwrap(),
            [committed.as_str(), rolled_back.as_str()],
            "{ctx}"
        );

        commit_all(&mut table, &committed, vec![status]).await;
        assert_eq!(heartbeat_files(dir.path()), [rolled_back.as_str()], "{ctx}");
        assert!(table.rollback(&rolled_back).await.unwrap(), "{ctx}");
        assert!(!table.heartbeats.runs_unscoped(&rolled_back), "{ctx}");
        assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new(), "{ctx}");
        assert!(!dir.path().join(&staged).exists(), "{ctx}");
        let rows_after: &[(&str, i64)] = if mor {
            &[("a", 3)]
        } else {
            &[("a", 1), ("b", 2), ("c", 3)]
        };
        assert_eq!(rows(dir.path()).await, expected(rows_after), "{ctx}");
    }
}

/// The partition paths a static overwrite starts with are the ones a
/// recommit from a restarted handle replaces, with no options and statuses
/// in another partition: `city=sf` is emptied and `city=la` keeps its rows.
#[tokio::test]
async fn test_recommit_static_overwrite_replaces_started_partitions() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        commit_base(&mut table).await;
        commit_file(&mut table, "la", "group-1", &[("c", 3)]).await;
        let options = StartCommitOptions::new().with_partition_paths(["city=sf"]);
        let instant = table
            .start_commit_with_options(WriteOperationType::InsertOverwrite, &options)
            .await
            .unwrap();
        let status = stage(&table, &instant, "la", "group-2", &[("d", 4)]).await;

        let mut restarted = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        restarted
            .recommit(&instant, vec![status], &schema(), &CommitOptions::new())
            .await
            .unwrap();
        let replaced = replaced(&replace_commit_metadata(dir.path(), &instant));
        assert_eq!(replaced, replace_map(&[("city=sf", &["group-0"])]), "{ctx}");
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("c", 3), ("d", 4)]),
            "{ctx}"
        );
    }
}

/// A rollback whose staged-file delete fails stays pending with the instant
/// inflight: a read shows none of its rows and a commit of it is refused, and
/// rolling it back again resumes the same plan and deletes the file.
#[tokio::test]
async fn test_rollback_failed_data_file_delete_resumed() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        commit_base(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &instant, "nyc", "group-1", &[("c", 3)]).await;
        let staged = path(&status);
        let store = DeleteFails(
            table.file_system_view.storage.object_store.clone(),
            |path| path.contains("city=nyc/") && path.ends_with(".parquet"),
        );
        set_store(&mut table, Arc::new(store));

        table.rollback(&instant).await.unwrap_err();
        assert!(dir.path().join(&staged).exists(), "{ctx}");
        assert_eq!(
            table.pending_commits().await.unwrap(),
            [instant.as_str()],
            "{ctx}"
        );
        assert_eq!(rollback_plans(dir.path()), 1, "{ctx}");
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2)]),
            "{ctx}"
        );
        let error = table
            .commit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        assert!(
            is_conflict(
                &error,
                WriteConflictReason::InstantLost,
                &["pending rollback"]
            ),
            "{ctx}: {error}"
        );
        assert!(completed_files(dir.path(), &instant).is_empty(), "{ctx}");

        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert!(table.rollback(&instant).await.unwrap(), "{ctx}");
        assert!(!dir.path().join(&staged).exists(), "{ctx}");
        assert_eq!(rollback_plans(dir.path()), 1, "{ctx}");
        assert!(table.pending_commits().await.unwrap().is_empty(), "{ctx}");
        assert!(markers(&table, &instant).await.is_empty(), "{ctx}");
        if metadata {
            assert_eq!(
                metadata_writes(dir.path(), &instant),
                Vec::<String>::new(),
                "{ctx}"
            );
        }
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2)]),
            "{ctx}"
        );
    }
}

/// A handle closed without `create_marker` marks its file, so rolling its
/// instant back deletes the file, which then never reads as committed once
/// the next commit leaves no older active instant.
#[tokio::test]
async fn test_rollback_deletes_file_closed_without_create_marker() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let mut handle = create_handle(&table, &instant, "sf", "group-x");
        handle.write(&batch("sf", &[("x", 1)])).await.unwrap();
        let staged = path(&handle.close().await.unwrap());
        let mut handle = empty_group_handle(&table, &instant, "sf", "group-z");
        handle.write(&batch("sf", &[("z", 3)])).await.unwrap();
        let merged = path(&handle.close().await.unwrap().unwrap());

        assert!(table.rollback(&instant).await.unwrap(), "{ctx}");
        commit_file(&mut table, "sf", "group-y", &[("y", 2)]).await;
        assert_eq!(rows(dir.path()).await, expected(&[("y", 2)]), "{ctx}");
        assert!(!dir.path().join(&staged).exists(), "{ctx}");
        assert!(!dir.path().join(&merged).exists(), "{ctx}");
    }
}

/// A merge flush closed without `create_marker` and superseded by a later
/// flush is deleted by the commit, so a listing read sees one base file of
/// the instant in the group.
#[tokio::test]
async fn test_commit_deletes_superseded_flush_closed_without_create_marker() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let base = commit_base(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let mut handle = merge_handle(&table, &instant, "sf", &base, "0-1-0");
        handle.write(&batch("sf", &[("a", 10)])).await.unwrap();
        let first = handle.close().await.unwrap().unwrap();
        let superseded = path(&first);
        let second = merge(&table, &instant, "sf", &superseded, &[("b", 20)]).await;

        table
            .commit(
                &instant,
                vec![first, second],
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 10), ("b", 20)]),
            "{ctx}"
        );
        assert!(!dir.path().join(&superseded).exists(), "{ctx}");
    }
}

/// Each handle stores its marker with one PUT, before the PUT of its file,
/// whether or not `create_marker` was awaited first: CREATE for a create
/// handle and for a merge handle of an empty file group, MERGE for a merge
/// handle that rewrites a base file.
#[tokio::test]
async fn test_handle_marker_put_once_before_file() {
    use crate::storage::recording::{RequestKind, record_all_storage_requests};
    for marked_first in [false, true] {
        let ctx = format!("create_marker awaited first: {marked_first}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), false).await;
        let base = commit_base(&mut table).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();

        let recording = record_all_storage_requests(std::time::Duration::ZERO);
        let mut create = create_handle(&table, &instant, "nyc", "group-1");
        let mut merge = merge_handle(&table, &instant, "sf", &base, "0-1-0");
        let mut empty = empty_group_handle(&table, &instant, "sf", "group-2");
        if marked_first {
            create.create_marker().await.unwrap();
            merge.create_marker().await.unwrap();
            empty.create_marker().await.unwrap();
        }
        create.write(&batch("nyc", &[("c", 3)])).await.unwrap();
        let created = path(&create.close().await.unwrap());
        merge.write(&batch("sf", &[("a", 10)])).await.unwrap();
        let merged = path(&merge.close().await.unwrap().unwrap());
        empty.write(&batch("sf", &[("d", 4)])).await.unwrap();
        let first = path(&empty.close().await.unwrap().unwrap());

        let puts: Vec<String> = recording
            .log
            .all_requests()
            .into_iter()
            .filter(|request| request.kind == RequestKind::Put)
            .map(|request| request.path)
            .collect();
        let temp = format!(".hoodie/.temp/{instant}");
        let position = |suffix: &str| {
            let found: Vec<usize> = (0..puts.len())
                .filter(|i| puts[*i].ends_with(suffix))
                .collect();
            assert_eq!(found.len(), 1, "{ctx}: {suffix} in {puts:?}");
            found[0]
        };
        for (file, io_type) in [(&created, "CREATE"), (&merged, "MERGE"), (&first, "CREATE")] {
            let marker = position(&format!("{temp}/{file}.marker.{io_type}"));
            assert!(marker < position(file), "{ctx}: {puts:?}");
        }
        assert_eq!(puts.len(), 6, "{ctx}: {puts:?}");
    }
}

/// A commit whose metadata table fencing put lands and then reports the file
/// already exists, as a retried request can, fails without a write conflict:
/// the instant is still the caller's, and a recommit completes it.
#[tokio::test]
async fn test_commit_metadata_fence_landed_then_already_exists_recommits() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), true).await;
    commit_base(&mut table).await;
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let statuses = vec![stage(&table, &instant, "nyc", "group-1", &[("c", 3)]).await];
    let store = FaultyPutStore::new(
        table.file_system_view.storage.object_store.clone(),
        PutFault::LandedThenAlreadyExists,
        |path| {
            let path = path.as_ref();
            path.contains(".hoodie/metadata/.hoodie/timeline/")
                && path.ends_with(".deltacommit.inflight")
        },
    );
    set_store(&mut table, store.clone());
    let error = table
        .commit(
            &instant,
            statuses.clone(),
            &schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(!store.is_armed());
    assert!(
        matches!(&error, CoreError::Write(message) if message.contains("recommit")),
        "{error:?}"
    );
    assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    table
        .recommit(&instant, statuses, &schema(), &CommitOptions::default())
        .await
        .unwrap();
    assert_eq!(
        rows(dir.path()).await,
        expected(&[("a", 1), ("b", 2), ("c", 3)])
    );
}

/// A write that finds another writer's instant pending with no heartbeat lists
/// the timeline again before rolling it back: here the other writer completes
/// the instant and deletes its heartbeat between the write's first listing
/// and its heartbeat read. Nothing is rolled back, and the write is refused,
/// since a commit completed after it listed the timeline.
#[tokio::test]
async fn test_write_keeps_a_commit_completed_before_its_heartbeat_read() {
    let dir = tempfile::tempdir().unwrap();
    let mut other = detecting_table(dir.path(), false).await;
    commit_base(&mut other).await;
    let instant = other
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(&other, &instant, "nyc", "group-1", &[("c", 3)]).await;
    let heartbeat = dir.path().join(".hoodie/.heartbeat").join(&instant);
    std::fs::create_dir_all(heartbeat.parent().unwrap()).unwrap();
    std::fs::File::create(&heartbeat).unwrap();
    let completing = instant.clone();
    let task = async move {
        other
            .commit(
                &completing,
                vec![status],
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap();
        let _ = std::fs::remove_file(&heartbeat);
    };
    // Opened as another process opens it, sharing neither the lock nor the
    // heartbeats of the handle that started the instant.
    let mut table = other_process(dir.path()).await;
    let heartbeat_path = format!(".hoodie/.heartbeat/{instant}");
    let store = BeforeRequestStore::before_head(
        table.file_system_view.storage.object_store.clone(),
        move |path| path.as_ref().ends_with(&heartbeat_path),
        task.boxed(),
    );
    set_store(&mut table, store.clone());
    let error = table.append([batch("la", &[("d", 4)])]).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(
        matches!(&error, crate::error::CoreError::WriteConflict { reason: crate::error::WriteConflictReason::InstantLost, message }
            if message.contains(&format!("commit {instant} of another writer completed"))),
        "{error}"
    );
    assert_eq!(rollback_plans(dir.path()), 0);
    assert!(!completed_files(dir.path(), &instant).is_empty());
    assert_eq!(
        rows(dir.path()).await,
        expected(&[("a", 1), ("b", 2), ("c", 3)])
    );
}

/// A write verb whose heartbeat another writer judges expired once its data
/// file is stored, and whose instant that writer's rollback then targets,
/// failing before it deletes the instant's `.inflight`, is refused with
/// `WriteConflict` and deletes the data file the rollback, planned from the
/// markers before it was stored, would leave; the next write resumes the
/// rollback.
#[tokio::test]
async fn test_verb_refused_when_another_writers_rollback_targets_it() {
    for (metadata, detect) in [(false, true), (true, true), (false, false), (true, false)] {
        let ctx = format!("metadata table enabled: {metadata}, detects writers: {detect}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = if detect {
            detecting_table(dir.path(), metadata).await
        } else {
            create_table(dir.path(), metadata).await
        };
        let uri = other_process_uri(dir.path());
        commit_base(&mut table).await;
        let heartbeats = dir.path().join(".hoodie/.heartbeat");
        let task = async move {
            // The running write's heartbeat, as old as a stalled writer's.
            assert_eq!(heartbeats.exists(), detect);
            for entry in std::fs::read_dir(&heartbeats).into_iter().flatten() {
                std::fs::File::options()
                    .write(true)
                    .open(entry.unwrap().path())
                    .unwrap()
                    .set_modified(
                        std::time::SystemTime::now() - std::time::Duration::from_secs(3600),
                    )
                    .unwrap();
            }
            let short = [
                ("hoodie.client.heartbeat.interval_in_ms", "1000"),
                ("hoodie.client.heartbeat.tolerable.misses", "1"),
            ];
            let mut other = Table::new_with_options(&uri, short).await.unwrap();
            let store = DeleteFails(
                other.file_system_view.storage.object_store.clone(),
                |path| {
                    !path.contains(".hoodie/metadata/")
                        && path.contains(".hoodie/timeline/")
                        && path.ends_with(".inflight")
                },
            );
            set_store(&mut other, Arc::new(store));
            other.append([batch("nyc", &[("x", 9)])]).await.unwrap_err();
        };
        let store = BeforeRequestStore::before_put(
            table.file_system_view.storage.object_store.clone(),
            |path| {
                let path = path.as_ref();
                !path.contains(".hoodie") && path.ends_with(".parquet")
            },
            task.boxed(),
        );
        set_store(&mut table, store.clone());
        let error = table.append([batch("la", &[("d", 4)])]).await.unwrap_err();
        assert!(!store.is_armed(), "{ctx}");
        assert!(
            matches!(&error, crate::error::CoreError::WriteConflict { reason: crate::error::WriteConflictReason::InstantLost, message } if message.contains("pending rollback")),
            "{ctx}: {error}"
        );
        let instant = table.pending_commits().await.unwrap().remove(0);
        let la = dir.path().join("city=la");
        let left: Vec<_> = std::fs::read_dir(&la)
            .into_iter()
            .flatten()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.contains(&instant) && name.ends_with(".parquet"))
            .collect();
        assert!(left.is_empty(), "{ctx}: {left:?}");
        assert!(completed_files(dir.path(), &instant).is_empty(), "{ctx}");
        if metadata {
            assert_eq!(completed_metadata_commits(dir.path(), &instant), 0, "{ctx}");
        }

        let mut next = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        next.append([batch("la", &[("e", 5)])]).await.unwrap();
        assert_eq!(rollback_plans(dir.path()), 1, "{ctx}");
        assert!(
            !next.pending_commits().await.unwrap().contains(&instant),
            "{ctx}"
        );
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2), ("e", 5)]),
            "{ctx}"
        );
    }
}

/// Requests by kind: `[GET, HEAD, LIST, PUT, DELETE, delete streams]`.
fn tally(counts: &crate::storage::counting::RequestCounts) -> [usize; 6] {
    [
        counts.gets(),
        counts.heads(),
        counts.lists(),
        counts.puts(),
        counts.deletes(),
        counts.delete_streams(),
    ]
}

/// Stages `files` new base files in one partition under one instant and
/// commits or recommits them, returning its requests as [`tally`] counts them.
/// `unnamed` more are staged that no status names.
async fn staged_commit_requests(
    metadata: bool,
    files: usize,
    recommit: bool,
    unnamed: usize,
) -> [usize; 6] {
    use crate::storage::counting::CountingObjectStore;
    use crate::table::builder::TableBuilder;
    use object_store::local::LocalFileSystem;

    let dir = tempfile::tempdir().unwrap();
    commit_base(&mut create_table(dir.path(), metadata).await).await;
    let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
    let mut table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
        .with_object_store(store)
        .build()
        .await
        .unwrap();
    let instant = table
        .start_commit(WriteOperationType::Insert)
        .await
        .unwrap();
    let mut statuses = Vec::new();
    for n in 0..files {
        let key = format!("k{n}");
        statuses.push(stage(&table, &instant, "nyc", &format!("group-{n}"), &[(&key, 0)]).await);
    }
    for n in 0..unnamed {
        stage(
            &table,
            &instant,
            "nyc",
            &format!("unnamed-{n}"),
            &[("u", 0)],
        )
        .await;
    }
    let before = tally(&counts);
    let options = CommitOptions::default();
    if recommit {
        table
            .recommit(&instant, statuses, &schema(), &options)
            .await
    } else {
        table.commit(&instant, statuses, &schema(), &options).await
    }
    .unwrap();
    let after = tally(&counts);
    assert!(markers(&table, &instant).await.is_empty());
    std::array::from_fn(|i| after[i] - before[i])
}

/// A recommit of an instant that completed reads its commit file once,
/// however many files it holds, and without statuses not at all. A recommit of
/// an inflight instant reads as much as its commit does.
#[tokio::test]
async fn test_recommit_of_a_completed_instant_reads_its_commit_once() {
    use crate::storage::counting::CountingObjectStore;
    use crate::table::builder::TableBuilder;
    use object_store::local::LocalFileSystem;

    for (metadata, files) in [(false, 1), (false, 20), (true, 1), (true, 20)] {
        let ctx = format!("metadata table enabled: {metadata}, files: {files}");
        let commit = staged_commit_requests(metadata, files, false, 0).await;
        let recommit = staged_commit_requests(metadata, files, true, 0).await;
        assert_eq!(recommit[0], commit[0], "{ctx}: {recommit:?}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let mut statuses = Vec::new();
        for n in 0..files {
            let key = format!("k{n}");
            let group = format!("group-{n}");
            statuses.push(stage(&table, &instant, "nyc", &group, &[(&key, 0)]).await);
        }
        table
            .commit(
                &instant,
                statuses.clone(),
                &schema(),
                &CommitOptions::default(),
            )
            .await
            .unwrap();
        drop(table);
        let requests = async |statuses: Vec<WriteStatus>| {
            let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
            let mut table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
                .with_object_store(store)
                .build()
                .await
                .unwrap();
            let before = tally(&counts);
            table
                .recommit(&instant, statuses, &schema(), &CommitOptions::default())
                .await
                .unwrap();
            let after = tally(&counts);
            let made: [usize; 6] = std::array::from_fn(|i| after[i] - before[i]);
            made
        };
        let without = requests(Vec::new()).await;
        let with = requests(statuses).await;
        // The timeline and the markers are listed either way.
        assert_eq!(without, [0, 0, 2, 0, 0, 0], "{ctx}");
        assert_eq!(with, [1, 0, 2, 0, 0, 0], "{ctx}");
    }
}

/// A commit lists the timeline once more before it deletes staged files no
/// status names, however many, and makes no other request but the deletes.
#[tokio::test]
async fn test_commit_lists_the_timeline_again_only_to_delete_files() {
    for metadata in [false, true] {
        let mut listed_again = staged_commit_requests(metadata, 1, false, 0).await;
        listed_again[2] += 1;
        for unnamed in [1, 5] {
            let ctx = format!("metadata table enabled: {metadata}, unnamed files: {unnamed}");
            let made = staged_commit_requests(metadata, 1, false, unnamed).await;
            assert_eq!(made[..4], listed_again[..4], "{ctx}: {made:?}");
        }
    }
}

/// A staged commit deletes its markers, one per file, in one delete stream,
/// and makes no other request per file: against a one-file commit, it deletes
/// one more object per file and opens no more delete streams.
#[tokio::test]
async fn test_staged_commit_deletes_markers_in_one_stream() {
    for metadata in [false, true] {
        let one = staged_commit_requests(metadata, 1, false, 0).await;
        for files in [10, 100] {
            let ctx = format!("metadata table enabled: {metadata}, files: {files}");
            let many = staged_commit_requests(metadata, files, false, 0).await;
            assert_eq!(many[..4], one[..4], "{ctx}: {many:?} against {one:?}");
            assert_eq!(
                many[4..],
                [one[4] + files - 1, one[5]],
                "{ctx}: {many:?} against {one:?}"
            );
        }
    }
}

/// A marker whose delete fails stays after the commit, and the commit's other
/// markers are still deleted, whichever marker the delete stream yields first.
#[tokio::test]
async fn test_staged_commit_failed_marker_delete_leaves_only_that_marker() {
    // The first marker the delete stream yields, which is the one that fails.
    static FAILED: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let instant = table
        .start_commit(WriteOperationType::Insert)
        .await
        .unwrap();
    let mut statuses = Vec::new();
    for (n, key) in ["a", "b", "c"].into_iter().enumerate() {
        statuses.push(stage(&table, &instant, "sf", &format!("group-{n}"), &[(key, 0)]).await);
    }
    let store = DeleteFails(
        table.file_system_view.storage.object_store.clone(),
        |path| {
            path.contains(".marker.")
                && FAILED
                    .lock()
                    .unwrap()
                    .get_or_insert_with(|| path.to_string())
                    .as_str()
                    == path
        },
    );
    set_store(&mut table, Arc::new(store));
    table
        .commit(&instant, statuses, &schema(), &CommitOptions::default())
        .await
        .unwrap();
    let failed = FAILED.lock().unwrap().clone().unwrap();
    let kept = failed
        .split_once(&format!(".hoodie/.temp/{instant}/"))
        .unwrap()
        .1;
    assert_eq!(markers(&table, &instant).await, [kept]);
    assert_eq!(completed_files(dir.path(), &instant).len(), 1);
}

/// Key-value entries stored as a list of structs, as a map is when its writer
/// spells it out.
fn entries_list() -> DataType {
    DataType::List(Arc::new(Field::new("element", entries(), true)))
}

fn entries() -> DataType {
    DataType::Struct(
        vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Utf8, true),
        ]
        .into(),
    )
}

/// A list of structs with `children`.
fn entries_with(children: &[Field]) -> DataType {
    DataType::List(Arc::new(Field::new(
        "element",
        DataType::Struct(children.to_vec().into()),
        true,
    )))
}

/// The test schema with `extra` columns after its own.
fn schema_with(extra: &[Field]) -> SchemaRef {
    let mut fields: Vec<Field> = schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    fields.extend(extra.iter().cloned());
    Arc::new(Schema::new(fields))
}

/// Stages a base file in `city=sf` whose rows also carry a `tags` list of
/// key-value entries.
async fn stage_tags(
    table: &Table,
    instant: &str,
    file_id: &str,
    rows: &[(&str, i64)],
) -> WriteStatus {
    let data_schema = schema_with(&[Field::new("tags", entries_list(), true)]);
    let mut handle = CreateHandle::builder(table.base_url().as_str())
        .with_resolved_options(table.hudi_options())
        .with_data_schema(data_schema)
        .with_instant_time(instant)
        .with_partition_path("city=sf")
        .with_file_id(file_id)
        .with_write_token("0-1-0")
        .with_task_partition_id(0)
        .build()
        .unwrap();
    let base = batch("sf", rows);
    let pairs = arrow_array::StructArray::from(vec![
        (
            Arc::new(Field::new("key", DataType::Utf8, false)),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef,
        ),
        (
            Arc::new(Field::new("value", DataType::Utf8, true)),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|_| "v"))) as ArrayRef,
        ),
    ]);
    let tags = arrow_array::ListArray::new(
        Arc::new(Field::new("element", entries(), true)),
        arrow_buffer::OffsetBuffer::from_lengths(vec![1; rows.len()]),
        Arc::new(pairs),
        None,
    );
    let mut columns = base.columns().to_vec();
    let mut fields: Vec<Field> = base
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();
    columns.push(Arc::new(tags));
    fields.push(Field::new("tags", entries_list(), true));
    let tagged = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    handle.create_marker().await.unwrap();
    handle.write(&tagged).await.unwrap();
    handle.close().await.unwrap()
}

/// The schema of the first commit in the schema tests: `tags` written in its
/// files, and `note` and `n`, which its files leave null.
fn first_schema() -> SchemaRef {
    schema_with(&[
        Field::new("tags", entries_list(), true),
        Field::new("note", DataType::Utf8, true),
        Field::new("n", DataType::Int32, true),
    ])
}

/// A table with one commit of `a` under [`first_schema`].
async fn commit_tagged(dir: &Path) -> Table {
    let mut table = create_table(dir, false).await;
    let instant = table
        .start_commit(WriteOperationType::BulkInsert)
        .await
        .unwrap();
    let status = stage_tags(&table, &instant, "group-0", &[("a", 1)]).await;
    table
        .commit(
            &instant,
            vec![status],
            &first_schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap();
    table
}

/// A commit, or recommit, whose schema the table's files cannot be read as is
/// refused before anything is stored: the instant stays inflight, rolls back,
/// and the table reads as before.
#[tokio::test]
async fn test_commit_schema_the_files_cannot_be_read_as_refused() {
    let tags = |data_type: DataType| Field::new("tags", data_type, true);
    let note = Field::new("note", DataType::Utf8, true);
    let n = Field::new("n", DataType::Int32, true);
    let long_keys = DataType::List(Arc::new(Field::new(
        "element",
        DataType::Struct(
            vec![
                Field::new("key", DataType::Int64, false),
                Field::new("value", DataType::Utf8, true),
            ]
            .into(),
        ),
        true,
    )));
    let cases = [
        (
            "an entry key as a long",
            schema_with(&[tags(long_keys), note.clone(), n.clone()]),
            "column 'tags' changes from List",
        ),
        (
            "a dropped column",
            schema_with(&[tags(entries_list()), n.clone()]),
            "it drops column 'note'",
        ),
        (
            "a string as a long",
            schema_with(&[
                tags(entries_list()),
                Field::new("note", DataType::Int64, true),
                n.clone(),
            ]),
            "column 'note' changes from Utf8 to Int64",
        ),
        (
            "an entry's value dropped",
            schema_with(&[
                tags(entries_with(&[Field::new("key", DataType::Utf8, false)])),
                note.clone(),
                n.clone(),
            ]),
            "column 'tags' changes from List",
        ),
        (
            "an entry value renamed by case",
            schema_with(&[
                tags(entries_with(&[
                    Field::new("key", DataType::Utf8, false),
                    Field::new("Value", DataType::Utf8, true),
                ])),
                note.clone(),
                n.clone(),
            ]),
            "column 'tags' changes from List",
        ),
        (
            "an entry child that is not nullable",
            schema_with(&[
                tags(entries_with(&[
                    Field::new("key", DataType::Utf8, false),
                    Field::new("value", DataType::Utf8, true),
                    Field::new("rank", DataType::Int64, false),
                ])),
                note.clone(),
                n.clone(),
            ]),
            "column 'tags' changes from List",
        ),
        (
            "a new column that is not nullable",
            schema_with(&[
                tags(entries_list()),
                note.clone(),
                n.clone(),
                Field::new("m", DataType::Int64, false),
            ]),
            "new column 'm' is not nullable",
        ),
    ];
    for (ctx, schema, reason) in cases {
        let dir = tempfile::tempdir().unwrap();
        let mut table = commit_tagged(dir.path()).await;
        let instant = table
            .start_commit(WriteOperationType::BulkInsert)
            .await
            .unwrap();
        let status = stage_tags(&table, &instant, "group-1", &[("b", 2)]).await;
        for recommit in [false, true] {
            let result = if recommit {
                table
                    .recommit(
                        &instant,
                        vec![status.clone()],
                        &schema,
                        &CommitOptions::default(),
                    )
                    .await
            } else {
                table
                    .commit(
                        &instant,
                        vec![status.clone()],
                        &schema,
                        &CommitOptions::default(),
                    )
                    .await
            };
            let error = result.unwrap_err();
            assert!(
                matches!(&error, CoreError::Schema(message) if message.contains(reason)),
                "{ctx}, recommit: {recommit}: {error}"
            );
        }
        assert_eq!(
            table.pending_commits().await.unwrap(),
            [instant.as_str()],
            "{ctx}"
        );
        assert!(completed_files(dir.path(), &instant).is_empty(), "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]), "{ctx}");
        assert!(table.rollback(&instant).await.unwrap(), "{ctx}");
        assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]), "{ctx}");
    }
}

/// A schema the files read as commits: promoted columns, nested ones
/// included, a new nullable column and struct child, which older files read
/// as null, and a column made non-nullable, recorded nullable as the table
/// declares it, since older files may hold nulls there.
#[tokio::test]
async fn test_commit_schema_evolution_commits() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = commit_tagged(dir.path()).await;
    let instant = table
        .start_commit(WriteOperationType::BulkInsert)
        .await
        .unwrap();
    let status = stage_tags(&table, &instant, "group-1", &[("b", 2)]).await;
    let evolved = schema_with(&[
        Field::new(
            "tags",
            entries_with(&[
                Field::new("key", DataType::Utf8, false),
                Field::new("value", DataType::Binary, true),
                Field::new("rank", DataType::Int64, true),
            ]),
            true,
        ),
        Field::new("note", DataType::Utf8, false),
        Field::new("n", DataType::Int64, true),
        Field::new("extra", DataType::Utf8, true),
    ]);
    table
        .commit(&instant, vec![status], &evolved, &CommitOptions::default())
        .await
        .unwrap();
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
    let read = Table::new(dir.path().to_str().unwrap())
        .await
        .unwrap()
        .get_schema()
        .await
        .unwrap();
    assert_eq!(
        read.field_with_name("n").unwrap().data_type(),
        &DataType::Int64
    );
    assert!(read.field_with_name("extra").unwrap().is_nullable());
    assert!(read.field_with_name("note").unwrap().is_nullable());
    let DataType::List(item) = read.field_with_name("tags").unwrap().data_type() else {
        panic!("tags is not a list");
    };
    let DataType::Struct(children) = item.data_type() else {
        panic!("tags is not a list of structs");
    };
    let names: Vec<&str> = children.iter().map(|c| c.name().as_str()).collect();
    assert_eq!(names, ["key", "value", "rank"]);
    assert_eq!(children[1].data_type(), &DataType::Binary);
}

/// The table schema is the latest commit's that records one: a later commit
/// recording none, as a partition delete may leave, is passed over.
#[tokio::test]
async fn test_commit_schema_checked_against_latest_recorded_schema() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = commit_tagged(dir.path()).await;
    let unrecorded = table
        .start_commit(WriteOperationType::BulkInsert)
        .await
        .unwrap();
    let status = stage_tags(&table, &unrecorded, "group-1", &[("b", 2)]).await;
    table
        .commit(
            &unrecorded,
            vec![status],
            &first_schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap();
    let completed = dir
        .path()
        .join(".hoodie/timeline")
        .join(&completed_files(dir.path(), &unrecorded)[0]);
    let mut metadata = commit_metadata(dir.path(), &unrecorded);
    metadata.extra_metadata.as_mut().unwrap().remove("schema");
    std::fs::write(completed, metadata.to_avro_bytes().unwrap()).unwrap();

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let instant = table
        .start_commit(WriteOperationType::BulkInsert)
        .await
        .unwrap();
    let status = stage_tags(&table, &instant, "group-2", &[("c", 3)]).await;
    let error = table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CoreError::Schema(message) if message.contains("it drops column 'tags'")),
        "{error}"
    );
}

/// Readers resolve the schema of the commit requested last, so a commit that
/// completes after a later-requested one is refused when its schema evolves
/// that commit's, or makes a column or struct child nullable that it requires,
/// and stays inflight; with the same schema it commits.
#[tokio::test]
async fn test_commit_schema_evolved_before_later_requested_commit_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = commit_tagged(dir.path()).await;
    let early = table
        .start_commit(WriteOperationType::BulkInsert)
        .await
        .unwrap();
    let later = table
        .start_commit(WriteOperationType::BulkInsert)
        .await
        .unwrap();
    let status = stage_tags(&table, &later, "group-1", &[("b", 2)]).await;
    table
        .commit(
            &later,
            vec![status],
            &first_schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap();
    let status = stage_tags(&table, &early, "group-2", &[("c", 3)]).await;
    let added = schema_with(&[
        Field::new("tags", entries_list(), true),
        Field::new("note", DataType::Utf8, true),
        Field::new("n", DataType::Int32, true),
        Field::new("extra", DataType::Utf8, true),
    ]);
    let promoted = schema_with(&[
        Field::new("tags", entries_list(), true),
        Field::new("note", DataType::Utf8, true),
        Field::new("n", DataType::Int64, true),
    ]);
    // `value` is required in the later commit's schema, and so is each tag's
    // `key`: this instant may not write either as nullable.
    let relaxed = {
        let mut fields: Vec<Field> = first_schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        let index = fields.iter().position(|f| f.name() == "value").unwrap();
        fields[index] = fields[index].clone().with_nullable(true);
        Arc::new(Schema::new(fields))
    };
    let relaxed_child = schema_with(&[
        Field::new(
            "tags",
            entries_with(&[
                Field::new("key", DataType::Utf8, true),
                Field::new("value", DataType::Utf8, true),
            ]),
            true,
        ),
        Field::new("note", DataType::Utf8, true),
        Field::new("n", DataType::Int32, true),
    ]);
    for (schema, column) in [
        (added, "extra"),
        (promoted, "n"),
        (relaxed, "value"),
        (relaxed_child, "tags"),
    ] {
        let error = table
            .commit(
                &early,
                vec![status.clone()],
                &schema,
                &CommitOptions::default(),
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("commit {later} was requested after it"))
                && error.contains(&format!("column '{column}'")),
            "{error}"
        );
        assert_eq!(table.pending_commits().await.unwrap(), [early.as_str()]);
        assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
    }
    table
        .commit(
            &early,
            vec![status],
            &first_schema(),
            &CommitOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        rows(dir.path()).await,
        expected(&[("a", 1), ("b", 2), ("c", 3)])
    );
}

/// A commit whose schema held when it was first checked is refused under the
/// completing lock when a commit that completed meanwhile changed the table's
/// schema: one adding another column, which this one would drop, or one
/// making a column nullable, which this one would record as not nullable.
#[tokio::test]
async fn test_commit_schema_changed_after_first_check_refused() {
    let with = |column: &str, value_nullable: bool| {
        let mut fields: Vec<Field> = schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields[2] = fields[2].clone().with_nullable(value_nullable);
        fields.extend([
            Field::new("tags", entries_list(), true),
            Field::new("note", DataType::Utf8, true),
            Field::new("n", DataType::Int32, true),
            Field::new(column, DataType::Utf8, true),
        ]);
        Arc::new(Schema::new(fields))
    };
    let cases = [
        (with("x", false), with("y", false), "it drops column 'x'"),
        (
            with("x", true),
            with("x", false),
            "a commit that completed since it started changed the table's schema",
        ),
    ];
    for (other_schema, own_schema, message) in cases {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let mut table = commit_tagged(dir.path()).await;
        let other = table
            .start_commit(WriteOperationType::BulkInsert)
            .await
            .unwrap();
        let instant = table
            .start_commit(WriteOperationType::BulkInsert)
            .await
            .unwrap();
        let other_status = stage_tags(&table, &other, "group-1", &[("b", 2)]).await;
        let status = stage_tags(&table, &instant, "group-2", &[("c", 3)]).await;
        let task = {
            let other = other.clone();
            async move {
                let mut table = Table::new(&uri).await.unwrap();
                table
                    .commit(
                        &other,
                        vec![other_status],
                        &other_schema,
                        &CommitOptions::default(),
                    )
                    .await
                    .unwrap();
            }
        };
        let marker_dir = format!(".hoodie/.temp/{instant}");
        let store = BeforeRequestStore::before_list(
            table.file_system_view.storage.object_store.clone(),
            move |prefix| prefix.as_ref().ends_with(&marker_dir),
            task.boxed(),
        );
        set_store(&mut table, store.clone());
        let error = table
            .commit(
                &instant,
                vec![status],
                &own_schema,
                &CommitOptions::default(),
            )
            .await
            .unwrap_err();
        assert!(!store.is_armed());
        // Another writer's commit completing between the checks is a lost race.
        assert!(
            is_conflict(&error, WriteConflictReason::ConflictingWrite, &[message]),
            "{error:?}"
        );
        assert!(completed_files(dir.path(), &instant).is_empty());
        assert!(!completed_files(dir.path(), &other).is_empty());
        let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
        assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
    }
}

/// By default no heartbeat is stored, yet an instant one handle keeps open
/// refuses a write on any handle of the process, and then commits.
#[tokio::test]
async fn test_open_instant_refuses_writes_of_this_process() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let path = &dir.path().join("t@prod");
        std::fs::create_dir(path).unwrap();
        let mut table = create_table(path, metadata).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
        let mut clone = table.clone();
        let mut other = Table::new(path.to_str().unwrap()).await.unwrap();
        let url = url::Url::from_directory_path(dir.path()).unwrap();
        let mut escaped = Table::new(&format!("{url}t%40prod")).await.unwrap();
        let (here, there) = ("open on this table handle", "open on another table handle");
        for (writer, handle, state) in [
            ("the handle", &mut table, here),
            ("a clone", &mut clone, here),
            ("another handle", &mut other, there),
            ("a handle on the escaped URL", &mut escaped, there),
        ] {
            let error = handle
                .append([batch("nyc", &[("b", 2)])])
                .await
                .unwrap_err();
            assert!(
                is_conflict(&error, WriteConflictReason::InstantLost, &[&instant, state]),
                "{ctx}, {writer}: {error}"
            );
            assert!(
                handle.has_live_heartbeat(&instant).await.unwrap(),
                "{ctx}, {writer}"
            );
            assert_eq!(handle.last_heartbeat_time(&instant).await.unwrap(), None);
        }
        assert_eq!(heartbeat_files(path), Vec::<String>::new(), "{ctx}");

        table
            .commit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert!(!other.has_live_heartbeat(&instant).await.unwrap(), "{ctx}");
        other.append([batch("nyc", &[("b", 2)])]).await.unwrap();
        assert_eq!(rows(path).await, expected(&[("a", 1), ("b", 2)]), "{ctx}");
        assert_eq!(rollback_plans(path), 0, "{ctx}");
    }
}

/// An instant whose handles are all dropped is a failed write: the next write
/// of the process rolls it back at once. So is that of a dropped write call.
#[tokio::test]
async fn test_instant_of_a_dropped_writer_is_rolled_back_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let mut dropped = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let open = dropped
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    drop(dropped);
    assert!(!table.has_live_heartbeat(&open).await.unwrap());
    table.append([batch("sf", &[("a", 1)])]).await.unwrap();
    assert_eq!(rollback_plans(dir.path()), 1);

    let mut hung = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let store = BeforeRequestStore::before_put(
        hung.file_system_view.storage.object_store.clone(),
        |path| path.as_ref().ends_with(".parquet"),
        futures::future::pending().boxed(),
    );
    set_store(&mut hung, store.clone());
    let write = hung.append([batch("sf", &[("lost", 0)])]);
    tokio::time::timeout(std::time::Duration::from_secs(2), write)
        .await
        .unwrap_err();
    assert!(!store.is_armed());
    table.append([batch("sf", &[("b", 2)])]).await.unwrap();
    assert_eq!(rollback_plans(dir.path()), 2);
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
}

/// An instant started beside a write verb that is running on another handle of
/// the process, or on a clone, is refused by default too: the verb would
/// complete without seeing what the instant's commit replaced.
#[tokio::test]
async fn test_start_commit_beside_a_running_verb_of_this_process_is_refused() {
    for clone in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), false).await;
        commit_base(&mut table).await;
        let mut second = if clone {
            table.clone()
        } else {
            Table::new(dir.path().to_str().unwrap()).await.unwrap()
        };
        let started = Arc::new(std::sync::Mutex::new(None));
        let slot = started.clone();
        let store = BeforeRequestStore::before_put(
            table.file_system_view.storage.object_store.clone(),
            |path| path.as_ref().ends_with(".parquet"),
            async move {
                *slot.lock().unwrap() = Some(second.start_commit(WriteOperationType::Upsert).await);
            }
            .boxed(),
        );
        set_store(&mut table, store.clone());
        table.append([batch("nyc", &[("z", 9)])]).await.unwrap();
        assert!(!store.is_armed());
        let error = started.lock().unwrap().take().unwrap().unwrap_err();
        assert!(
            is_conflict(&error, WriteConflictReason::InstantLost, &["running"]),
            "clone: {clone}: {error}"
        );
        assert!(table.pending_commits().await.unwrap().is_empty());
    }
}

/// A handle that detects other writers and one that does not refuse each
/// other's open instants within the process.
#[tokio::test]
async fn test_handles_of_this_process_that_differ_in_detection_refuse_each_other() {
    for detecting_first in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut plain = create_table(dir.path(), false).await;
        let uri = dir.path().to_str().unwrap();
        let mut detecting = Table::new_with_options(uri, [DETECT_WRITERS])
            .await
            .unwrap();
        let (first, second) = if detecting_first {
            (&mut detecting, &mut plain)
        } else {
            (&mut plain, &mut detecting)
        };
        let instant = first
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let appended = second.append([batch("nyc", &[("b", 2)])]).await;
        let started = second.start_commit(WriteOperationType::Upsert).await;
        for error in [appended.unwrap_err(), started.unwrap_err()] {
            assert!(
                is_conflict(&error, WriteConflictReason::InstantLost, &[&instant]),
                "detecting first: {detecting_first}: {error}"
            );
        }
        assert!(first.rollback(&instant).await.unwrap());
        second.append([batch("nyc", &[("b", 2)])]).await.unwrap();
    }
}

/// An instant two handles of the process hold stays open until both are gone.
#[tokio::test]
async fn test_instant_held_by_two_handles_stays_open_when_one_is_dropped() {
    for drop_the_starter in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut starter = create_table(dir.path(), false).await;
        let instant = starter
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&starter, &instant, "sf", "group-0", &[("a", 1)]).await;
        let mut second = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        // Refused under the lock, once the handle holds the instant, for a
        // schema no commit can record.
        let unusable = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "bad-name",
            arrow_schema::DataType::Int32,
            true,
        )]);
        second
            .commit(
                &instant,
                vec![status.clone()],
                &unusable,
                &CommitOptions::default(),
            )
            .await
            .unwrap_err();
        assert!(second.heartbeats.runs_unscoped(&instant));
        let mut holder = if drop_the_starter {
            drop(starter);
            second
        } else {
            drop(second);
            starter
        };
        let mut other = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let error = other.append([batch("nyc", &[("b", 2)])]).await.unwrap_err();
        assert!(
            is_conflict(&error, WriteConflictReason::InstantLost, &["is open"]),
            "{error}"
        );
        holder
            .commit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap();
        assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
    }
}

/// By default a write in another process takes an open instant for a failed
/// write and rolls it back; the instant's commit is then refused, and only the
/// other process's rows are in the table.
#[tokio::test]
async fn test_another_process_rolls_back_an_open_instant_by_default() {
    for metadata in [false, true] {
        let ctx = format!("metadata table enabled: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await;
        let mut other = other_process(dir.path()).await;
        assert!(!other.has_live_heartbeat(&instant).await.unwrap(), "{ctx}");
        other.append([batch("nyc", &[("b", 2)])]).await.unwrap();
        assert_eq!(rollback_plans(dir.path()), 1, "{ctx}");
        let error = table
            .commit(&instant, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap_err();
        assert!(
            is_conflict(
                &error,
                WriteConflictReason::InstantLost,
                &["not an inflight commit"]
            ),
            "{ctx}: {error}"
        );
        assert_eq!(rows(dir.path()).await, expected(&[("b", 2)]), "{ctx}");
    }
}

/// `Table::create` applies a policy it is given, under either key and in either
/// case, to the handle it returns and stores none, so a later open chooses its
/// own.
#[tokio::test]
async fn test_create_does_not_store_the_failed_writes_policy() {
    const OLDER: &str = "hoodie.cleaner.policy.failed.writes";
    for (key, value, other) in [
        (DETECT_WRITERS.0, "LAZY", "EAGER"),
        (DETECT_WRITERS.0, "EAGER", "LAZY"),
        (OLDER, "lazy", "EAGER"),
    ] {
        let ctx = format!("{key}={value}");
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let builder = Table::create(uri).with_option(key, value);
        let created = create_table_from(builder, true, true, TableTypeValue::CopyOnWrite).await;
        for properties in [
            ".hoodie/hoodie.properties",
            ".hoodie/metadata/.hoodie/hoodie.properties",
        ] {
            let stored = std::fs::read_to_string(dir.path().join(properties)).unwrap();
            assert!(!stored.contains("failed.writes"), "{ctx}: {stored}");
        }

        let unset = Table::new(uri).await.unwrap();
        let reopened = Table::new_with_options(uri, [(key, other)]).await.unwrap();
        for (mut table, detects) in [
            (created, value.eq_ignore_ascii_case("LAZY")),
            (unset, false),
            (reopened, other == "LAZY"),
        ] {
            let instant = table
                .start_commit(WriteOperationType::Upsert)
                .await
                .unwrap();
            assert_eq!(
                heartbeat_files(dir.path()).contains(&instant),
                detects,
                "{ctx}"
            );
            table.rollback(&instant).await.unwrap();
        }
    }
}

/// A handle opened without options detects other writers when the table stores
/// the policy, under either key, and one that passes the same value opens.
#[tokio::test]
async fn test_a_stored_failed_writes_policy_applies_to_every_handle() {
    for key in [DETECT_WRITERS.0, "hoodie.cleaner.policy.failed.writes"] {
        let dir = tempfile::tempdir().unwrap();
        create_table(dir.path(), false).await;
        store_policy(dir.path(), (key, "LAZY"));
        for options in [vec![], vec![(key, "lazy")], vec![(key, "LAZY")]] {
            let mut table = Table::new_with_options(dir.path().to_str().unwrap(), options.clone())
                .await
                .unwrap_or_else(|e| panic!("{options:?}: {e}"));
            let instant = table
                .start_commit(WriteOperationType::Upsert)
                .await
                .unwrap();
            assert_eq!(heartbeat_files(dir.path()), [instant.as_str()], "{key}");
            table.rollback(&instant).await.unwrap();
        }
    }
}

/// A table that stores `NEVER`, which Java accepts and hudi-rs does not
/// support, stays writable: failed writes are rolled back as under `EAGER`, and
/// no heartbeat is stored.
#[tokio::test]
async fn test_table_that_stores_never_stays_writable() {
    let dir = tempfile::tempdir().unwrap();
    create_table(dir.path(), false).await;
    store_policy(dir.path(), (DETECT_WRITERS.0, "NEVER"));
    let mut starter = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    starter
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
    drop(starter);
    let error = Table::new_with_options(dir.path().to_str().unwrap(), [DETECT_WRITERS])
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("LAZY") && error.contains("NEVER"), "{error}");

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    table.append([batch("sf", &[("a", 1)])]).await.unwrap();
    assert_eq!(rollback_plans(dir.path()), 1);
    let instant = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap();
    let status = stage(&table, &instant, "nyc", "group-0", &[("b", 2)]).await;
    table
        .commit(&instant, vec![status], &schema(), &CommitOptions::default())
        .await
        .unwrap();
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
}
