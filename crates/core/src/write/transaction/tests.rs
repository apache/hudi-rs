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

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::FutureExt;

use crate::config::table::TableTypeValue;
use crate::error::CoreError;
use crate::metadata::commit::HoodieCommitMetadata;
use crate::metadata::replace_commit::{
    HoodieReplaceCommitMetadata, HoodieRequestedReplaceMetadata,
};
use crate::storage::fault::{BeforeRequestStore, DeleteFails, FaultyPutStore, PutFault};
use crate::table::{QueryType, ReadOptions, Table};
use crate::write::{
    CommitOptions, CreateHandle, MergeHandle, StartCommitOptions, WriteOperationType, WriteStatus,
};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

async fn create_table(dir: &Path, metadata: bool) -> Table {
    create_table_with(dir, metadata, true).await
}

/// A table partitioned by `city`, or unpartitioned.
async fn create_table_with(dir: &Path, metadata: bool, partitioned: bool) -> Table {
    let partition_fields: &[&str] = if partitioned { &["city"] } else { &[] };
    Table::create(dir.to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::CopyOnWrite)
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
    let mut handle = merge_handle(table, instant, city, base, token);
    handle.create_marker().await.unwrap();
    handle.write(&batch(city, rows)).await.unwrap();
    handle.close().await.unwrap().unwrap()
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

fn path(status: &WriteStatus) -> String {
    status.stat().path.clone().unwrap()
}

fn file_name(path: &str) -> &str {
    path.rsplit_once('/').unwrap().1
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
                error.to_string().contains(refusal.as_str()),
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
        let mut table = create_table(dir.path(), metadata).await;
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
            .build()
            .await
            .unwrap();
        let lists_partition = |from: usize| {
            counts.listed_prefixes()[from..]
                .iter()
                .any(|prefix| !prefix.contains(".hoodie") && prefix.ends_with("city=sf"))
        };
        let refused = |error: crate::error::CoreError, file_id: &str| {
            let error = error.to_string();
            assert!(
                error.contains(&format!("file group '{file_id}'"))
                    && error.contains("that this commit creates"),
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

        // Another handle's write rolls back the pending instants, which can
        // remove files, so the next insert-only commit lists again.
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
        assert!(completed_files(dir.path(), &first).is_empty(), "{ctx}");

        let reuse = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let status = stage(&table, &reuse, "sf", "group-f", &[("c", 3)]).await;
        let error = table
            .commit(&reuse, vec![status], &schema(), &CommitOptions::default())
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("file group 'group-f'") && error.contains("that this commit creates"),
            "{ctx}: {error}"
        );
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2)]),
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
        let mut table = create_table(dir.path(), metadata).await;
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
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("which also wrote file group 'group-x'"),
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
            error.to_string().contains("conflicts with a later commit"),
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
        let mut table = create_table(dir.path(), metadata).await;
        let instant = table
            .start_commit(WriteOperationType::Upsert)
            .await
            .unwrap();
        let statuses = vec![stage(&table, &instant, "sf", "group-0", &[("a", 1)]).await];

        let (other_statuses, other_instant) = (statuses.clone(), instant.clone());
        let task = async move {
            let mut other = Table::new(&uri).await.unwrap();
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
        assert!(error.to_string().contains(expected_error), "{ctx}: {error}");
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
        if finisher == "commit" {
            assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]), "{ctx}");
        }
    }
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
            error.to_string().contains("pending rollback"),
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
    let mut table = create_table(dir.path(), false).await;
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
    assert_eq!(completed_files(dir.path(), &instant).len(), 1);
    assert!(dir.path().join(&committed).exists());
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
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

/// Fails the first put `fails` matches, given the path and the instant's
/// action, during a commit of an upsert and of an insert overwrite, which
/// replaces `city=sf`'s file group; then, from a reopened table, recommits
/// the instant, abandons it with no statuses, or rolls it back.
async fn recommit_after_failed_put(fails: fn(&str, &str) -> bool) {
    let operations = [
        WriteOperationType::Upsert,
        WriteOperationType::InsertOverwrite,
    ];
    for (operation, mode) in operations
        .into_iter()
        .flat_map(|operation| ["recommit", "abandon", "rollback"].map(|mode| (operation, mode)))
    {
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), true).await;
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
        let ctx = format!("{operation:?}, mode: {mode}");
        assert!(!store.is_armed(), "{ctx}");
        assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
        assert_eq!(
            rows(dir.path()).await,
            expected(&[("a", 1), ("b", 2)]),
            "{ctx}: read before recovery"
        );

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
        let mut table = create_table(dir.path(), false).await;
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
    }
}

#[tokio::test]
async fn test_commit_unknown_instant_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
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
        error.to_string().contains("not an inflight commit"),
        "{error}"
    );
}

#[tokio::test]
async fn test_commit_completed_instant_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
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
    assert!(error.to_string().contains("already completed"), "{error}");
    assert_eq!(completed_files(dir.path(), &instant).len(), 1);
}

async fn column_stats_table(dir: &Path) -> Table {
    Table::create(dir.to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_record_index_enabled(false)
        .create()
        .await
        .unwrap()
}

#[tokio::test]
async fn test_start_commit_column_stats_table_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = column_stats_table(dir.path()).await;
    let error = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("column_stats"), "{error}");
    assert!(table.pending_commits().await.unwrap().is_empty());
}

/// The refusal runs before the instant's state is read.
#[tokio::test]
async fn test_commit_column_stats_table_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = column_stats_table(dir.path()).await;
    for recommit in [false, true] {
        let commit = if recommit {
            table
                .recommit(
                    "20260101000000000",
                    Vec::new(),
                    &schema(),
                    &CommitOptions::default(),
                )
                .await
        } else {
            table
                .commit(
                    "20260101000000000",
                    Vec::new(),
                    &schema(),
                    &CommitOptions::default(),
                )
                .await
        };
        let error = commit.unwrap_err();
        assert!(error.to_string().contains("column_stats"), "{error}");
    }
}

#[tokio::test]
async fn test_start_commit_merge_on_read_table_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_metadata_table_enabled(false)
        .create()
        .await
        .unwrap();
    let error = table
        .start_commit(WriteOperationType::Upsert)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("COPY_ON_WRITE"), "{error}");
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
    assert!(error.to_string().contains("already completed"), "{error}");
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
    assert!(error.to_string().contains("pending rollback"), "{error}");

    assert!(table.rollback(&other).await.unwrap());
    assert!(!dir.path().join(&other_path).exists());
    assert_eq!(rollback_plans(), 1);
    assert_eq!(table.pending_commits().await.unwrap(), [failed.as_str()]);

    assert!(table.rollback(&failed).await.unwrap());
    assert_eq!(rollback_plans(), 0);
    assert!(table.pending_commits().await.unwrap().is_empty());
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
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
        let mut table = create_table_with(dir.path(), metadata, false).await;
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
                let error = committed.unwrap_err().to_string();
                assert!(
                    error.contains(&format!("conflicts with commit {later}"))
                        && error.contains(&format!(
                            "wrote file group '{group}' in partition 'city=sf'"
                        )),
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
        let mut table = create_table(dir.path(), metadata).await;
        commit_base(&mut table).await;
        let overwrite = table
            .start_commit(WriteOperationType::InsertOverwrite)
            .await
            .unwrap();
        let staged = stage(&table, &overwrite, "sf", "group-9", &[("z", 26)]).await;
        let (delete_tx, delete_rx) = futures::channel::oneshot::channel();
        let task = async move {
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
            .unwrap_err()
            .to_string();
        assert!(!store.is_armed(), "{ctx}");
        let delete = delete_rx.await.unwrap();
        assert!(
            error.contains(&format!("conflicts with commit {delete}"))
                && error.contains("replaced file group 'group-0' in partition 'city=sf'"),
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
        let mut table = create_table(dir.path(), true).await;
        commit_base(&mut table).await;
        let overwrite = table
            .start_commit(WriteOperationType::InsertOverwrite)
            .await
            .unwrap();
        let staged = stage(&table, &overwrite, "sf", "group-9", &[("z", 26)]).await;
        let timeline = dir.path().join(".hoodie/timeline");
        let task = async move {
            if landing == "clustering" {
                let requested = timeline.join("20200101000000000.clustering.requested");
                std::fs::write(requested, b"").unwrap();
                return;
            }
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
    let mut table = create_table_with(dir.path(), true, false).await;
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
            error.to_string().contains("pending rollback"),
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

        assert!(table.rollback(&instant).await.unwrap(), "{ctx}");
        commit_file(&mut table, "sf", "group-y", &[("y", 2)]).await;
        assert_eq!(rows(dir.path()).await, expected(&[("y", 2)]), "{ctx}");
        assert!(!dir.path().join(&staged).exists(), "{ctx}");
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
/// handle, MERGE for a merge handle.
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
        if marked_first {
            create.create_marker().await.unwrap();
            merge.create_marker().await.unwrap();
        }
        create.write(&batch("nyc", &[("c", 3)])).await.unwrap();
        let created = path(&create.close().await.unwrap());
        merge.write(&batch("sf", &[("a", 10)])).await.unwrap();
        let merged = path(&merge.close().await.unwrap().unwrap());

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
        for (file, io_type) in [(&created, "CREATE"), (&merged, "MERGE")] {
            let marker = position(&format!("{temp}/{file}.marker.{io_type}"));
            assert!(marker < position(file), "{ctx}: {puts:?}");
        }
        assert_eq!(puts.len(), 4, "{ctx}: {puts:?}");
    }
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
            .unwrap_err()
            .to_string();
        assert!(!store.is_armed());
        assert!(error.contains(message), "{error}");
        assert!(completed_files(dir.path(), &instant).is_empty());
        assert!(!completed_files(dir.path(), &other).is_empty());
        let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);
        assert_eq!(rows(dir.path()).await, expected(&[("a", 1), ("b", 2)]));
    }
}
