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

use std::path::Path;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use futures::FutureExt;

use crate::config::table::TableTypeValue;
use crate::error::CoreError;
use crate::metadata::commit::HoodieCommitMetadata;
use crate::storage::fault::{BeforeRequestStore, FaultyPutStore, PutFault};
use crate::table::{ReadOptions, Table};
use crate::write::{CommitOptions, CreateHandle, MergeHandle, WriteOperationType, WriteStatus};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

async fn create_table(dir: &Path, metadata: bool) -> Table {
    Table::create(dir.to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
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

fn create_handle(table: &Table, instant: &str, city: &str, file_id: &str) -> CreateHandle {
    CreateHandle::builder(table.base_url().as_str())
        .with_resolved_options(table.hudi_options())
        .with_data_schema(schema())
        .with_instant_time(instant)
        .with_partition_path(format!("city={city}"))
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
    let file_id = base.rsplit_once('/').unwrap().1.split('_').next().unwrap();
    let mut handle = MergeHandle::builder(table.base_url().as_str())
        .with_resolved_options(table.hudi_options())
        .with_data_schema(schema())
        .with_instant_time(instant)
        .with_partition_path(format!("city={city}"))
        .with_file_id(file_id)
        .with_write_token(token)
        .with_task_partition_id(0)
        .with_file_slice(Some(base), &[])
        .build()
        .unwrap();
    handle.create_marker().await.unwrap();
    handle.write(&batch(city, rows)).await.unwrap();
    handle.close().await.unwrap().unwrap()
}

fn path(status: &WriteStatus) -> String {
    status.stat().path.clone().unwrap()
}

fn file_name(path: &str) -> &str {
    path.rsplit_once('/').unwrap().1
}

fn commit_metadata(dir: &Path, instant: &str) -> HoodieCommitMetadata {
    let completed = dir
        .join(".hoodie/timeline")
        .join(&completed_files(dir, instant)[0]);
    HoodieCommitMetadata::from_avro_bytes(&std::fs::read(completed).unwrap()).unwrap()
}

/// `(id, value)` of every row a fresh handle reads, sorted.
async fn rows(dir: &Path) -> Vec<(String, i64)> {
    let table = Table::new(dir.to_str().unwrap()).await.unwrap();
    let mut rows = Vec::new();
    for batch in table.read(&ReadOptions::new()).await.unwrap() {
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

fn completed_files(dir: &Path, instant: &str) -> Vec<String> {
    instant_files(&dir.join(".hoodie/timeline"), instant)
        .into_iter()
        .filter(|name| name.contains('_') && name.ends_with(".commit"))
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
        create_table(dir.path(), metadata).await;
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
        assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new(), "{ctx}");
        assert!(!table.heartbeats.runs_unscoped(&instant), "{ctx}");
        if finisher == "commit" {
            assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]), "{ctx}");
        }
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
    assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
    assert_eq!(completed_files(dir.path(), &instant).len(), 1);
    assert!(dir.path().join(&committed).exists());
    assert_eq!(rows(dir.path()).await, expected(&[("a", 1)]));
}

/// A commit that failed once its metadata table deltacommit was fenced and
/// its `files` log written completes on recommit, or is abandoned, with one
/// completed metadata table deltacommit and a readable table.
#[tokio::test]
async fn test_recommit_after_metadata_fence_completes_once() {
    recommit_after_failed_put(|path| {
        path.contains(".hoodie/metadata/.hoodie/timeline/") && path.ends_with(".deltacommit")
    })
    .await;
}

/// A commit that failed with its metadata table deltacommit only requested
/// completes on recommit, or is abandoned, with one completed metadata table
/// deltacommit.
#[tokio::test]
async fn test_recommit_after_partial_metadata_fence_completes_once() {
    recommit_after_failed_put(|path| {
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
    recommit_after_failed_put(|path| {
        !path.contains(".hoodie/metadata/")
            && path.contains(".hoodie/timeline/")
            && path.ends_with(".commit")
    })
    .await;
}

/// Fails the first put `fails` matches during a commit, then, from a reopened
/// table, recommits the instant, abandons it with no statuses, or rolls it
/// back.
async fn recommit_after_failed_put(fails: fn(&str) -> bool) {
    for mode in ["recommit", "abandon", "rollback"] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), true).await;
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
            PutFault::NotLanded,
            move |path| fails(path.as_ref()),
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
        assert!(!store.is_armed());
        assert_eq!(table.pending_commits().await.unwrap(), [instant.as_str()]);

        // A restart: the instant's heartbeat is left, still live.
        drop(table);
        assert_eq!(heartbeat_files(dir.path()), [instant.as_str()]);
        let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let ctx = format!("mode: {mode}");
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
                (expected(&[("a", 1), ("b", 2), ("c", 3), ("d", 4)]), 1)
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
        assert_eq!(
            heartbeat_files(dir.path()),
            Vec::<String>::new(),
            "{fault:?}"
        );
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
    assert!(!table.heartbeats.runs_unscoped("20260101000000000"));
    assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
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
    assert!(!table.heartbeats.runs_unscoped(&instant));
    assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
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

/// Operations that complete as a replacecommit are refused before the
/// instant is created.
#[tokio::test]
async fn test_start_commit_replace_operations_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
    let timeline = || {
        let mut names: Vec<_> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let before = timeline();
    for operation in [
        WriteOperationType::InsertOverwrite,
        WriteOperationType::InsertOverwriteTable,
        WriteOperationType::DeletePartition,
    ] {
        let error = table.start_commit(operation).await.unwrap_err();
        assert!(error.to_string().contains(operation.as_ref()), "{error}");
    }
    assert_eq!(timeline(), before);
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

/// A handle on `dir` as another process opens it: spelled as a file URL, it
/// shares neither the in-process lock nor the heartbeats of handles opened on
/// the bare path.
async fn other_process(dir: &Path) -> Table {
    Table::new(&format!("file://{}", dir.display()))
        .await
        .unwrap()
}

/// An instant keeps its heartbeat from before its requested file is stored
/// until it is committed or rolled back.
#[tokio::test]
async fn test_staged_heartbeat_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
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

/// While an instant is open, a write verb on another handle, or on the one
/// that started it, fails with `WriteConflict` and leaves the staged files;
/// the instant then commits.
#[tokio::test]
async fn test_staged_instant_survives_another_writer() {
    for metadata in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = create_table(dir.path(), metadata).await;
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
                matches!(&error, CoreError::WriteConflict(message) if message.contains(&instant)),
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
    create_table(dir.path(), false).await;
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
        matches!(&error, CoreError::WriteConflict(message) if message.contains("expired")),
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
        matches!(&error, CoreError::WriteConflict(message) if message.contains("expired")),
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
        let mut stopped = create_table(dir.path(), metadata).await;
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
            matches!(&error, CoreError::WriteConflict(message) if message.contains(&instant)),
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
            matches!(&error, CoreError::WriteConflict(message) if message.contains("still writing")),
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
    let mut table = create_table(dir.path(), false).await;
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
    let mut table = create_table(dir.path(), false).await;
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
        matches!(&error, CoreError::WriteConflict(message) if message.contains(&first)),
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
    let mut table = create_table(dir.path(), false).await;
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
        matches!(&error, CoreError::WriteConflict(message) if message.contains(&other_instant)),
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

/// A failed write found pending at the start, here another process's instant
/// whose heartbeat expired, is neither rolled back nor taken for another
/// writer: the start succeeds and leaves it for a write verb or a rollback.
#[tokio::test]
async fn test_start_commit_passes_over_a_failed_instant() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = create_table(dir.path(), false).await;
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
    let mut table = create_table(dir.path(), false).await;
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
            error.to_string().contains("pending rollback"),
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
