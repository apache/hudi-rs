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
//! Integration tests for reading Hudi tables.
//!
//! This module contains tests for snapshot and time-travel queries,
//! organized by table version (v6, v8+) and query type.

use std::path::Path;
use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, UnionArray,
};
use futures::StreamExt;
use futures::stream::BoxStream;
use hudi_core::config::read::HudiReadConfig;
use hudi_core::error::{CoreError, Result};
use hudi_core::table::{QueryType, ReadOptions, Table};
use hudi_core::timeline::EARLIEST_START_TIMESTAMP;
use hudi_test::{QuickstartTripsTable, SampleTable, TableFormat};

async fn collect_stream_batches(
    mut stream: BoxStream<'static, Result<RecordBatch>>,
) -> Result<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    while let Some(result) = stream.next().await {
        batches.push(result?);
    }
    Ok(batches)
}

/// Without `_hoodie_commit_time` nothing tells which rows of a rewritten file a
/// commit changed, so every incremental entry point refuses a table that does not
/// populate meta fields, while a snapshot read of it stays supported.
async fn assert_incremental_refused_without_meta_fields(table: SampleTable) -> Result<()> {
    fn assert_refused(result: Result<()>, entry_point: &str, url: &url::Url) {
        match result {
            Err(CoreError::Unsupported(msg)) => assert!(
                msg.contains("hoodie.populate.meta.fields"),
                "{entry_point} on {url}: the error must name the config: {msg}"
            ),
            Err(e) => panic!("{entry_point} on {url}: expected Unsupported, got {e:?}"),
            Ok(()) => panic!("{entry_point} on {url}: an incremental query must be refused"),
        }
    }
    for base_url in table.urls() {
        let hudi_table = Table::new(base_url.path()).await?;
        let options = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp(EARLIEST_START_TIMESTAMP);

        assert_refused(
            hudi_table.read(&options).await.map(|_| ()),
            "read",
            &base_url,
        );
        assert_refused(
            hudi_table.read_stream(&options).await.map(|_| ()),
            "read_stream",
            &base_url,
        );
        assert_refused(
            hudi_table.get_file_slices(&options).await.map(|_| ()),
            "get_file_slices",
            &base_url,
        );
        assert_refused(
            hudi_table
                .create_file_group_reader_with_options(
                    Some(&options),
                    std::iter::empty::<(&str, &str)>(),
                )
                .await
                .map(|_| ()),
            "create_file_group_reader_with_options",
            &base_url,
        );

        let snapshot = hudi_table.read(&ReadOptions::new()).await?;
        assert!(
            snapshot.iter().map(|b| b.num_rows()).sum::<usize>() > 0,
            "a snapshot read of {base_url} must still return rows"
        );
    }
    Ok(())
}

fn sample_rows(records: &[RecordBatch]) -> Result<Vec<(i32, String, bool)>> {
    if records.is_empty() {
        return Ok(Vec::new());
    }
    let schema = records[0].schema();
    let batch = concat_batches(&schema, records)?;
    Ok(SampleTable::sample_data_order_by_id(&batch)
        .into_iter()
        .map(|(id, name, is_active)| (id, name.to_string(), is_active))
        .collect())
}

fn txn_rows(records: &[RecordBatch]) -> Vec<(String, String, i64)> {
    let mut rows = Vec::new();
    for record_batch in records {
        let txn_ids = record_batch
            .column_by_name("txn_id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let txn_types = record_batch
            .column_by_name("txn_type")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let txn_timestamps = record_batch
            .column_by_name("txn_ts")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        for row_idx in 0..record_batch.num_rows() {
            rows.push((
                txn_ids.value(row_idx).to_string(),
                txn_types.value(row_idx).to_string(),
                txn_timestamps.value(row_idx),
            ));
        }
    }
    rows.sort_unstable();
    rows
}

fn assert_batch_size_respected(
    batches: &[RecordBatch],
    batch_size: usize,
    expected_rows: usize,
    context: &str,
) {
    assert!(
        !batches.is_empty(),
        "{context}: expected at least one batch"
    );
    assert!(
        batches.iter().all(|batch| batch.num_rows() <= batch_size),
        "{context}: each batch must have at most {batch_size} rows, got {:?}",
        batches
            .iter()
            .map(RecordBatch::num_rows)
            .collect::<Vec<_>>()
    );
    if expected_rows > batch_size {
        assert!(
            batches.len() > 1,
            "{context}: batch_size={batch_size} should split {expected_rows} rows"
        );
    }
    let total_rows: usize = batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(total_rows, expected_rows, "{context}: total rows");
}

fn sorted_uuid_fares(batches: &[RecordBatch]) -> Vec<(String, String)> {
    let mut rows = Vec::new();
    for batch in batches {
        let uuids = arrow::compute::cast(
            batch.column_by_name("uuid").unwrap(),
            &arrow_schema::DataType::Utf8,
        )
        .unwrap();
        let fares = arrow::compute::cast(
            batch.column_by_name("fare").unwrap(),
            &arrow_schema::DataType::Utf8,
        )
        .unwrap();
        let uuids = uuids.as_any().downcast_ref::<StringArray>().unwrap();
        let fares = fares.as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..batch.num_rows() {
            rows.push((uuids.value(i).to_string(), fares.value(i).to_string()));
        }
    }
    rows.sort();
    rows
}

/// Versions number the completed commits oldest first, the compaction among
/// them, and a read as of a version reads what a read as of its requested
/// time does.
#[tokio::test]
async fn history_versions_read_as_their_requested_times() -> Result<()> {
    let table = Table::new(&QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro()).await?;
    let history = table.get_history(None).await?;
    let count = history.len();
    let versions: Vec<Option<usize>> = history.iter().map(|entry| entry.version).collect();
    assert_eq!(versions, (0..count).rev().map(Some).collect::<Vec<_>>());
    assert!(
        history
            .windows(2)
            .all(|w| w[0].requested_time > w[1].requested_time)
    );
    assert!(
        history
            .iter()
            .any(|entry| entry.action == "commit"
                && entry.operation_type.as_deref() == Some("COMPACT")),
        "{history:?}"
    );
    assert!(history.iter().all(|entry| entry.completion_time.is_some()));
    assert_eq!(table.get_history(Some(2)).await?, history[..2]);

    for entry in &history {
        let version = entry.version.unwrap();
        let by_version = table
            .read(&ReadOptions::new().with_as_of_version(version))
            .await?;
        let by_time = table
            .read(&ReadOptions::new().with_as_of_timestamp(&entry.requested_time))
            .await?;
        assert_eq!(
            sorted_uuid_fares(&by_version),
            sorted_uuid_fares(&by_time),
            "{version}"
        );
    }

    let err = table
        .read(&ReadOptions::new().with_as_of_version(count))
        .await
        .unwrap_err();
    assert!(matches!(err, CoreError::InvalidValue(_)), "{err}");

    // The version a read plans at is not a caller's option.
    let with_key = ReadOptions::new().with_hudi_option("hoodie.internal.read.as.of.version", "0");
    assert_eq!(
        sorted_uuid_fares(&table.read(&with_key).await?),
        sorted_uuid_fares(&table.read(&ReadOptions::new()).await?)
    );
    Ok(())
}

/// `(_hoodie_record_key, _hoodie_commit_time)` of every row, sorted.
fn sorted_keys_and_commit_times(batches: &[RecordBatch]) -> Vec<(String, String)> {
    let column = |batch: &RecordBatch, name: &str| {
        let array = arrow::compute::cast(
            batch.column_by_name(name).unwrap(),
            &arrow_schema::DataType::Utf8,
        )
        .unwrap();
        array
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone()
    };
    let mut rows = Vec::new();
    for batch in batches {
        let keys = column(batch, "_hoodie_record_key");
        let commit_times = column(batch, "_hoodie_commit_time");
        for i in 0..batch.num_rows() {
            rows.push((keys.value(i).to_string(), commit_times.value(i).to_string()));
        }
    }
    rows.sort();
    rows
}

/// On timeline layout 1 (table version 6) versions follow requested time up to
/// the earliest pending instant, and a version reads what its requested time
/// reads. Versions from the pending instant on carry none and are refused.
#[tokio::test]
async fn v6_versions_follow_requested_time_up_to_a_pending_instant() -> Result<()> {
    let path = SampleTable::V6Nonpartitioned.path_to_cow_fresh();
    let table = Table::new(&path).await?;
    let history = table.get_history(None).await?;
    let count = history.len();
    assert!(count >= 2, "{history:?}");
    let versions: Vec<Option<usize>> = history.iter().map(|entry| entry.version).collect();
    assert_eq!(versions, (0..count).rev().map(Some).collect::<Vec<_>>());
    assert!(history.iter().all(|entry| entry.completion_time.is_none()));
    for entry in &history {
        let by_version = table
            .read(&ReadOptions::new().with_as_of_version(entry.version.unwrap()))
            .await?;
        let by_time = table
            .read(&ReadOptions::new().with_as_of_timestamp(&entry.requested_time))
            .await?;
        assert!(!by_version.is_empty());
        assert_eq!(
            sorted_keys_and_commit_times(&by_version),
            sorted_keys_and_commit_times(&by_time)
        );
    }

    // A commit requested between the first two and still pending.
    let first = &history[count - 1].requested_time;
    let pending = (first.parse::<u64>().unwrap() + 1).to_string();
    assert!(pending.as_str() < history[count - 2].requested_time.as_str());
    std::fs::write(
        std::path::Path::new(&path).join(format!(".hoodie/{pending}.commit.requested")),
        b"",
    )
    .unwrap();
    let table = Table::new(&path).await?;
    let versions: Vec<Option<usize>> = table
        .get_history(None)
        .await?
        .iter()
        .map(|entry| entry.version)
        .collect();
    let mut expected = vec![None; count - 1];
    expected.push(Some(0));
    assert_eq!(versions, expected);
    table
        .read(&ReadOptions::new().with_as_of_version(0))
        .await?;
    let err = table
        .read(&ReadOptions::new().with_as_of_version(1))
        .await
        .unwrap_err();
    assert!(
        matches!(err, CoreError::Unsupported(_)) && err.to_string().contains(&pending),
        "{err}"
    );
    Ok(())
}

/// Java archives a version-6 table's commits into `.commits_.archive.*` logs
/// under `.hoodie/{hoodie.archivelog.folder}`; once one exists, versions are
/// not counted and a version read is refused.
#[tokio::test]
async fn v6_archived_commits_leave_versions_uncounted() -> Result<()> {
    let path = SampleTable::V6Nonpartitioned.path_to_cow_fresh();
    let archive = std::path::Path::new(&path).join(".hoodie/archived");
    std::fs::create_dir_all(&archive).unwrap();
    std::fs::write(archive.join(".commits_.archive.1_1-0-1"), b"").unwrap();

    let table = Table::new(&path).await?;
    let history = table.get_history(None).await?;
    assert!(!history.is_empty());
    assert!(
        history.iter().all(|entry| entry.version.is_none()),
        "{history:?}"
    );
    let err = table
        .read(&ReadOptions::new().with_as_of_version(0))
        .await
        .unwrap_err();
    assert!(
        matches!(err, CoreError::Unsupported(_)) && err.to_string().contains("archived commits"),
        "{err}"
    );
    Ok(())
}

/// Java creates a version-9 table's `.hoodie/timeline/history` with the table,
/// and an object store can list the folder's marker object as a file named
/// `history`. Only LSM timeline files mean commits were archived, so versions
/// stay counted and read.
#[tokio::test]
async fn v9_history_folder_without_lsm_files_leaves_versions_counted() -> Result<()> {
    let path = SampleTable::V9TxnsSimpleOverwrite.path_to_cow_fresh();
    let history_dir = std::path::Path::new(&path).join(".hoodie/timeline/history");
    std::fs::create_dir_all(&history_dir).unwrap();
    std::fs::write(history_dir.join("history"), b"").unwrap();

    let table = Table::new(&path).await?;
    let history = table.get_history(None).await?;
    let versions: Vec<Option<usize>> = history.iter().map(|entry| entry.version).collect();
    assert_eq!(versions, vec![Some(2), Some(1), Some(0)]);
    for entry in &history {
        let by_version = table
            .read(&ReadOptions::new().with_as_of_version(entry.version.unwrap()))
            .await?;
        let by_time = table
            .read(&ReadOptions::new().with_as_of_timestamp(&entry.requested_time))
            .await?;
        assert!(!by_version.is_empty());
        assert_eq!(
            sorted_keys_and_commit_times(&by_version),
            sorted_keys_and_commit_times(&by_time)
        );
    }
    Ok(())
}

/// The `id` column of every row, sorted.
fn sorted_ids(batches: &[RecordBatch]) -> Vec<String> {
    let mut ids: Vec<String> = batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            ids.iter()
                .map(|id| id.unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort();
    ids
}

/// Two commits that completed in the same millisecond take consecutive
/// versions in requested order, and the earlier of those versions leaves the
/// later commit out even though both completed at its completion time.
#[tokio::test]
async fn versions_sharing_a_completion_time_read_apart() -> Result<()> {
    use hudi_core::config::table::TableTypeValue;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut table = Table::create(path)
        .with_table_name("t")
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_metadata_table_enabled(false)
        // One file group per append, so no commit rewrites another's rows.
        .with_option("hoodie.parquet.small.file.limit", "0")
        .create()
        .await?;
    let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
        "id",
        arrow_schema::DataType::Utf8,
        false,
    )]));
    for id in ["a", "b", "c"] {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![std::sync::Arc::new(StringArray::from(vec![id]))],
        )
        .unwrap();
        table.append([batch]).await?;
    }

    // `(requested, completion)` of each commit, in requested order. Complete
    // the third at its requested time, and the first two together after it.
    let timeline = dir.path().join(".hoodie/timeline");
    let mut completed: Vec<(String, String)> = std::fs::read_dir(&timeline)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .filter_map(|name| {
            let (times, action) = name.split_once('.')?;
            let (requested, completion) = times.split_once('_')?;
            (action == "commit").then(|| (requested.to_string(), completion.to_string()))
        })
        .collect();
    completed.sort();
    assert_eq!(completed.len(), 3, "{completed:?}");
    let shared = completed[2].1.clone();
    let renamed = [
        (&completed[0], shared.clone()),
        (&completed[1], shared),
        (&completed[2], completed[2].0.clone()),
    ];
    for ((requested, completion), new_completion) in renamed {
        std::fs::rename(
            timeline.join(format!("{requested}_{completion}.commit")),
            timeline.join(format!("{requested}_{new_completion}.commit")),
        )
        .unwrap();
    }

    let table = Table::new(path).await?;
    let history: Vec<(Option<usize>, String)> = table
        .get_history(None)
        .await?
        .into_iter()
        .map(|entry| (entry.version, entry.requested_time))
        .collect();
    assert_eq!(
        history,
        vec![
            (Some(2), completed[1].0.clone()),
            (Some(1), completed[0].0.clone()),
            (Some(0), completed[2].0.clone()),
        ]
    );
    for (version, expected) in [
        (0, vec!["c"]),
        (1, vec!["a", "c"]),
        (2, vec!["a", "b", "c"]),
    ] {
        let options = ReadOptions::new().with_as_of_version(version);
        let file_ids = |slices: Vec<hudi_core::file_group::file_slice::FileSlice>| {
            let mut ids: Vec<String> = slices.iter().map(|s| s.file_id().to_string()).collect();
            ids.sort();
            ids
        };
        let streamed: Vec<_> =
            futures::TryStreamExt::try_collect(table.get_file_slices_stream(&options).await?)
                .await?;
        let streamed = file_ids(streamed);
        assert_eq!(streamed, file_ids(table.get_file_slices(&options).await?));
        assert_eq!(streamed.len(), expected.len(), "version {version}");
        let batches = table.read(&options).await?;
        assert_eq!(sorted_ids(&batches), expected, "version {version}");
    }
    Ok(())
}

/// On timeline layout 2 a replacecommit requested before a commit and
/// completing after it takes the later version: the commit's version still
/// reads the file groups the replacecommit replaces, and the replacecommit's
/// version reads its own rows and the commit's, whose file group it did not
/// replace.
#[tokio::test]
async fn a_replacecommit_completing_after_a_later_commit_takes_the_next_version() -> Result<()> {
    use arrow_schema::{DataType, Field, Schema};
    use hudi_core::config::table::TableTypeValue;
    use std::sync::Arc;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut table = Table::create(path)
        .with_table_name("t")
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_metadata_table_enabled(false)
        .create()
        .await?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
    ]));
    let rows = |rows: &[(&str, &str)]| {
        let (ids, cities): (Vec<&str>, Vec<&str>) = rows.iter().copied().unzip();
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(ids)),
                Arc::new(StringArray::from(cities)),
            ],
        )
        .unwrap()
    };
    table.append([rows(&[("a", "sf"), ("b", "nyc")])]).await?;
    let replace = table.overwrite([rows(&[("x", "sf")])]).await?;
    let later = table.append([rows(&[("c", "la")])]).await?;
    let (replace_requested, replace_completed) = (
        replace.requested_time.unwrap(),
        replace.completion_time.unwrap(),
    );
    let (later_requested, later_completed) = (
        later.requested_time.unwrap(),
        later.completion_time.unwrap(),
    );

    // Complete the later commit at its requested time, and the replacecommit
    // after it.
    let timeline = dir.path().join(".hoodie/timeline");
    std::fs::rename(
        timeline.join(format!("{later_requested}_{later_completed}.commit")),
        timeline.join(format!("{later_requested}_{later_requested}.commit")),
    )
    .unwrap();
    std::fs::rename(
        timeline.join(format!(
            "{replace_requested}_{replace_completed}.replacecommit"
        )),
        timeline.join(format!(
            "{replace_requested}_{later_completed}.replacecommit"
        )),
    )
    .unwrap();

    let table = Table::new(path).await?;
    let history = table.get_history(None).await?;
    let entries: Vec<(Option<usize>, &str, &str, u64)> = history
        .iter()
        .map(|entry| {
            (
                entry.version,
                entry.requested_time.as_str(),
                entry.action.as_str(),
                entry.file_groups_replaced,
            )
        })
        .collect();
    assert_eq!(
        entries[..2],
        [
            (Some(2), replace_requested.as_str(), "replacecommit", 2),
            (Some(1), later_requested.as_str(), "commit", 0),
        ]
    );
    for (version, expected) in [
        (0, vec!["a", "b"]),
        (1, vec!["a", "b", "c"]),
        (2, vec!["c", "x"]),
    ] {
        let batches = table
            .read(&ReadOptions::new().with_as_of_version(version))
            .await?;
        assert_eq!(sorted_ids(&batches), expected, "version {version}");
    }
    Ok(())
}

/// A path without `.hoodie/hoodie.properties` holds no table; that is told
/// apart from other storage errors so callers can create the table instead.
#[tokio::test]
async fn open_without_table_properties_is_table_not_found() {
    let dir = tempfile::tempdir().unwrap();
    for path in [dir.path().join("missing"), dir.path().to_path_buf()] {
        let err = Table::new(path.to_str().unwrap()).await.unwrap_err();
        assert!(
            matches!(err, CoreError::TableNotFound(_)) && err.to_string().contains("no Hudi table"),
            "{err}"
        );
    }
}

/// A table whose `hoodie.properties` is missing while its backup is present is
/// mid table-config update, so it is not reported as a missing table.
#[tokio::test]
async fn open_with_only_table_properties_backup_is_not_table_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("t");
    Table::create(base.to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let hoodie = base.join(".hoodie");
    std::fs::rename(
        hoodie.join("hoodie.properties"),
        hoodie.join("hoodie.properties.backup"),
    )
    .unwrap();
    let err = Table::new(base.to_str().unwrap()).await.unwrap_err();
    assert!(
        matches!(err, CoreError::Storage(_)) && err.to_string().contains("hoodie.properties"),
        "{err}"
    );
}

/// The data table exists when its metadata table lacks `hoodie.properties`, so
/// opening the metadata table does not report a missing table.
#[tokio::test]
async fn open_missing_metadata_table_is_not_table_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().join("t");
    let uri = base.to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let ids = std::sync::Arc::new(StringArray::from(vec!["a"]));
    table
        .append([RecordBatch::try_from_iter([("id", ids as _)]).unwrap()])
        .await
        .unwrap();
    std::fs::remove_file(base.join(".hoodie/metadata/.hoodie/hoodie.properties")).unwrap();
    let err = Table::new(uri)
        .await
        .unwrap()
        .new_metadata_table()
        .await
        .unwrap_err();
    assert!(
        matches!(err, CoreError::MetadataTable(_)) && err.to_string().contains(".hoodie/metadata"),
        "{err}"
    );
}

/// A metadata table opened by mistake, whose commits record no schema, fails with an error
/// naming the table to open instead. The original error is kept, also for a corrupt commit.
#[tokio::test]
async fn read_metadata_table_without_schema_names_the_data_table() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let ids = std::sync::Arc::new(StringArray::from(vec!["a"]));
    table
        .append([RecordBatch::try_from_iter([("id", ids as _)]).unwrap()])
        .await
        .unwrap();

    let data_url = table.base_url();
    let data_url = data_url.as_str().trim_end_matches('/');
    let hint = format!(
        "; {data_url}/.hoodie/metadata is the metadata table of the table at {data_url}; \
         open {data_url} to read the table"
    );
    let metadata_table = Table::new(&format!("{uri}/.hoodie/metadata"))
        .await
        .unwrap();
    let options = ReadOptions::new();
    for err in [
        metadata_table.get_schema().await.unwrap_err(),
        metadata_table.get_schema_in_avro_str().await.unwrap_err(),
        metadata_table.get_file_slices(&options).await.unwrap_err(),
        metadata_table.read(&options).await.unwrap_err(),
    ] {
        let err = err.to_string();
        assert!(err.contains(&hint), "{err}");
    }

    let timeline_dir = dir.path().join(".hoodie/metadata/.hoodie/timeline");
    let newest_commit = std::fs::read_dir(timeline_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "deltacommit"))
        .max()
        .unwrap();
    std::fs::write(newest_commit, "garbage").unwrap();
    let metadata_table = Table::new(&format!("{uri}/.hoodie/metadata"))
        .await
        .unwrap();
    for err in [
        metadata_table.get_schema().await.unwrap_err(),
        metadata_table.get_schema_in_avro_str().await.unwrap_err(),
    ] {
        let err = err.to_string();
        assert!(err.contains("Failed to create Avro reader"), "{err}");
        assert!(err.contains(&hint), "{err}");
    }
}

/// A metadata table opened as a table, here one written by Spark whose commits record a schema,
/// refuses to be planned or read, with an error naming the data table and the metadata read on
/// it. Without its partition field the read returned no rows; with it, the read failed on the
/// HFile log blocks.
#[tokio::test]
async fn read_metadata_table_directly_names_the_data_table() -> Result<()> {
    let data_path = SampleTable::V9TxnsNonpartMeta.path_to_mor_avro();
    let data_table = Table::new(&data_path).await?;
    let data_url = data_table.base_url();
    let data_url = data_url.as_str().trim_end_matches('/');
    let hint = format!(
        "; {data_url}/.hoodie/metadata is the metadata table of the table at {data_url}; \
         open {data_url} to read the table"
    );
    let metadata_path = format!("{data_path}/.hoodie/metadata");
    let options = ReadOptions::new();
    for table_options in [vec![], vec![("hoodie.table.partition.fields", "partition")]] {
        let metadata_table = Table::new_with_options(&metadata_path, table_options.clone()).await?;
        for (entry_point, result) in [
            (
                "get_file_slices",
                metadata_table.get_file_slices(&options).await.map(|_| ()),
            ),
            (
                "get_file_slices_stream",
                metadata_table
                    .get_file_slices_stream(&options)
                    .await
                    .map(|_| ()),
            ),
            ("read", metadata_table.read(&options).await.map(|_| ())),
            (
                "read_stream",
                metadata_table.read_stream(&options).await.map(|_| ()),
            ),
            (
                "create_file_group_reader_with_options",
                metadata_table
                    .create_file_group_reader_with_options(
                        None,
                        hudi_core::config::util::empty_options(),
                    )
                    .await
                    .map(|_| ()),
            ),
        ] {
            let Err(err) = result else {
                panic!("{entry_point} with {table_options:?} must refuse a metadata table");
            };
            let message = err.to_string();
            assert!(
                matches!(err, CoreError::MetadataTable(_))
                    && message.contains("read_metadata_table_partition_arrow")
                    && message.contains(&hint),
                "{entry_point} with {table_options:?}: {message}"
            );
        }
    }

    let files = data_table
        .read_metadata_table_partition_arrow("files", &[])
        .await?;
    assert!(files.num_rows() > 0);
    Ok(())
}

/// `(id, city, fare)` rows of a [`SampleTable::V9UpgradedFrom015`] table, by id.
async fn upgraded_rows(path: &str, options: &ReadOptions) -> Result<Vec<(String, String, f64)>> {
    let mut rows = Vec::new();
    for batch in Table::new(path).await?.read(options).await? {
        let text = |name: &str| {
            let column = batch.column_by_name(name).unwrap();
            column.as_string::<i32>().clone()
        };
        let (ids, cities) = (text("id"), text("city"));
        let fares = batch.column_by_name("fare").unwrap();
        let fares = fares.as_primitive::<arrow::datatypes::Float64Type>();
        for i in 0..batch.num_rows() {
            rows.push((
                ids.value(i).to_string(),
                cities.value(i).to_string(),
                fares.value(i),
            ));
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(rows)
}

fn upgraded_row(id: &str, city: &str, fare: f64) -> (String, String, f64) {
    (id.to_string(), city.to_string(), fare)
}

/// A table Hudi 0.15 wrote and 1.1.1 upgraded has metadata base files without the
/// `isTightBound` field, which can't be null, next to log files that have it.
#[tokio::test]
async fn test_read_table_upgraded_from_0_15() -> Result<()> {
    let cow = SampleTable::V9UpgradedFrom015.path_to_cow();
    let mor = SampleTable::V9UpgradedFrom015.path_to_mor_avro();
    let (nyc, sf) = (
        upgraded_row("2", "nyc", 20.0),
        upgraded_row("3", "sf", 30.0),
    );
    assert_eq!(
        upgraded_rows(&cow, &ReadOptions::new()).await?,
        [upgraded_row("1", "sf", 11.0), nyc.clone(), sf.clone()]
    );
    assert_eq!(
        upgraded_rows(&mor, &ReadOptions::new()).await?,
        [
            upgraded_row("1", "sf", 10.0),
            nyc.clone(),
            sf,
            upgraded_row("4", "la", 40.0)
        ]
    );
    // The record index leaves one file of the two. Column stats can't: the file
    // in `sf` holds keys 1 and 3.
    let by_key = ReadOptions::new().with_filters([("id", "=", "2")])?;
    let table = Table::new(&cow).await?;
    assert_eq!(table.get_file_slices(&ReadOptions::new()).await?.len(), 2);
    let slices = table.get_file_slices(&by_key).await?;
    let partitions: Vec<_> = slices.iter().map(|s| s.partition_path.as_str()).collect();
    assert_eq!(partitions, ["nyc"]);
    assert_eq!(upgraded_rows(&cow, &by_key).await?, [nyc]);
    Ok(())
}

/// Metadata reads of the same tables. The upgrade compacted their metadata tables
/// into base files that keep the 0.15 record schema. The index shards of keys 1 and
/// 2 have only those; the shard of key 3 and the `files` partition also have a log
/// file with the 1.1.1 schema.
#[tokio::test]
async fn test_read_metadata_partitions_upgraded_from_0_15() -> Result<()> {
    let mor = Table::new(&SampleTable::V9UpgradedFrom015.path_to_mor_avro()).await?;
    let files = mor.read_metadata_table_files_partition_arrow(&[]).await?;
    assert_eq!(files.num_rows(), 4, "three partitions and their list");
    let current = Table::new(&SampleTable::V9TxnsNonpartMeta.path_to_cow()).await?;
    let current = current
        .read_metadata_table_files_partition_arrow(&[])
        .await?;
    assert_eq!(files.schema(), current.schema());
    // The marker of a field's default stays inside the reader.
    let assert_unmarked = |batch: &RecordBatch| {
        let schema = format!("{:?}", batch.schema());
        assert!(!schema.contains("__hudi_internal"), "{schema}");
    };
    assert_unmarked(&files);

    let cow = Table::new(&SampleTable::V9UpgradedFrom015.path_to_cow()).await?;
    let files = cow.read_metadata_table_files_partition_arrow(&[]).await?;
    assert_eq!(files.num_rows(), 3, "two partitions and their list");
    for (key, found) in [("1", 1), ("2", 1), ("3", 1), ("no-such-key", 0)] {
        let entries = cow
            .read_metadata_table_partition_arrow("record_index", &[key])
            .await?;
        assert_eq!(entries.num_rows(), found, "{key}");
        assert_unmarked(&entries);
    }

    // `fare` of the only file in `nyc`, which 0.15 wrote.
    let batch = cow
        .read_metadata_table_partition_arrow("column_stats", &[])
        .await?;
    assert_unmarked(&batch);
    let stats = batch.column_by_name("ColumnStatsMetadata").unwrap();
    let stats = stats.as_struct();
    let text = |name: &str| stats.column_by_name(name).unwrap().as_string::<i32>();
    let nyc_file = cow
        .get_file_slices(&ReadOptions::new().with_filters([("city", "=", "nyc")])?)
        .await?
        .remove(0)
        .base_file_relative_path()?
        .unwrap();
    let row = (0..stats.len())
        .find(|&i| {
            nyc_file.ends_with(text("fileName").value(i)) && text("columnName").value(i) == "fare"
        })
        .expect("the stats of a file 0.15 wrote");
    let bound = |name: &str| {
        let union = stats.column_by_name(name).unwrap();
        let value = union
            .as_any()
            .downcast_ref::<UnionArray>()
            .unwrap()
            .value(row);
        let value = value.as_struct().column(0).clone();
        value
            .as_primitive::<arrow::datatypes::Float64Type>()
            .value(0)
    };
    assert_eq!((bound("minValue"), bound("maxValue")), (20.0, 20.0));
    let tight = stats.column_by_name("isTightBound").unwrap();
    assert_eq!(tight.null_count(), 0);
    assert!(
        !tight.as_boolean().value(row),
        "filled with the Avro default"
    );
    Ok(())
}

/// Writes work on these tables too. Compaction of their metadata table is due after
/// each one and is skipped, as it does not convert the 0.15 schema.
#[tokio::test]
async fn test_write_table_upgraded_from_0_15() -> Result<()> {
    for path in [
        SampleTable::V9UpgradedFrom015.path_to_cow_fresh(),
        SampleTable::V9UpgradedFrom015.path_to_mor_avro_fresh(),
    ] {
        let mut expected = upgraded_rows(&path, &ReadOptions::new()).await?;
        // The metadata table's instant files that end in `suffix`.
        let instants = |suffix: &str| {
            let timeline = Path::new(&path).join(".hoodie/metadata/.hoodie/timeline");
            let names = std::fs::read_dir(timeline).unwrap();
            names
                .filter(|name| {
                    let name = name.as_ref().unwrap().file_name().into_string().unwrap();
                    name.ends_with(suffix)
                })
                .count()
        };
        let before = (instants(".deltacommit"), instants(".compaction.requested"));
        // A metadata table compaction is due after every commit.
        let compact = [("hoodie.metadata.compact.max.delta.commits", "1")];
        let mut table = Table::new_with_options(&path, compact).await?;
        for round in 0..3 {
            let fare = 100.0 + f64::from(round);
            let batch = RecordBatch::try_from_iter([
                (
                    "id",
                    Arc::new(StringArray::from(vec!["1", "9"])) as ArrayRef,
                ),
                ("city", Arc::new(StringArray::from(vec!["sf", "sf"]))),
                ("ts", Arc::new(Int64Array::from(vec![10, 10]))),
                ("fare", Arc::new(Float64Array::from(vec![fare, fare]))),
            ])
            .unwrap();
            table.upsert([batch]).await?;
            expected.retain(|row| row.0 != "1" && row.0 != "9");
            expected.insert(0, upgraded_row("1", "sf", fare));
            expected.push(upgraded_row("9", "sf", fare));
            assert_eq!(upgraded_rows(&path, &ReadOptions::new()).await?, expected);
        }
        let after = (instants(".deltacommit"), instants(".compaction.requested"));
        assert_eq!(after, (before.0 + 3, before.1), "{path}");
    }
    Ok(())
}

/// Test helper module for v6 tables (pre-1.0 spec)
mod v6_tables {
    use super::*;

    mod snapshot_queries {
        use super::*;

        #[tokio::test]
        async fn test_empty_table() -> Result<()> {
            for base_url in SampleTable::V6Empty.urls() {
                let hudi_table = Table::new(base_url.path()).await?;
                let records = hudi_table.read(&ReadOptions::new()).await?;
                assert!(records.is_empty());
            }
            Ok(())
        }

        #[tokio::test]
        async fn test_non_partitioned() -> Result<()> {
            for base_url in SampleTable::V6Nonpartitioned.urls() {
                let hudi_table = Table::new(base_url.path()).await?;
                let records = hudi_table.read(&ReadOptions::new()).await?;
                let schema = &records[0].schema();
                let records = concat_batches(schema, &records)?;

                let sample_data = SampleTable::sample_data_order_by_id(&records);
                assert_eq!(
                    sample_data,
                    vec![
                        (1, "Alice", false),
                        (2, "Bob", false),
                        (3, "Carol", true),
                        (4, "Diana", true),
                    ]
                );
            }
            Ok(())
        }

        #[tokio::test]
        async fn test_non_partitioned_read_optimized() -> Result<()> {
            let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
            let hudi_table = Table::new(base_url.path()).await?;
            let commit_timestamps = hudi_table
                .timeline
                .completed_commits
                .iter()
                .map(|i| i.requested_time.as_str())
                .collect::<Vec<_>>();
            let latest_commit = commit_timestamps.last().unwrap();
            let records = hudi_table
                .read(
                    &ReadOptions::new()
                        .with_as_of_timestamp(latest_commit)
                        .with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true"),
                )
                .await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;

            let sample_data = SampleTable::sample_data_order_by_id(&records);
            assert_eq!(
                sample_data,
                vec![
                    (1, "Alice", true), // this was updated to false in a log file and not to be read out
                    (2, "Bob", false),
                    (3, "Carol", true),
                    (4, "Diana", true), // this was inserted in a base file and should be read out
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_read_optimized_file_slices_have_no_log_files() -> Result<()> {
            let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
            let hudi_table = Table::new(base_url.path()).await?;
            let ro_opts = ReadOptions::new()
                .with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true");
            let file_slices = hudi_table.get_file_slices(&ro_opts).await?;
            assert!(!file_slices.is_empty());
            for fs in &file_slices {
                assert!(
                    fs.log_files.is_empty(),
                    "RO mode should strip log files from file slices"
                );
            }
            Ok(())
        }

        #[tokio::test]
        async fn test_read_optimized_via_read_options() -> Result<()> {
            let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
            let hudi_table = Table::new(base_url.path()).await?;
            let ro_options = ReadOptions::new()
                .with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true");
            let file_slices = hudi_table.get_file_slices(&ro_options).await?;
            assert!(!file_slices.is_empty());
            for fs in &file_slices {
                assert!(
                    fs.log_files.is_empty(),
                    "RO via ReadOptions should strip log files"
                );
            }

            let default_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
            assert!(
                default_slices.iter().any(|fs| fs.has_log_file()),
                "Without RO, MOR slices should have log files"
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_non_partitioned_rollback() -> Result<()> {
            let base_url = SampleTable::V6NonpartitionedRollback.url_to_mor_parquet();
            let hudi_table = Table::new(base_url.path()).await?;
            let records = hudi_table.read(&ReadOptions::new()).await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;

            let sample_data = SampleTable::sample_data_order_by_id(&records);
            assert_eq!(
                sample_data,
                vec![
                    (1, "Alice", true), // this was updated to false then rolled back to true
                    (2, "Bob", true),   // this was updated to true after rollback
                    (3, "Carol", true),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_complex_keygen_hive_style_with_filters() -> Result<()> {
            for base_url in SampleTable::V6ComplexkeygenHivestyle.urls() {
                let hudi_table = Table::new(base_url.path()).await?;

                let filters = vec![
                    ("byteField", ">=", "10"),
                    ("byteField", "<", "20"),
                    ("shortField", "!=", "100"),
                ];
                let records = hudi_table
                    .read(&ReadOptions::new().with_filters(filters)?)
                    .await?;
                let schema = &records[0].schema();
                let records = concat_batches(schema, &records)?;

                let sample_data = SampleTable::sample_data_order_by_id(&records);
                assert_eq!(sample_data, vec![(1, "Alice", false), (3, "Carol", true),]);
            }
            Ok(())
        }

        #[tokio::test]
        async fn test_partition_filter_reduces_file_slices() -> Result<()> {
            let base_url = SampleTable::V6SimplekeygenNonhivestyle.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;

            let all_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
            let filtered_options = ReadOptions::new().with_filters([("byteField", "=", "10")])?;
            let filtered_slices = hudi_table.get_file_slices(&filtered_options).await?;

            assert!(
                filtered_slices.len() < all_slices.len(),
                "partition filter must reduce file slices: {} filtered vs {} unfiltered",
                filtered_slices.len(),
                all_slices.len()
            );

            let records = hudi_table.read(&filtered_options).await?;
            let schema = records[0].schema();
            let records = concat_batches(&schema, &records)?;
            let sample_data = SampleTable::sample_data_order_by_id(&records);
            assert_eq!(sample_data, vec![(1, "Alice", false), (3, "Carol", true)]);
            Ok(())
        }

        #[tokio::test]
        async fn test_simple_keygen_hivestyle_no_metafields() -> Result<()> {
            for base_url in SampleTable::V6SimplekeygenHivestyleNoMetafields.urls() {
                let hudi_table = Table::new(base_url.path()).await?;
                let records = hudi_table.read(&ReadOptions::new()).await?;
                let schema = &records[0].schema();
                let records = concat_batches(schema, &records)?;

                let sample_data = SampleTable::sample_data_order_by_id(&records);
                assert_eq!(
                    sample_data,
                    vec![
                        (1, "Alice", false),
                        (2, "Bob", false),
                        (3, "Carol", true),
                        (4, "Diana", true),
                    ]
                )
            }
            Ok(())
        }
    }

    mod time_travel_queries {
        use super::*;

        #[tokio::test]
        async fn test_simple_keygen_nonhivestyle_time_travel() -> Result<()> {
            for base_url in SampleTable::V6SimplekeygenNonhivestyle.urls() {
                let hudi_table = Table::new(base_url.path()).await?;
                let commit_timestamps = hudi_table
                    .timeline
                    .completed_commits
                    .iter()
                    .map(|i| i.requested_time.as_str())
                    .collect::<Vec<_>>();
                let first_commit = commit_timestamps[0];
                let records = hudi_table
                    .read(&ReadOptions::new().with_as_of_timestamp(first_commit))
                    .await?;
                let schema = &records[0].schema();
                let records = concat_batches(schema, &records)?;

                let sample_data = SampleTable::sample_data_order_by_id(&records);
                assert_eq!(
                    sample_data,
                    vec![(1, "Alice", true), (2, "Bob", false), (3, "Carol", true),]
                );
            }
            Ok(())
        }
    }

    mod mor_log_file_queries {
        use super::*;

        #[tokio::test]
        async fn test_quickstart_trips_inserts_updates() -> Result<()> {
            let base_url = QuickstartTripsTable::V6Trips8I1U.url_to_mor_avro();
            let hudi_table = Table::new(base_url.path()).await?;

            let updated_rider = "rider-D";

            // verify updated record as of the latest commit
            let records = hudi_table.read(&ReadOptions::new()).await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;
            let uuid_rider_and_fare = QuickstartTripsTable::uuid_rider_and_fare(&records)
                .into_iter()
                .filter(|(_, rider, _)| rider == updated_rider)
                .collect::<Vec<_>>();
            assert_eq!(uuid_rider_and_fare.len(), 1);
            assert_eq!(
                uuid_rider_and_fare[0].0,
                "9909a8b1-2d15-4d3d-8ec9-efc48c536a00"
            );
            assert_eq!(uuid_rider_and_fare[0].2, 25.0);

            // verify updated record as of the first commit
            let commit_timestamps = hudi_table
                .timeline
                .completed_commits
                .iter()
                .map(|i| i.requested_time.as_str())
                .collect::<Vec<_>>();
            let first_commit = commit_timestamps[0];
            let records = hudi_table
                .read(&ReadOptions::new().with_as_of_timestamp(first_commit))
                .await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;
            let uuid_rider_and_fare = QuickstartTripsTable::uuid_rider_and_fare(&records)
                .into_iter()
                .filter(|(_, rider, _)| rider == updated_rider)
                .collect::<Vec<_>>();
            assert_eq!(uuid_rider_and_fare.len(), 1);
            assert_eq!(
                uuid_rider_and_fare[0].0,
                "9909a8b1-2d15-4d3d-8ec9-efc48c536a00"
            );
            assert_eq!(uuid_rider_and_fare[0].2, 33.9);

            Ok(())
        }

        #[tokio::test]
        async fn test_quickstart_trips_inserts_deletes() -> Result<()> {
            let base_url = QuickstartTripsTable::V6Trips8I3D.url_to_mor_avro();
            let hudi_table = Table::new(base_url.path()).await?;

            let deleted_riders = ["rider-A", "rider-C", "rider-D"];

            // verify deleted record as of the latest commit
            let records = hudi_table.read(&ReadOptions::new()).await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;
            let riders = QuickstartTripsTable::uuid_rider_and_fare(&records)
                .into_iter()
                .map(|(_, rider, _)| rider)
                .collect::<Vec<_>>();
            assert!(
                riders
                    .iter()
                    .all(|rider| { !deleted_riders.contains(&rider.as_str()) })
            );

            // verify deleted record as of the first commit
            let commit_timestamps = hudi_table
                .timeline
                .completed_commits
                .iter()
                .map(|i| i.requested_time.as_str())
                .collect::<Vec<_>>();
            let first_commit = commit_timestamps[0];
            let records = hudi_table
                .read(&ReadOptions::new().with_as_of_timestamp(first_commit))
                .await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;
            let mut uuid_rider_and_fare = QuickstartTripsTable::uuid_rider_and_fare(&records)
                .into_iter()
                .filter(|(_, rider, _)| deleted_riders.contains(&rider.as_str()))
                .collect::<Vec<_>>();
            uuid_rider_and_fare.sort_unstable_by_key(|(_, rider, _)| rider.to_string());
            assert_eq!(uuid_rider_and_fare.len(), 3);
            assert_eq!(uuid_rider_and_fare[0].1, "rider-A");
            assert_eq!(uuid_rider_and_fare[0].2, 19.10);
            assert_eq!(uuid_rider_and_fare[1].1, "rider-C");
            assert_eq!(uuid_rider_and_fare[1].2, 27.70);
            assert_eq!(uuid_rider_and_fare[2].1, "rider-D");
            assert_eq!(uuid_rider_and_fare[2].2, 33.90);

            Ok(())
        }
    }

    /// Delta commits written while a compaction is pending land in log files
    /// named on the compaction's instant, which has not completed. Hudi reads
    /// them as part of the file slice before the compaction.
    mod pending_compaction_queries {
        use super::*;
        use std::path::PathBuf;

        const UPDATE_A: &str = "20261107230652758";
        const COMPACTION: &str = "20261107230653491";
        const UPDATE_B: &str = "20261107230654610";

        async fn fares(
            table_path: &str,
            reader_version: &str,
            options: ReadOptions,
        ) -> Result<Vec<(String, f64)>> {
            let table = Table::new(table_path).await?;
            let records = table
                .read(&options.with_hudi_option(
                    HudiReadConfig::FileGroupReaderVersion.as_ref(),
                    reader_version,
                ))
                .await?;
            let records = concat_batches(&records[0].schema(), &records)?;
            let mut rows: Vec<(String, f64)> = QuickstartTripsTable::uuid_rider_and_fare(&records)
                .into_iter()
                .map(|(uuid, _, fare)| (uuid, fare))
                .collect();
            rows.sort_by(|l, r| l.0.cmp(&r.0));
            Ok(rows)
        }

        fn rows(expected: &[(&str, f64)]) -> Vec<(String, f64)> {
            expected.iter().map(|(k, v)| (k.to_string(), *v)).collect()
        }

        #[tokio::test]
        async fn test_reads_delta_commits_written_against_a_pending_compaction() -> Result<()> {
            let path = QuickstartTripsTable::MorPendingCompactionV6.path_to_mor_avro();
            let cases = [
                (
                    ReadOptions::new(),
                    rows(&[("a", 11.0), ("b", 22.0), ("c", 33.0), ("d", 40.0)]),
                ),
                (
                    ReadOptions::new().with_as_of_timestamp(UPDATE_B),
                    rows(&[("a", 11.0), ("b", 22.0), ("c", 30.0), ("d", 40.0)]),
                ),
                (
                    ReadOptions::new().with_as_of_timestamp(UPDATE_A),
                    rows(&[("a", 11.0), ("b", 20.0), ("c", 30.0), ("d", 40.0)]),
                ),
                (
                    ReadOptions::new()
                        .with_query_type(QueryType::Incremental)
                        .with_start_timestamp(UPDATE_A),
                    rows(&[("b", 22.0), ("c", 33.0)]),
                ),
            ];
            for reader_version in ["1", "2"] {
                for (options, expected) in &cases {
                    assert_eq!(
                        fares(&path, reader_version, options.clone()).await?,
                        *expected,
                        "reader version {reader_version} {options:?}"
                    );
                }
            }
            Ok(())
        }

        /// The pending compaction takes a version below the delta commits
        /// requested after it once it completes, so those carry no version and
        /// a read as of one is refused.
        #[tokio::test]
        async fn test_delta_commits_after_a_pending_compaction_have_no_version() -> Result<()> {
            let path = QuickstartTripsTable::MorPendingCompactionV6.path_to_mor_avro();
            let table = Table::new(&path).await?;
            let history: Vec<(Option<usize>, String)> = table
                .get_history(None)
                .await?
                .into_iter()
                .map(|entry| (entry.version, entry.requested_time))
                .collect();
            assert_eq!(
                history.iter().map(|(v, _)| *v).collect::<Vec<_>>(),
                vec![None, None, Some(1), Some(0)]
            );
            assert_eq!(history[1].1, UPDATE_B);
            assert_eq!(history[2].1, UPDATE_A);
            assert_eq!(
                fares(&path, "2", ReadOptions::new().with_as_of_version(1)).await?,
                rows(&[("a", 11.0), ("b", 20.0), ("c", 30.0), ("d", 40.0)])
            );
            let err = table
                .read(&ReadOptions::new().with_as_of_version(2))
                .await
                .unwrap_err();
            assert!(
                matches!(err, CoreError::Unsupported(_))
                    && err.to_string().contains(&format!(
                        "instant {COMPACTION} is still pending and takes a version at or below it"
                    )),
                "{err}"
            );
            Ok(())
        }

        /// An inflight compaction has written a partial base file at its
        /// instant. The partial file is excluded, and the logs named by the
        /// compaction instant still merge into the prior slice.
        #[tokio::test]
        async fn test_excludes_the_partial_base_file_of_an_inflight_compaction() -> Result<()> {
            let zip = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
                "../test/data/quickstart_trips_table/mor/avro/table_pending_compaction_v6.zip",
            );
            let table_dir = hudi_test::extract_test_table_fresh(&zip)
                .join(QuickstartTripsTable::MorPendingCompactionV6.as_ref());
            let hoodie = table_dir.join(".hoodie");
            std::fs::copy(
                hoodie.join(format!("{COMPACTION}.compaction.requested")),
                hoodie.join(format!("{COMPACTION}.compaction.inflight")),
            )
            .unwrap();
            let base_file = std::fs::read_dir(&table_dir)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .find(|path| path.extension().is_some_and(|ext| ext == "parquet"))
                .unwrap();
            let base_name = base_file.file_name().unwrap().to_str().unwrap();
            let (prefix, _) = base_name.rsplit_once('_').unwrap();
            std::fs::copy(
                &base_file,
                table_dir.join(format!("{prefix}_{COMPACTION}.parquet")),
            )
            .unwrap();
            for reader_version in ["1", "2"] {
                assert_eq!(
                    fares(
                        table_dir.to_str().unwrap(),
                        reader_version,
                        ReadOptions::new()
                    )
                    .await?,
                    rows(&[("a", 11.0), ("b", 22.0), ("c", 33.0), ("d", 40.0)]),
                    "reader version {reader_version}"
                );
            }
            Ok(())
        }

        /// A delta commit against the pending compaction that never completed
        /// stays excluded: `b`'s update is dropped, `c`'s still applies. Only
        /// reader version 2 checks each log block's instant.
        #[tokio::test]
        async fn test_excludes_a_failed_write_against_a_pending_compaction() -> Result<()> {
            let zip = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(
                "../test/data/quickstart_trips_table/mor/avro/table_pending_compaction_v6.zip",
            );
            let table_dir = hudi_test::extract_test_table_fresh(&zip)
                .join(QuickstartTripsTable::MorPendingCompactionV6.as_ref());
            std::fs::remove_file(table_dir.join(format!(".hoodie/{UPDATE_B}.deltacommit")))
                .unwrap();
            assert_eq!(
                fares(table_dir.to_str().unwrap(), "2", ReadOptions::new()).await?,
                rows(&[("a", 11.0), ("b", 20.0), ("c", 33.0), ("d", 40.0)])
            );
            Ok(())
        }
    }

    mod incremental_queries {
        use super::*;

        #[tokio::test]
        async fn test_refused_without_meta_fields() -> Result<()> {
            assert_incremental_refused_without_meta_fields(
                SampleTable::V6SimplekeygenHivestyleNoMetafields,
            )
            .await
        }

        #[tokio::test]
        async fn test_empty_table() -> Result<()> {
            for base_url in SampleTable::V6Empty.urls() {
                let hudi_table = Table::new(base_url.path()).await?;
                let records = hudi_table
                    .read(
                        &ReadOptions::new()
                            .with_query_type(QueryType::Incremental)
                            .with_start_timestamp("0"),
                    )
                    .await?;
                assert!(records.is_empty())
            }
            Ok(())
        }

        #[tokio::test]
        async fn test_simplekeygen_nonhivestyle_overwritetable() -> Result<()> {
            for base_url in SampleTable::V6SimplekeygenNonhivestyleOverwritetable.urls() {
                let hudi_table = Table::new(base_url.path()).await?;
                let commit_timestamps = hudi_table
                    .timeline
                    .completed_commits
                    .iter()
                    .map(|i| i.requested_time.as_str())
                    .collect::<Vec<_>>();
                assert_eq!(commit_timestamps.len(), 3);
                let first_commit = commit_timestamps[0];
                let second_commit = commit_timestamps[1];
                let third_commit = commit_timestamps[2];

                // read records changed from the beginning to the 1st commit
                let records = hudi_table
                    .read(
                        &ReadOptions::new()
                            .with_query_type(QueryType::Incremental)
                            .with_start_timestamp("19700101000000")
                            .with_end_timestamp(first_commit),
                    )
                    .await?;
                let schema = &records[0].schema();
                let records = concat_batches(schema, &records)?;
                let sample_data = SampleTable::sample_data_order_by_id(&records);
                assert_eq!(
                    sample_data,
                    vec![(1, "Alice", true), (2, "Bob", false), (3, "Carol", true),],
                    "Should return 3 records inserted in the 1st commit"
                );

                // read records changed from the 1st to the 2nd commit
                let records = hudi_table
                    .read(
                        &ReadOptions::new()
                            .with_query_type(QueryType::Incremental)
                            .with_start_timestamp(first_commit)
                            .with_end_timestamp(second_commit),
                    )
                    .await?;
                let schema = &records[0].schema();
                let records = concat_batches(schema, &records)?;
                let sample_data = SampleTable::sample_data_order_by_id(&records);
                assert_eq!(
                    sample_data,
                    vec![(1, "Alice", false), (4, "Diana", true),],
                    "Should return 2 records inserted or updated in the 2nd commit"
                );

                // read records changed from the 2nd to the 3rd commit
                let records = hudi_table
                    .read(
                        &ReadOptions::new()
                            .with_query_type(QueryType::Incremental)
                            .with_start_timestamp(second_commit)
                            .with_end_timestamp(third_commit),
                    )
                    .await?;
                let schema = &records[0].schema();
                let records = concat_batches(schema, &records)?;
                let sample_data = SampleTable::sample_data_order_by_id(&records);
                assert_eq!(
                    sample_data,
                    vec![(4, "Diana", false),],
                    "Should return 1 record insert-overwritten in the 3rd commit"
                );

                // read records changed from the 1st commit
                let records = hudi_table
                    .read(
                        &ReadOptions::new()
                            .with_query_type(QueryType::Incremental)
                            .with_start_timestamp(first_commit),
                    )
                    .await?;
                let schema = &records[0].schema();
                let records = concat_batches(schema, &records)?;
                let sample_data = SampleTable::sample_data_order_by_id(&records);
                assert_eq!(
                    sample_data,
                    vec![(4, "Diana", false),],
                    "Should return 1 record insert-overwritten in the 3rd commit"
                );

                // read records changed from the 3rd commit
                let records = hudi_table
                    .read(
                        &ReadOptions::new()
                            .with_query_type(QueryType::Incremental)
                            .with_start_timestamp(third_commit),
                    )
                    .await?;
                assert!(
                    records.is_empty(),
                    "Should return 0 record as it's the latest commit"
                );
            }
            Ok(())
        }
    }
}

/// Test helper module for v8 tables (1.0 spec)
mod v8_tables {
    use super::*;

    mod snapshot_queries {
        use super::*;

        #[tokio::test]
        async fn test_empty_table() -> Result<()> {
            let base_url = SampleTable::V8Empty.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;
            let records = hudi_table.read(&ReadOptions::new()).await?;
            assert!(records.is_empty());
            Ok(())
        }

        #[tokio::test]
        async fn test_non_partitioned() -> Result<()> {
            let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;
            let records = hudi_table.read(&ReadOptions::new()).await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;

            let sample_data = SampleTable::sample_data_order_by_id(&records);
            assert_eq!(
                sample_data,
                vec![
                    (1, "Alice", false),
                    (2, "Bob", false),
                    (3, "Carol", true),
                    (4, "Diana", true),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_complex_keygen_hive_style() -> Result<()> {
            let base_url = SampleTable::V8ComplexkeygenHivestyle.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;

            let records = hudi_table.read(&ReadOptions::new()).await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;

            let sample_data = SampleTable::sample_data_order_by_id(&records);
            assert_eq!(
                sample_data,
                vec![
                    (1, "Alice", false),
                    (2, "Bob", false),
                    (3, "Carol", true),
                    (4, "Diana", true),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_simple_keygen_nonhivestyle() -> Result<()> {
            let base_url = SampleTable::V8SimplekeygenNonhivestyle.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;

            let records = hudi_table.read(&ReadOptions::new()).await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;

            let sample_data = SampleTable::sample_data_order_by_id(&records);
            assert_eq!(
                sample_data,
                vec![
                    (1, "Alice", false),
                    (2, "Bob", false),
                    (3, "Carol", true),
                    (4, "Diana", true),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_simple_keygen_hivestyle_no_metafields() -> Result<()> {
            let base_url = SampleTable::V8SimplekeygenHivestyleNoMetafields.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;

            let records = hudi_table.read(&ReadOptions::new()).await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;

            let sample_data = SampleTable::sample_data_order_by_id(&records);
            assert_eq!(
                sample_data,
                vec![
                    (1, "Alice", false),
                    (2, "Bob", false),
                    (3, "Carol", true),
                    (4, "Diana", true),
                ]
            );
            Ok(())
        }
    }

    /// MOR log file tests for v8 tables
    mod mor_log_file_queries {
        use super::*;

        #[tokio::test]
        async fn test_quickstart_trips_inserts_updates_deletes() -> Result<()> {
            // V8Trips8I3U1D: 8 inserts, 3 updates (A, J, G fare=0), 2 deletes (F, J)
            let base_url = QuickstartTripsTable::V8Trips8I3U1D.url_to_mor_avro();
            let hudi_table = Table::new(base_url.path()).await?;

            let deleted_riders = ["rider-F", "rider-J"];

            // verify deleted records are not present in latest snapshot
            let records = hudi_table.read(&ReadOptions::new()).await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;
            let uuid_rider_and_fare = QuickstartTripsTable::uuid_rider_and_fare(&records);
            let riders: Vec<_> = uuid_rider_and_fare
                .iter()
                .map(|(_, rider, _)| rider.as_str())
                .collect();

            // Deleted riders should not be present
            assert!(
                riders
                    .iter()
                    .all(|rider| { !deleted_riders.contains(rider) })
            );

            // Should have 6 active riders (8 - 2 deleted)
            assert_eq!(riders.len(), 6);

            // Verify updated fares (rider-A and rider-G have fare=0)
            let rider_a = uuid_rider_and_fare
                .iter()
                .find(|(_, r, _)| r == "rider-A")
                .expect("rider-A should exist");
            assert_eq!(rider_a.2, 0.0, "rider-A fare should be updated to 0");

            let rider_g = uuid_rider_and_fare
                .iter()
                .find(|(_, r, _)| r == "rider-G")
                .expect("rider-G should exist");
            assert_eq!(rider_g.2, 0.0, "rider-G fare should be updated to 0");

            // verify deleted records were present in first commit (before updates/deletes)
            let commit_timestamps = hudi_table
                .timeline
                .completed_commits
                .iter()
                .map(|i| i.requested_time.as_str())
                .collect::<Vec<_>>();
            let first_commit = commit_timestamps[0];
            let records = hudi_table
                .read(&ReadOptions::new().with_as_of_timestamp(first_commit))
                .await?;
            let schema = &records[0].schema();
            let records = concat_batches(schema, &records)?;
            let mut uuid_rider_and_fare = QuickstartTripsTable::uuid_rider_and_fare(&records)
                .into_iter()
                .filter(|(_, rider, _)| deleted_riders.contains(&rider.as_str()))
                .collect::<Vec<_>>();
            uuid_rider_and_fare.sort_unstable_by_key(|(_, rider, _)| rider.to_string());

            // Both deleted riders should be present before delete
            assert_eq!(uuid_rider_and_fare.len(), 2);
            assert_eq!(uuid_rider_and_fare[0].1, "rider-F");
            assert_eq!(uuid_rider_and_fare[0].2, 34.15);
            assert_eq!(uuid_rider_and_fare[1].1, "rider-J");
            assert_eq!(uuid_rider_and_fare[1].2, 17.85);

            Ok(())
        }

        #[tokio::test]
        async fn test_file_group_reader_read_file_slice_mor_applies_filters_and_projection_after_merge()
        -> Result<()> {
            // Direct FileGroupReader path on a MOR slice with log files. The
            // reader merges base + log records first; only afterwards does
            // `apply_eager_options` apply `filters` (as a row mask) and
            // `projection` (column narrowing). Verifies the post-merge
            // hand-off is wired correctly: schema narrows, rows are filtered,
            // and the count matches the table-level read with the same options.
            let base_url = QuickstartTripsTable::V8Trips8I3U1D.url_to_mor_avro();
            let hudi_table = Table::new(base_url.path()).await?;
            let all_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
            let mor_slice = all_slices
                .iter()
                .find(|fs| fs.has_log_file())
                .expect("V8Trips8I3U1D MOR fixture should have at least one slice with log files");

            let fg_reader = hudi_table
                .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
                .await?;
            // Sanity: read the merged slice unfiltered so we can pick a rider
            // present in this slice and assert the filter actually narrows it.
            let unfiltered = fg_reader
                .read_file_slice(mor_slice, &ReadOptions::new())
                .await?;
            assert!(unfiltered.num_rows() > 0);
            let unfiltered_riders = unfiltered
                .column_by_name("rider")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            let target_rider = unfiltered_riders.value(0).to_string();

            let options = ReadOptions::new()
                .with_filters([("rider", "=", target_rider.as_str())])?
                .with_projection(["rider", "fare"]);
            let merged = fg_reader.read_file_slice(mor_slice, &options).await?;

            // Schema narrowed to projection.
            let field_names: Vec<_> = merged
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            assert_eq!(field_names, vec!["rider", "fare"]);
            // Filter applied post-merge: only the target rider's row survives,
            // and there's exactly one row per rider in the merged result.
            assert_eq!(merged.num_rows(), 1);
            let riders = merged
                .column_by_name("rider")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            assert_eq!(riders.value(0), target_rider);
            Ok(())
        }
    }

    mod incremental_queries {
        use super::*;

        #[tokio::test]
        async fn test_refused_without_meta_fields() -> Result<()> {
            assert_incremental_refused_without_meta_fields(
                SampleTable::V8SimplekeygenHivestyleNoMetafields,
            )
            .await
        }
    }

    /// Streaming query tests for v8 tables
    mod streaming_queries {
        use super::*;
        use hudi_core::table::ReadOptions;

        #[tokio::test]
        async fn test_read_snapshot_stream_empty_table() -> Result<()> {
            let base_url = SampleTable::V8Empty.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;
            let options = ReadOptions::new().with_projection(["txn_id", "txn_type", "txn_ts"]);
            let mut stream = hudi_table.read_stream(&options).await?;

            // Collect all batches from stream
            let mut batches = Vec::new();
            while let Some(result) = stream.next().await {
                batches.push(result?);
            }
            assert!(batches.is_empty(), "Empty table should produce no batches");
            Ok(())
        }

        #[tokio::test]
        async fn test_read_snapshot_stream_basic() -> Result<()> {
            let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;
            let options = ReadOptions::new();
            let mut stream = hudi_table.read_stream(&options).await?;

            // Collect all batches from stream
            let mut batches = Vec::new();
            while let Some(result) = stream.next().await {
                batches.push(result?);
            }

            assert!(!batches.is_empty(), "Should produce at least one batch");

            // Concatenate batches and verify data
            let schema = &batches[0].schema();
            let records = concat_batches(schema, &batches)?;

            let sample_data = SampleTable::sample_data_order_by_id(&records);
            assert_eq!(
                sample_data,
                vec![
                    (1, "Alice", false),
                    (2, "Bob", false),
                    (3, "Carol", true),
                    (4, "Diana", true),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_read_snapshot_stream_with_batch_size() -> Result<()> {
            let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;

            let options = ReadOptions::new().with_batch_size(1)?;
            let mut stream = hudi_table.read_stream(&options).await?;

            let mut batches = Vec::new();
            while let Some(result) = stream.next().await {
                batches.push(result?);
            }

            assert_batch_size_respected(&batches, 1, 4, "V8 snapshot stream batch_size=1");
            Ok(())
        }

        #[tokio::test]
        async fn test_read_snapshot_stream_with_partition_filters() -> Result<()> {
            let base_url = SampleTable::V8ComplexkeygenHivestyle.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;

            let options = ReadOptions::new().with_filters([
                ("byteField", ">=", "10"),
                ("byteField", "<", "20"),
                ("shortField", "!=", "100"),
            ])?;
            let mut stream = hudi_table.read_stream(&options).await?;

            // Collect all batches from stream
            let mut batches = Vec::new();
            while let Some(result) = stream.next().await {
                batches.push(result?);
            }

            assert!(
                !batches.is_empty(),
                "Should produce at least one batch for the given partition filters"
            );
            let schema = &batches[0].schema();
            let records = concat_batches(schema, &batches)?;

            let sample_data = SampleTable::sample_data_order_by_id(&records);
            assert_eq!(sample_data, vec![(1, "Alice", false), (3, "Carol", true),]);
            Ok(())
        }

        #[tokio::test]
        async fn test_read_file_slice_stream_basic() -> Result<()> {
            let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;

            // Get file slices first
            let file_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
            assert!(
                !file_slices.is_empty(),
                "Should have at least one file slice"
            );

            let fg_reader = hudi_table
                .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
                .await?;
            let options = ReadOptions::new();
            let file_slice = &file_slices[0];
            let expected = fg_reader.read_file_slice(file_slice, &options).await?;
            let mut stream = fg_reader
                .read_file_slice_stream(file_slice, &options)
                .await?;

            // Collect all batches from stream
            let mut batches = Vec::new();
            while let Some(result) = stream.next().await {
                batches.push(result?);
            }

            assert!(!batches.is_empty(), "Should produce at least one batch");
            assert_eq!(
                sample_rows(&[expected])?,
                sample_rows(&batches)?,
                "file-slice streaming should match eager file-slice read"
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_read_file_slice_stream_with_batch_size() -> Result<()> {
            let base_url = SampleTable::V8Nonpartitioned.url_to_cow();
            let hudi_table = Table::new(base_url.path()).await?;

            let file_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
            let file_slice = &file_slices[0];

            let fg_reader = hudi_table
                .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
                .await?;
            // Test with small batch size
            let options = ReadOptions::new().with_batch_size(1)?;
            let mut stream = fg_reader
                .read_file_slice_stream(file_slice, &options)
                .await?;

            let mut batches = Vec::new();
            while let Some(result) = stream.next().await {
                batches.push(result?);
            }

            assert_batch_size_respected(&batches, 1, 4, "V8 file-slice stream batch_size=1");
            Ok(())
        }

        #[tokio::test]
        async fn test_read_snapshot_stream_mor_with_log_files() -> Result<()> {
            // Test MOR table with log files - should still work (falls back to collect+merge)
            // V8Trips8I3U1D: 8 inserts, 3 updates (A, J, G fare=0), 2 deletes (F, J)
            let base_url = QuickstartTripsTable::V8Trips8I3U1D.url_to_mor_avro();
            let hudi_table = Table::new(base_url.path()).await?;

            let options = ReadOptions::new();
            let file_slices = hudi_table.get_file_slices(&options).await?;
            let mut stream = hudi_table.read_stream(&options).await?;

            let mut batches = Vec::new();
            while let Some(result) = stream.next().await {
                batches.push(result?);
            }

            assert!(!batches.is_empty(), "Should produce batches from MOR table");
            assert_eq!(
                batches.len(),
                file_slices.len(),
                "MOR snapshot stream should emit one merged batch per file slice"
            );
            // Verify total row count - should have 6 rows (8 inserts - 2 deletes)
            let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(total_rows, 6, "Should have 6 rows (8 inserts - 2 deleted)");

            // Verify deleted riders are not present
            let schema = &batches[0].schema();
            let records = concat_batches(schema, &batches)?;
            let uuid_rider_and_fare = QuickstartTripsTable::uuid_rider_and_fare(&records);
            let riders: Vec<_> = uuid_rider_and_fare
                .iter()
                .map(|(_, rider, _)| rider.as_str())
                .collect();

            let deleted_riders = ["rider-F", "rider-J"];
            assert!(
                riders.iter().all(|rider| !deleted_riders.contains(rider)),
                "Deleted riders should not be present in streaming results"
            );

            Ok(())
        }
    }
}

/// Test helper module for v9 tables (1.1 spec)
mod v9_tables {
    use super::*;

    fn read_optimized_options() -> ReadOptions {
        ReadOptions::new().with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true")
    }

    async fn read_txn_rows_from_snapshot(hudi_table: &Table) -> Result<Vec<(String, String, i64)>> {
        let records = hudi_table.read(&ReadOptions::new()).await?;
        Ok(txn_rows(&records))
    }

    async fn read_txn_rows_from_snapshot_ro(
        hudi_table: &Table,
    ) -> Result<Vec<(String, String, i64)>> {
        let records = hudi_table.read(&read_optimized_options()).await?;
        Ok(txn_rows(&records))
    }

    async fn read_txn_rows_as_of(
        hudi_table: &Table,
        timestamp: &str,
    ) -> Result<Vec<(String, String, i64)>> {
        let records = hudi_table
            .read(&ReadOptions::new().with_as_of_timestamp(timestamp))
            .await?;
        Ok(txn_rows(&records))
    }

    async fn open_table(path: &str) -> Result<Table> {
        Table::new(path).await
    }

    mod snapshot_queries {
        use super::*;

        #[tokio::test]
        async fn test_timebasedkeygen_epochmillis_cow_snapshot() -> Result<()> {
            let base_url = SampleTable::V9TimebasedkeygenEpochmillis.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            let rows = read_txn_rows_from_snapshot(&hudi_table).await?;
            assert_eq!(
                rows,
                vec![
                    ("TXN-001".to_string(), "debit".to_string(), 1700000000001),
                    ("TXN-001".to_string(), "reversal".to_string(), 1700100000001),
                    ("TXN-002".to_string(), "debit".to_string(), 1700000000002),
                    ("TXN-003".to_string(), "debit".to_string(), 1700200000003),
                    ("TXN-005".to_string(), "debit".to_string(), 1700100000005),
                    ("TXN-006".to_string(), "transfer".to_string(), 1700100000006),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_timebasedkeygen_nonhivestyle_cow_snapshot() -> Result<()> {
            let base_url = SampleTable::V9TimebasedkeygenNonhivestyle.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            let rows = read_txn_rows_from_snapshot(&hudi_table).await?;
            assert_eq!(
                rows,
                vec![
                    ("TXN-001".to_string(), "debit".to_string(), 1700000000001),
                    ("TXN-001".to_string(), "reversal".to_string(), 1700100000001),
                    ("TXN-003".to_string(), "debit".to_string(), 1700200000003),
                    ("TXN-004".to_string(), "transfer".to_string(), 1700000000004),
                    ("TXN-005".to_string(), "debit".to_string(), 1700100000005),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_timebasedkeygen_unixtimestamp_cow_snapshot() -> Result<()> {
            let base_url = SampleTable::V9TimebasedkeygenUnixtimestamp.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            let rows = read_txn_rows_from_snapshot(&hudi_table).await?;
            assert_eq!(
                rows,
                vec![
                    ("TXN-001".to_string(), "debit".to_string(), 1700000000001),
                    ("TXN-001".to_string(), "reversal".to_string(), 1700100000001),
                    ("TXN-002".to_string(), "debit".to_string(), 1700000000002),
                    ("TXN-003".to_string(), "debit".to_string(), 1700200000003),
                    ("TXN-005".to_string(), "debit".to_string(), 1700100000005),
                    ("TXN-006".to_string(), "transfer".to_string(), 1700100000006),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_timebasedkeygen_unixtimestamp_cow_snapshot_with_negative_filters()
        -> Result<()> {
            let base_url = SampleTable::V9TimebasedkeygenUnixtimestamp.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;
            let all_rows = read_txn_rows_from_snapshot(&hudi_table).await?;

            // TXN-001 shares the 2024/01/15 partition with TXN-002, and TXN-005 shares
            // 2024/01/17 with TXN-006.
            for (op, value, excluded) in [
                ("!=", "1705311000", vec!["TXN-001"]),
                (
                    "NOT IN",
                    "1705311000,1705485600",
                    vec!["TXN-001", "TXN-005"],
                ),
            ] {
                let records = hudi_table
                    .read(&ReadOptions::new().with_filters([("ts_epoch", op, value)])?)
                    .await?;
                let expected: Vec<_> = all_rows
                    .iter()
                    .filter(|(txn_id, _, _)| !excluded.contains(&txn_id.as_str()))
                    .cloned()
                    .collect();
                assert_eq!(txn_rows(&records), expected, "ts_epoch {op} {value}");
            }
            Ok(())
        }

        #[tokio::test]
        async fn test_txns_simple_overwrite_cow_snapshot() -> Result<()> {
            let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            let rows = read_txn_rows_from_snapshot(&hudi_table).await?;
            assert_eq!(
                rows,
                vec![
                    ("TXN-101".to_string(), "debit".to_string(), 1700500000001),
                    ("TXN-102".to_string(), "debit".to_string(), 1700500000002),
                    ("TXN-103".to_string(), "debit".to_string(), 1700500000003),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_timebasedkeygen_nonhivestyle_mor_snapshot() -> Result<()> {
            let base_url = SampleTable::V9TimebasedkeygenNonhivestyle.url_to_mor_avro();
            let hudi_table = open_table(base_url.path()).await?;

            let rows = read_txn_rows_from_snapshot_ro(&hudi_table).await?;
            assert_eq!(
                rows,
                vec![
                    ("TXN-001".to_string(), "debit".to_string(), 1700000000001),
                    ("TXN-001".to_string(), "reversal".to_string(), 1700100000001),
                    ("TXN-002".to_string(), "debit".to_string(), 1700000000002),
                    ("TXN-003".to_string(), "debit".to_string(), 1700000000003),
                    ("TXN-004".to_string(), "transfer".to_string(), 1700000000004),
                    ("TXN-005".to_string(), "debit".to_string(), 1700100000005),
                    ("TXN-006".to_string(), "debit".to_string(), 1700300000006),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_txns_simple_overwrite_mor_snapshot() -> Result<()> {
            let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_mor_avro();
            let hudi_table = open_table(base_url.path()).await?;

            let rows = read_txn_rows_from_snapshot_ro(&hudi_table).await?;
            assert_eq!(
                rows,
                vec![
                    ("TXN-101".to_string(), "debit".to_string(), 1700500000001),
                    ("TXN-102".to_string(), "debit".to_string(), 1700500000002),
                    ("TXN-103".to_string(), "debit".to_string(), 1700500000003),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_nonpartitioned_rollback_mor_snapshot() -> Result<()> {
            let base_url = SampleTable::V9NonpartitionedRollback.url_to_mor_avro();
            let hudi_table = open_table(base_url.path()).await?;

            let rows = read_txn_rows_from_snapshot(&hudi_table).await?;
            assert_eq!(
                rows,
                vec![
                    ("TXN-001".to_string(), "debit".to_string(), 1700000000001),
                    ("TXN-002".to_string(), "debit".to_string(), 1700000000002),
                    ("TXN-002".to_string(), "debit".to_string(), 1700200000002),
                    ("TXN-003".to_string(), "debit".to_string(), 1700000000003),
                ]
            );
            Ok(())
        }

        /// Spark-written and ordered by the nested `meta.ts`: a stale update
        /// and a stale delete both lose to the base row, as in Hudi's own read,
        /// on both readers and merging by key or by record position.
        #[tokio::test]
        async fn test_nested_ordering_field_mor_snapshot() -> Result<()> {
            let base_url = SampleTable::V9NestedOrderingField.url_to_mor_avro();
            let hudi_table = open_table(base_url.path()).await?;
            for (reader_version, by_position) in [("1", "false"), ("2", "false"), ("2", "true")] {
                let options = ReadOptions::new()
                    .with_hudi_option(
                        HudiReadConfig::FileGroupReaderVersion.as_ref(),
                        reader_version,
                    )
                    .with_hudi_option(
                        HudiReadConfig::MergeUseRecordPositions.as_ref(),
                        by_position,
                    );
                let batches = hudi_table.read(&options).await?;
                let batch = concat_batches(&batches[0].schema(), &batches)?;
                let ids = batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let values = batch
                    .column_by_name("v")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let mut rows: Vec<(&str, &str)> = (0..batch.num_rows())
                    .map(|i| (ids.value(i), values.value(i)))
                    .collect();
                rows.sort();
                assert_eq!(
                    rows,
                    vec![("a", "x"), ("b", "y"), ("d", "x")],
                    "reader {reader_version}, by position {by_position}"
                );
            }
            Ok(())
        }
    }

    mod time_travel_queries {
        use super::*;

        #[tokio::test]
        async fn test_txns_simple_overwrite_cow_time_travel() -> Result<()> {
            let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            let commits = hudi_table.timeline.get_completed_commits(false).await?;
            let replace_commits = hudi_table
                .timeline
                .get_completed_replacecommits(false)
                .await?;
            assert_eq!(
                commits.len(),
                2,
                "Expected two commit instants before overwrite"
            );
            assert_eq!(
                replace_commits.len(),
                1,
                "Expected one replacecommit instant for full-table overwrite"
            );

            let rows_before_overwrite =
                read_txn_rows_as_of(&hudi_table, &commits[1].requested_time).await?;
            assert_eq!(
                rows_before_overwrite,
                vec![
                    ("TXN-001".to_string(), "debit".to_string(), 1700000000001),
                    ("TXN-002".to_string(), "debit".to_string(), 1700000000002),
                    ("TXN-003".to_string(), "debit".to_string(), 1700000000003),
                    ("TXN-004".to_string(), "credit".to_string(), 1700000000004),
                    ("TXN-005".to_string(), "debit".to_string(), 1700000000005),
                    ("TXN-006".to_string(), "debit".to_string(), 1700000000006),
                    ("TXN-007".to_string(), "debit".to_string(), 1700100000007),
                    ("TXN-008".to_string(), "debit".to_string(), 1700100000008),
                ]
            );

            let rows_as_of_replace =
                read_txn_rows_as_of(&hudi_table, &replace_commits[0].requested_time).await?;
            assert_eq!(
                rows_as_of_replace,
                vec![
                    ("TXN-101".to_string(), "debit".to_string(), 1700500000001),
                    ("TXN-102".to_string(), "debit".to_string(), 1700500000002),
                    ("TXN-103".to_string(), "debit".to_string(), 1700500000003),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_nonpartitioned_rollback_mor_time_travel() -> Result<()> {
            let base_url = SampleTable::V9NonpartitionedRollback.url_to_mor_avro();
            let hudi_table = open_table(base_url.path()).await?;

            let deltacommits = hudi_table
                .timeline
                .get_completed_deltacommits(false)
                .await?;
            assert_eq!(
                deltacommits.len(),
                2,
                "Expected two completed deltacommit instants after rollback flow"
            );

            let rows_as_of_first_commit =
                read_txn_rows_as_of(&hudi_table, &deltacommits[0].requested_time).await?;
            assert_eq!(
                rows_as_of_first_commit,
                vec![
                    ("TXN-001".to_string(), "debit".to_string(), 1700000000001),
                    ("TXN-002".to_string(), "debit".to_string(), 1700000000002),
                    ("TXN-003".to_string(), "debit".to_string(), 1700000000003),
                ]
            );

            let latest_rows = read_txn_rows_from_snapshot(&hudi_table).await?;
            assert_eq!(
                latest_rows,
                vec![
                    ("TXN-001".to_string(), "debit".to_string(), 1700000000001),
                    ("TXN-002".to_string(), "debit".to_string(), 1700000000002),
                    ("TXN-002".to_string(), "debit".to_string(), 1700200000002),
                    ("TXN-003".to_string(), "debit".to_string(), 1700000000003),
                ]
            );
            Ok(())
        }
    }

    mod incremental_queries {
        use super::*;

        #[tokio::test]
        async fn test_txns_simple_overwrite_cow_incremental() -> Result<()> {
            let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            // An incremental window bounds COMPLETION times, so the bounds come
            // from the completion half of each instant rather than its requested
            // half — a requested time as a bound excludes its own commit,
            // because the commit completed strictly after it.
            let commit_timestamps = hudi_table
                .timeline
                .completed_commits
                .iter()
                .map(|i| {
                    i.completion_time
                        .as_deref()
                        .unwrap_or(i.requested_time.as_str())
                })
                .collect::<Vec<_>>();
            assert_eq!(commit_timestamps.len(), 3);
            let first_commit = commit_timestamps[0];
            let second_commit = commit_timestamps[1];
            let third_commit = commit_timestamps[2];

            let records = hudi_table
                .read(
                    &ReadOptions::new()
                        .with_query_type(QueryType::Incremental)
                        .with_start_timestamp("19700101000000000")
                        .with_end_timestamp(first_commit),
                )
                .await?;
            let rows = txn_rows(&records);
            assert_eq!(
                rows,
                vec![
                    ("TXN-001".to_string(), "debit".to_string(), 1700000000001),
                    ("TXN-002".to_string(), "debit".to_string(), 1700000000002),
                    ("TXN-003".to_string(), "debit".to_string(), 1700000000003),
                    ("TXN-004".to_string(), "credit".to_string(), 1700000000004),
                    ("TXN-005".to_string(), "debit".to_string(), 1700000000005),
                    ("TXN-006".to_string(), "debit".to_string(), 1700000000006),
                ],
                "Should return rows inserted in the first commit"
            );

            let records = hudi_table
                .read(
                    &ReadOptions::new()
                        .with_query_type(QueryType::Incremental)
                        .with_start_timestamp(first_commit)
                        .with_end_timestamp(second_commit),
                )
                .await?;
            let rows = txn_rows(&records);
            assert_eq!(
                rows,
                vec![
                    ("TXN-007".to_string(), "debit".to_string(), 1700100000007),
                    ("TXN-008".to_string(), "debit".to_string(), 1700100000008),
                ],
                "Should return rows inserted in the second commit"
            );

            let records = hudi_table
                .read(
                    &ReadOptions::new()
                        .with_query_type(QueryType::Incremental)
                        .with_start_timestamp(second_commit)
                        .with_end_timestamp(third_commit),
                )
                .await?;
            let rows = txn_rows(&records);
            assert_eq!(
                rows,
                vec![
                    ("TXN-101".to_string(), "debit".to_string(), 1700500000001),
                    ("TXN-102".to_string(), "debit".to_string(), 1700500000002),
                    ("TXN-103".to_string(), "debit".to_string(), 1700500000003),
                ],
                "Should return rows produced by replacecommit"
            );

            let records = hudi_table
                .read(
                    &ReadOptions::new()
                        .with_query_type(QueryType::Incremental)
                        .with_start_timestamp(first_commit),
                )
                .await?;
            let rows = txn_rows(&records);
            assert_eq!(
                rows,
                vec![
                    ("TXN-101".to_string(), "debit".to_string(), 1700500000001),
                    ("TXN-102".to_string(), "debit".to_string(), 1700500000002),
                    ("TXN-103".to_string(), "debit".to_string(), 1700500000003),
                ],
                "Should return latest states since first commit, after replacecommit pruning"
            );

            let records = hudi_table
                .read(
                    &ReadOptions::new()
                        .with_query_type(QueryType::Incremental)
                        .with_start_timestamp(third_commit),
                )
                .await?;
            assert!(
                records.is_empty(),
                "Should return 0 records as third commit is latest"
            );

            Ok(())
        }

        #[tokio::test]
        async fn test_nonpartitioned_rollback_mor_incremental() -> Result<()> {
            let base_url = SampleTable::V9NonpartitionedRollback.url_to_mor_avro();
            let hudi_table = open_table(base_url.path()).await?;

            let deltacommits = hudi_table
                .timeline
                .get_completed_deltacommits(false)
                .await?;
            assert_eq!(deltacommits.len(), 2);
            // Completion times: an incremental window bounds those, not the
            // requested times a bound would otherwise be read from.
            let first_commit = deltacommits[0]
                .completion_time
                .as_deref()
                .unwrap_or(deltacommits[0].requested_time.as_str());
            let second_commit = deltacommits[1]
                .completion_time
                .as_deref()
                .unwrap_or(deltacommits[1].requested_time.as_str());

            let records = hudi_table
                .read(
                    &ReadOptions::new()
                        .with_query_type(QueryType::Incremental)
                        .with_start_timestamp("19700101000000000")
                        .with_end_timestamp(first_commit),
                )
                .await?;
            let rows = txn_rows(&records);
            assert_eq!(
                rows,
                vec![
                    ("TXN-001".to_string(), "debit".to_string(), 1700000000001),
                    ("TXN-002".to_string(), "debit".to_string(), 1700000000002),
                    ("TXN-003".to_string(), "debit".to_string(), 1700000000003),
                ],
                "Should return rows inserted in the first deltacommit"
            );

            let records = hudi_table
                .read(
                    &ReadOptions::new()
                        .with_query_type(QueryType::Incremental)
                        .with_start_timestamp(first_commit)
                        .with_end_timestamp(second_commit),
                )
                .await?;
            let rows = txn_rows(&records);
            assert_eq!(
                rows,
                vec![("TXN-002".to_string(), "debit".to_string(), 1700200000002),],
                "Should return rows changed after rollback in the second deltacommit"
            );

            let records = hudi_table
                .read(
                    &ReadOptions::new()
                        .with_query_type(QueryType::Incremental)
                        .with_start_timestamp(first_commit),
                )
                .await?;
            let rows = txn_rows(&records);
            assert_eq!(
                rows,
                vec![("TXN-002".to_string(), "debit".to_string(), 1700200000002),],
                "Should return latest rows changed since first deltacommit"
            );

            let records = hudi_table
                .read(
                    &ReadOptions::new()
                        .with_query_type(QueryType::Incremental)
                        .with_start_timestamp(second_commit),
                )
                .await?;
            assert!(
                records.is_empty(),
                "Should return 0 records as second deltacommit is latest"
            );

            Ok(())
        }
    }

    mod streaming_queries {
        use super::*;
        use hudi_core::table::ReadOptions;

        #[tokio::test]
        async fn test_read_snapshot_stream_basic() -> Result<()> {
            let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            let options = ReadOptions::new();
            let stream = hudi_table.read_stream(&options).await?;
            let batches = collect_stream_batches(stream).await?;

            assert!(!batches.is_empty(), "Should produce at least one batch");

            let rows = txn_rows(&batches);
            assert_eq!(
                rows,
                vec![
                    ("TXN-101".to_string(), "debit".to_string(), 1700500000001),
                    ("TXN-102".to_string(), "debit".to_string(), 1700500000002),
                    ("TXN-103".to_string(), "debit".to_string(), 1700500000003),
                ]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_read_snapshot_stream_with_batch_size() -> Result<()> {
            let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            let options = ReadOptions::new().with_batch_size(1)?;
            let stream = hudi_table.read_stream(&options).await?;
            let batches = collect_stream_batches(stream).await?;

            assert_batch_size_respected(&batches, 1, 3, "V9 snapshot stream batch_size=1");
            Ok(())
        }

        #[tokio::test]
        async fn test_read_snapshot_stream_with_partition_filters() -> Result<()> {
            let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            let options = ReadOptions::new().with_filters([("region", "=", "us")])?;
            let stream = hudi_table.read_stream(&options).await?;
            let batches = collect_stream_batches(stream).await?;

            assert!(
                !batches.is_empty(),
                "Should produce at least one batch for the partition filter"
            );
            let rows = txn_rows(&batches);
            assert_eq!(
                rows,
                vec![("TXN-101".to_string(), "debit".to_string(), 1700500000001)]
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_read_snapshot_stream_with_non_matching_partition_filter() -> Result<()> {
            let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            let options = ReadOptions::new().with_filters([("region", "=", "latam")])?;
            let stream = hudi_table.read_stream(&options).await?;
            let batches = collect_stream_batches(stream).await?;

            assert!(
                batches.is_empty(),
                "Non-matching filter should return no batches"
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_read_file_slice_stream_basic() -> Result<()> {
            let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            let file_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
            assert!(
                !file_slices.is_empty(),
                "Should have at least one file slice"
            );

            let fg_reader = hudi_table
                .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
                .await?;
            let options = ReadOptions::new();
            let file_slice = &file_slices[0];
            let expected = fg_reader.read_file_slice(file_slice, &options).await?;
            let stream = fg_reader
                .read_file_slice_stream(file_slice, &options)
                .await?;
            let batches = collect_stream_batches(stream).await?;

            assert_eq!(
                txn_rows(&[expected]),
                txn_rows(&batches),
                "file-slice streaming should match eager file-slice read"
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_read_file_slice_stream_with_batch_size() -> Result<()> {
            let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
            let hudi_table = open_table(base_url.path()).await?;

            let file_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
            let file_slice = &file_slices[0];

            let fg_reader = hudi_table
                .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
                .await?;
            let expected = fg_reader
                .read_file_slice(file_slice, &ReadOptions::new())
                .await?;
            let options = ReadOptions::new().with_batch_size(1)?;
            let stream = fg_reader
                .read_file_slice_stream(file_slice, &options)
                .await?;
            let batches = collect_stream_batches(stream).await?;

            assert_batch_size_respected(
                &batches,
                1,
                expected.num_rows(),
                "V9 file-slice stream batch_size=1",
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_read_snapshot_stream_mor_with_log_files() -> Result<()> {
            // Test MOR table with log files in snapshot mode (non read-optimized)
            // so streaming falls back to collect+merge.
            let base_url = SampleTable::V9TimebasedkeygenNonhivestyle.url_to_mor_avro();
            let hudi_table = open_table(base_url.path()).await?;

            let file_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
            assert!(
                file_slices
                    .iter()
                    .any(|file_slice| file_slice.has_log_file()),
                "Expected at least one MOR file slice with log files"
            );

            // This table's log records carry a decimal and a timestamp. Both used
            // to stop the read — the decimal had no Avro-to-Arrow conversion, and
            // the timestamp came back without the UTC zone its parquet base file
            // has, so the two could not be concatenated. This asserted that
            // failure; it now asserts the read.
            let options = ReadOptions::new();
            let stream = hudi_table.read_stream(&options).await?;
            let batches = collect_stream_batches(stream).await?;
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert!(rows > 0, "MOR log-file streaming read returned no rows");
            Ok(())
        }

        #[tokio::test]
        async fn test_read_snapshot_stream_mor_read_optimized() -> Result<()> {
            let base_url = SampleTable::V9TimebasedkeygenNonhivestyle.url_to_mor_avro();
            let hudi_table = open_table(base_url.path()).await?;

            let options = read_optimized_options();
            let stream = hudi_table.read_stream(&options).await?;
            let batches = collect_stream_batches(stream).await?;

            assert!(!batches.is_empty(), "Should produce batches from MOR table");
            let rows = txn_rows(&batches);
            assert_eq!(rows.len(), 7, "Should have 7 rows in read-optimized mode");
            assert!(
                rows.iter().any(|(txn_id, _, _)| txn_id == "TXN-006"),
                "Expected record inserted after compaction to be present"
            );
            Ok(())
        }
    }

    /// A METADATA_ONLY bootstrap leaves the data columns in the source dataset,
    /// which this crate does not read, so every read reaching a slice whose base
    /// file is still a bootstrap skeleton is refused. A file group rewritten into
    /// a new base file since the bootstrap holds ordinary data and stays
    /// readable; one with only a log file over its skeleton does not.
    mod metadata_only_bootstrap {
        use super::*;
        use arrow_array::Array;
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int64Type;
        use futures::TryStreamExt;
        use hudi_core::timeline::EARLIEST_START_TIMESTAMP;

        type Row = (Option<String>, Option<i64>);

        fn rows(batches: &[RecordBatch]) -> Vec<Row> {
            let mut rows: Vec<Row> = batches
                .iter()
                .flat_map(|b| {
                    let ids = b.column_by_name("id").unwrap().as_string::<i32>();
                    let vs = b.column_by_name("v").unwrap().as_primitive::<Int64Type>();
                    (0..b.num_rows())
                        .map(|i| {
                            (
                                ids.is_valid(i).then(|| ids.value(i).to_string()),
                                vs.is_valid(i).then(|| vs.value(i)),
                            )
                        })
                        .collect::<Vec<_>>()
                })
                .collect();
            rows.sort();
            rows
        }

        fn assert_refused(result: Result<Vec<RecordBatch>>, read: &str, format: TableFormat) {
            match result {
                Err(CoreError::Unsupported(msg)) => assert!(
                    msg.contains("bootstrap skeleton"),
                    "{read} on {format:?}: the error must say why: {msg}"
                ),
                Err(e) => panic!("{read} on {format:?}: expected Unsupported, got {e:?}"),
                Ok(batches) => panic!(
                    "{read} on {format:?} must be refused, but returned {:?}",
                    rows(&batches)
                ),
            }
        }

        #[tokio::test]
        async fn skeleton_slices_are_refused_and_rewritten_ones_read() {
            let fixture = SampleTable::V9MetadataOnlyBootstrap;
            for &format in fixture.available_formats() {
                let table = Table::new(&fixture.path(format)).await.unwrap();
                let commits = &table.get_timeline().completed_commits;
                assert_eq!(commits[0].requested_time, "00000000000001");
                let bootstrapped = commits[0].completion_time.clone().unwrap();
                let us = || {
                    ReadOptions::new()
                        .with_filters([("region", "=", "us")])
                        .unwrap()
                };
                let incremental_after_bootstrap = || {
                    ReadOptions::new()
                        .with_query_type(QueryType::Incremental)
                        .with_start_timestamp(&bootstrapped)
                };

                // The table-level guard names the file group, before any read.
                match table.read(&ReadOptions::new()).await {
                    Err(CoreError::Unsupported(msg)) => assert!(
                        msg.contains("file group '"),
                        "snapshot on {format:?}: expected the table-level refusal: {msg}"
                    ),
                    other => panic!("snapshot on {format:?}: expected Unsupported, got {other:?}"),
                }
                let stream = match table.read_stream(&ReadOptions::new()).await {
                    Ok(stream) => stream.try_collect::<Vec<_>>().await,
                    Err(e) => Err(e),
                };
                assert_refused(stream, "streaming snapshot", format);
                assert_refused(
                    table
                        .get_file_slices(&ReadOptions::new())
                        .await
                        .map(|_| Vec::new()),
                    "get_file_slices",
                    format,
                );
                assert_refused(
                    table
                        .read(&ReadOptions::new().with_as_of_timestamp(&bootstrapped))
                        .await,
                    "time travel",
                    format,
                );
                assert_refused(
                    table
                        .read(
                            &ReadOptions::new()
                                .with_query_type(QueryType::Incremental)
                                .with_start_timestamp(EARLIEST_START_TIMESTAMP),
                        )
                        .await,
                    "incremental over the bootstrap",
                    format,
                );

                let rewritten = vec![(Some("a".to_string()), Some(10))];
                match format {
                    TableFormat::Cow => {
                        assert_eq!(rows(&table.read(&us()).await.unwrap()), rewritten);
                        assert_eq!(
                            rows(&table.read(&incremental_after_bootstrap()).await.unwrap()),
                            rewritten
                        );
                        assert_eq!(table.get_file_slices(&us()).await.unwrap().len(), 1);
                    }
                    _ => {
                        assert_refused(table.read(&us()).await, "log over a skeleton", format);
                        assert_refused(
                            table.read(&incremental_after_bootstrap()).await,
                            "incremental log over a skeleton",
                            format,
                        );
                    }
                }
            }
        }
    }
}

/// Test module for streaming read APIs.
/// These tests verify the streaming versions of snapshot and file slice reads.
mod streaming_queries {
    use super::*;
    use futures::StreamExt;
    use hudi_core::table::ReadOptions;

    #[tokio::test]
    async fn test_read_snapshot_stream_empty_table() -> Result<()> {
        for base_url in SampleTable::V6Empty.urls() {
            let hudi_table = Table::new(base_url.path()).await?;
            let options = ReadOptions::new();
            let stream = hudi_table.read_stream(&options).await?;
            let batches = collect_stream_batches(stream).await?;
            assert!(batches.is_empty(), "Empty table should produce no batches");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_read_snapshot_stream_basic() -> Result<()> {
        for base_url in SampleTable::V6Nonpartitioned.urls() {
            let hudi_table = Table::new(base_url.path()).await?;
            let options = ReadOptions::new();
            let stream = hudi_table.read_stream(&options).await?;
            let batches = collect_stream_batches(stream).await?;

            assert!(!batches.is_empty(), "Should produce at least one batch");

            // Concatenate batches and verify data
            let schema = &batches[0].schema();
            let records = concat_batches(schema, &batches)?;

            let sample_data = SampleTable::sample_data_order_by_id(&records);
            assert_eq!(
                sample_data,
                vec![
                    (1, "Alice", false),
                    (2, "Bob", false),
                    (3, "Carol", true),
                    (4, "Diana", true),
                ]
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_read_snapshot_stream_with_batch_size() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        let options = ReadOptions::new().with_batch_size(1)?;
        let stream = hudi_table.read_stream(&options).await?;
        let batches = collect_stream_batches(stream).await?;

        assert_batch_size_respected(&batches, 1, 4, "V6 snapshot stream batch_size=1");
        Ok(())
    }

    #[tokio::test]
    async fn test_read_snapshot_stream_with_partition_filters() -> Result<()> {
        let base_url = SampleTable::V6ComplexkeygenHivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        let options = ReadOptions::new().with_filters([
            ("byteField", ">=", "10"),
            ("byteField", "<", "20"),
            ("shortField", "!=", "100"),
        ])?;
        let stream = hudi_table.read_stream(&options).await?;
        let batches = collect_stream_batches(stream).await?;

        assert!(
            !batches.is_empty(),
            "Should produce at least one batch for the given partition filters"
        );
        let schema = &batches[0].schema();
        let records = concat_batches(schema, &batches)?;

        let sample_data = SampleTable::sample_data_order_by_id(&records);
        assert_eq!(sample_data, vec![(1, "Alice", false), (3, "Carol", true),]);
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_stream_basic() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        // Get file slices first
        let file_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
        assert!(
            !file_slices.is_empty(),
            "Should have at least one file slice"
        );

        let fg_reader = hudi_table
            .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
            .await?;
        let options = ReadOptions::new();
        let file_slice = &file_slices[0];
        let expected = fg_reader.read_file_slice(file_slice, &options).await?;
        let stream = fg_reader
            .read_file_slice_stream(file_slice, &options)
            .await?;
        let batches = collect_stream_batches(stream).await?;

        assert!(!batches.is_empty(), "Should produce at least one batch");
        assert_eq!(
            sample_rows(&[expected])?,
            sample_rows(&batches)?,
            "file-slice streaming should match eager file-slice read"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_stream_with_batch_size() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        let file_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
        let file_slice = &file_slices[0];

        let fg_reader = hudi_table
            .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
            .await?;
        let options = ReadOptions::new().with_batch_size(1)?;
        let stream = fg_reader
            .read_file_slice_stream(file_slice, &options)
            .await?;
        let batches = collect_stream_batches(stream).await?;

        assert_batch_size_respected(&batches, 1, 4, "V6 file-slice stream batch_size=1");
        Ok(())
    }

    #[tokio::test]
    async fn test_read_snapshot_stream_mor_with_log_files() -> Result<()> {
        // Test MOR table with log files - should still work (falls back to collect+merge)
        let base_url = QuickstartTripsTable::V6Trips8I1U.url_to_mor_avro();
        let hudi_table = Table::new(base_url.path()).await?;

        let options = ReadOptions::new();
        let file_slices = hudi_table.get_file_slices(&options).await?;
        let stream = hudi_table.read_stream(&options).await?;
        let batches = collect_stream_batches(stream).await?;

        assert!(!batches.is_empty(), "Should produce batches from MOR table");
        assert_eq!(
            batches.len(),
            file_slices.len(),
            "MOR snapshot stream should emit one merged batch per file slice"
        );
        // Verify total row count
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 8, "Should have 8 rows (8 inserts)");
        Ok(())
    }

    #[tokio::test]
    async fn test_read_stream_incremental_returns_unsupported() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        let err = match hudi_table
            .read_stream(&ReadOptions::new().with_query_type(QueryType::Incremental))
            .await
        {
            Ok(_) => panic!("incremental streaming should be unsupported"),
            Err(err) => err,
        };

        assert!(
            matches!(err, CoreError::Unsupported(_)),
            "expected Unsupported for incremental streaming, got: {err}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_read_snapshot_stream_with_projection() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        // Only request id and name columns (not isActive)
        let options = ReadOptions::new().with_projection(["id", "name"]);
        let stream = hudi_table.read_stream(&options).await?;
        let batches = collect_stream_batches(stream).await?;

        assert!(!batches.is_empty(), "Should produce at least one batch");

        // Verify only projected columns are returned
        let schema = &batches[0].schema();
        assert_eq!(schema.fields().len(), 2, "Should only have 2 columns");
        assert!(
            schema.field_with_name("id").is_ok(),
            "Should have id column"
        );
        assert!(
            schema.field_with_name("name").is_ok(),
            "Should have name column"
        );
        assert!(
            schema.field_with_name("isActive").is_err(),
            "Should NOT have isActive column"
        );

        // Verify row count is still correct
        let records = concat_batches(schema, &batches)?;
        assert_eq!(records.num_rows(), 4, "Should have all 4 rows");
        Ok(())
    }

    #[tokio::test]
    async fn test_read_snapshot_stream_with_non_partition_filter() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        // Filter on a non-partition column. The filter applies as a row mask
        // during reading even though file pruning can't use it.
        let options = ReadOptions::new().with_filters([("isActive", "=", "true")])?;

        let stream = hudi_table.read_stream(&options).await?;
        let batches = collect_stream_batches(stream).await?;

        assert!(!batches.is_empty(), "Should produce at least one batch");

        let schema = &batches[0].schema();
        let records = concat_batches(schema, &batches)?;

        // Should only have Carol and Diana (isActive = true)
        let sample_data = SampleTable::sample_data_order_by_id(&records);
        assert_eq!(sample_data, vec![(3, "Carol", true), (4, "Diana", true)]);
        Ok(())
    }

    #[tokio::test]
    async fn test_read_snapshot_stream_with_projection_and_filter() -> Result<()> {
        use arrow::array::Int32Array;

        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        // Project only id and isActive, filter where isActive = true
        let options = ReadOptions::new()
            .with_projection(["id", "isActive"])
            .with_filters([("isActive", "=", "true")])?;

        let stream = hudi_table.read_stream(&options).await?;
        let batches = collect_stream_batches(stream).await?;

        assert!(!batches.is_empty(), "Should produce at least one batch");

        // Verify only projected columns
        let schema = &batches[0].schema();
        assert_eq!(schema.fields().len(), 2, "Should only have 2 columns");
        assert!(schema.field_with_name("id").is_ok());
        assert!(schema.field_with_name("isActive").is_ok());
        assert!(schema.field_with_name("name").is_err());

        // Verify filtered rows (only active users: Carol=3, Diana=4)
        let records = concat_batches(schema, &batches)?;
        assert_eq!(records.num_rows(), 2, "Should have 2 rows");

        let ids = records
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let id_values: Vec<i32> = ids.iter().flatten().collect();
        assert!(id_values.contains(&3) && id_values.contains(&4));
        Ok(())
    }

    #[tokio::test]
    async fn test_read_snapshot_stream_filter_column_not_in_projection() -> Result<()> {
        use arrow::array::Int32Array;

        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        // Filter on `isActive` but project only `id` (filter column NOT projected).
        // The filter must still apply at row level — implementation augments the
        // read projection internally with filter columns, then projects down.
        let options = ReadOptions::new()
            .with_projection(["id"])
            .with_filters([("isActive", "=", "true")])?;

        let stream = hudi_table.read_stream(&options).await?;
        let batches = collect_stream_batches(stream).await?;

        let schema = &batches[0].schema();
        assert_eq!(schema.fields().len(), 1);
        assert!(schema.field_with_name("id").is_ok());
        assert!(schema.field_with_name("isActive").is_err());

        let records = concat_batches(schema, &batches)?;
        assert_eq!(
            records.num_rows(),
            2,
            "filter must drop rows even when filter column is not projected"
        );

        let ids = records
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let id_values: Vec<i32> = ids.iter().flatten().collect();
        assert!(id_values.contains(&3) && id_values.contains(&4));
        Ok(())
    }

    #[tokio::test]
    async fn test_read_snapshot_stream_with_as_of_timestamp() -> Result<()> {
        // Cross-validate streaming time-travel against the eager API. The
        // fixture intentionally has fewer rows at the first commit than at the
        // latest commit, so a stream that silently reads latest would diverge.
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;
        let first_commit = hudi_table
            .get_timeline()
            .get_completed_commits(false)
            .await?
            .first()
            .map(|i| i.requested_time.to_string())
            .expect("table must have at least one commit");
        let options = ReadOptions::new().with_as_of_timestamp(&first_commit);

        let eager = hudi_table.read(&options).await?;
        let eager_rows = sample_rows(&eager)?;

        let latest = hudi_table.read(&ReadOptions::new()).await?;
        let latest_rows = sample_rows(&latest)?;

        let stream = hudi_table.read_stream(&options).await?;
        let stream_batches = collect_stream_batches(stream).await?;
        let stream_rows = sample_rows(&stream_batches)?;

        assert_eq!(eager_rows.len(), 3, "first commit should have 3 rows");
        assert_ne!(
            eager_rows.len(),
            latest_rows.len(),
            "fixture must differ between first commit and latest snapshot"
        );
        assert_eq!(eager_rows, stream_rows);
        Ok(())
    }

    #[tokio::test]
    async fn test_filter_on_unknown_column_errors() -> Result<()> {
        // A typo on a filter column should error rather than silently no-op,
        // across all three dispatch paths (eager snapshot, eager incremental,
        // streaming snapshot). Streaming surfaces the error synchronously,
        // before the stream is constructed, so callers don't have to poll.
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;
        let options = ReadOptions::new().with_filters([("rider_idd", "=", "x")])?;

        let snapshot_err = hudi_table.read(&options).await.unwrap_err();
        assert!(
            snapshot_err.to_string().contains("rider_idd"),
            "snapshot error should mention the bad column, got: {snapshot_err}"
        );

        let incremental_err = hudi_table
            .read(&options.clone().with_query_type(QueryType::Incremental))
            .await
            .unwrap_err();
        assert!(
            incremental_err.to_string().contains("rider_idd"),
            "incremental error should mention the bad column, got: {incremental_err}"
        );

        match hudi_table.read_stream(&options).await {
            Ok(_) => panic!("read_stream must surface the typo synchronously"),
            Err(e) => assert!(
                e.to_string().contains("rider_idd"),
                "stream error should mention the bad column, got: {e}"
            ),
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_file_group_reader_filter_on_unknown_column_errors() -> Result<()> {
        // FileGroupReader-direct reads bypass table-level filter validation; the
        // reader must reject typoed filter fields itself rather than silently
        // skipping them in `filters_to_row_mask`.
        use hudi_core::file_group::reader::FileGroupReader;
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;
        let file_slice = hudi_table.get_file_slices(&ReadOptions::new()).await?[0].clone();
        let reader =
            FileGroupReader::new_with_options(base_url.path(), std::iter::empty::<(&str, &str)>())
                .await?;
        let options = ReadOptions::new().with_filters([("rider_idd", "=", "x")])?;

        let eager_err = reader
            .read_file_slice(&file_slice, &options)
            .await
            .unwrap_err();
        assert!(
            eager_err.to_string().contains("rider_idd"),
            "eager error should mention the bad column, got: {eager_err}"
        );

        // Streaming validates lazily on the first batch.
        let stream = reader.read_file_slice_stream(&file_slice, &options).await?;
        let mut stream_err = None;
        let mut s = stream;
        while let Some(result) = s.next().await {
            if let Err(e) = result {
                stream_err = Some(e);
                break;
            }
        }
        let stream_err = stream_err.expect("streaming must surface the typo as an error");
        assert!(
            stream_err.to_string().contains("rider_idd"),
            "stream error should mention the bad column, got: {stream_err}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_file_group_reader_stream_projection_widens_for_commit_time_filter() -> Result<()>
    {
        // Regression: when commit-time filtering is active (StartTimestamp set
        // and PopulatesMetaFields true), the streaming path must widen the parquet read
        // projection to include `_hoodie_commit_time` even if the user's projection
        // omits it. The widened column is dropped by the existing final-projection step
        // so the user-visible schema still matches `options.projection`.
        use hudi_core::file_group::reader::FileGroupReader;
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;
        let file_slice = hudi_table.get_file_slices(&ReadOptions::new()).await?[0].clone();
        let reader = FileGroupReader::new_with_options(
            base_url.path(),
            [(HudiReadConfig::StartTimestamp.as_ref(), "0")],
        )
        .await?;
        let options = ReadOptions::new().with_projection(["id"]);

        let stream = reader.read_file_slice_stream(&file_slice, &options).await?;
        let batches = collect_stream_batches(stream).await?;

        assert!(!batches.is_empty(), "should produce at least one batch");
        let schema = batches[0].schema();
        assert_eq!(
            schema.fields().len(),
            1,
            "projection should narrow to one column"
        );
        assert_eq!(schema.field(0).name(), "id");
        Ok(())
    }

    #[tokio::test]
    async fn test_read_snapshot_stream_projection_invalid_column() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        // Request a non-existent column
        let options = ReadOptions::new().with_projection(["id", "nonexistent_column"]);
        let mut stream = hudi_table.read_stream(&options).await?;

        // Error occurs when polling the stream (lazy evaluation)
        let mut found_error = false;
        while let Some(result) = stream.next().await {
            match result {
                Ok(_) => {}
                Err(err) => {
                    assert!(
                        err.to_string().contains("nonexistent_column"),
                        "Error should mention the invalid column name, got: {err}"
                    );
                    found_error = true;
                    break;
                }
            }
        }
        assert!(
            found_error,
            "Should have encountered an error for non-existent column"
        );
        Ok(())
    }

    /// Regression: filters on Hudi meta fields (e.g. `_hoodie_record_key`) must
    /// be accepted by the table-level validation. Returned batches include meta
    /// fields, and the row-level mask applies the filter against them.
    #[tokio::test]
    async fn test_table_read_accepts_meta_field_filter() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        // _hoodie_record_key is in the returned batch but not in the data
        // schema. A typo'd column name should still error.
        let options = ReadOptions::new().with_filters([(
            hudi_core::metadata::meta_field::MetaField::RecordKey.as_ref(),
            "!=",
            "",
        )])?;
        let batches = hudi_table.read(&options).await?;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert!(total_rows > 0, "meta-field filter should match real keys");

        let typo = ReadOptions::new().with_filters([("_hoodie_record_keyy", "!=", "")])?;
        let err = hudi_table.read(&typo).await.unwrap_err();
        assert!(
            err.to_string().contains("_hoodie_record_keyy"),
            "typo'd filter should still fail validation; got: {err}"
        );
        Ok(())
    }

    /// Regression: `with_batch_size(0)` must error at the builder so callers
    /// catch the misuse synchronously, not when the parquet stream reader
    /// silently yields zero rows.
    #[tokio::test]
    async fn test_batch_size_zero_errors() -> Result<()> {
        let err = ReadOptions::new().with_batch_size(0).unwrap_err();
        assert!(
            err.to_string().contains("must be > 0"),
            "expected validation error for batch_size=0, got: {err}"
        );
        Ok(())
    }

    /// Both reader versions return the same rows when streamed, and differ in
    /// shape.
    ///
    /// Version 2 emits one chunk per base-source batch plus a tail chunk for
    /// log-only inserts, so peak memory tracks a row group rather than the file.
    /// Version 1 sorts and de-duplicates whole batches at once, has no
    /// incremental form, and yields the slice as a single batch.
    ///
    /// Deliberately does NOT assert a chunk count for version 2. Its cadence
    /// follows the base read's own batch size, not `batch_size` —
    /// `FileGroupMergeStream::new_buffered` no longer takes one. These fixtures
    /// are a single row group smaller than that bound, so one chunk is the
    /// correct answer for them, and asserting more would pin the fixture's
    /// size rather than the reader's behavior.
    ///
    /// What is worth pinning here is that splitting the read into batches does
    /// not change what comes back: nothing else at table level compares the
    /// streaming output against the eager output row for row.
    #[tokio::test]
    async fn test_streaming_agrees_with_eager_on_both_reader_versions() -> Result<()> {
        let base_url = QuickstartTripsTable::MorLayoutCorruptTailBlock.url_to_mor_avro();
        let hudi_table = Table::new(base_url.path()).await?;

        // One file slice, so batch counts describe one merged slice and not a
        // chain of several.
        let slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
        assert_eq!(slices.len(), 1, "expected a single-slice fixture");

        // Read-optimized is its own axis, not a variation on the same code: the
        // eager path hands version 2 an empty log list and merges through its
        // engine, while the streaming path returns before the version is
        // consulted and reads the base file directly. Nothing else compares the
        // *values* those two produce.
        for (reader_version, read_optimized) in
            [("2", false), ("1", false), ("2", true), ("1", true)]
        {
            let mut options = ReadOptions::new()
                .with_hudi_option(
                    HudiReadConfig::FileGroupReaderVersion.as_ref(),
                    reader_version,
                )
                .with_batch_size(2)?;
            if read_optimized {
                options =
                    options.with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true");
            }

            let eager = hudi_table.read(&options).await?;
            let eager_schema = eager[0].schema();
            let eager = concat_batches(&eager_schema, &eager)?;

            let streamed = collect_stream_batches(hudi_table.read_stream(&options).await?).await?;
            assert!(
                !streamed.is_empty(),
                "reader version '{reader_version}' (read-optimized {read_optimized}): \
                 streaming a non-empty slice must yield batches"
            );
            let streamed = concat_batches(&streamed[0].schema(), &streamed)?;

            assert_eq!(
                streamed.num_rows(),
                eager.num_rows(),
                "reader version '{reader_version}' (read-optimized {read_optimized}): \
                 streaming and eager row counts must agree"
            );
            assert_eq!(
                format!("{:?}", streamed.columns()),
                format!("{:?}", eager.columns()),
                "reader version '{reader_version}' (read-optimized {read_optimized}): \
                 streaming must return the same values as the eager read"
            );

            if reader_version == "1" && !read_optimized {
                let n = collect_stream_batches(hudi_table.read_stream(&options).await?)
                    .await?
                    .len();
                assert_eq!(
                    n, 1,
                    "version 1 has no incremental merge, so it yields the \
                     slice as one batch; got {n}"
                );
            }
        }
        Ok(())
    }
}

/// Regression tests: manual `get_file_slices` + `create_file_group_reader_with_options`
/// + `read_file_slice` must produce the same results as `table.read()`.
///
/// Before the fix, `create_file_group_reader_with_options` passed caller options
/// directly to `FileGroupReader` without resolving `AsOfTimestamp` → `EndTimestamp`
/// (snapshot) or filling default `StartTimestamp` / `EndTimestamp` (incremental).
/// For MOR non-read-optimized time-travel, log files could be read without the
/// intended upper bound.
mod manual_reader_matches_table_read {
    use super::*;
    use arrow::compute::concat_batches;

    async fn read_via_manual_reader(
        table: &Table,
        options: &ReadOptions,
    ) -> Result<Vec<RecordBatch>> {
        let file_slices = table.get_file_slices(options).await?;
        let fg_reader = table
            .create_file_group_reader_with_options(
                Some(options),
                std::iter::empty::<(&str, &str)>(),
            )
            .await?;
        let batches = futures::future::try_join_all(
            file_slices
                .iter()
                .map(|f| fg_reader.read_file_slice(f, options)),
        )
        .await?;
        Ok(batches)
    }

    #[tokio::test]
    async fn test_mor_time_travel_manual_reader_matches_table_read() -> Result<()> {
        let base_url = QuickstartTripsTable::V6Trips8I1U.url_to_mor_avro();
        let hudi_table = Table::new(base_url.path()).await?;

        let first_commit = hudi_table
            .timeline
            .completed_commits
            .iter()
            .map(|i| i.requested_time.as_str())
            .next()
            .expect("V6Trips8I1U should have at least one commit");

        let options = ReadOptions::new().with_as_of_timestamp(first_commit);

        let expected = hudi_table.read(&options).await?;
        let actual = read_via_manual_reader(&hudi_table, &options).await?;

        let expected_schema = &expected[0].schema();
        let expected_batch = concat_batches(expected_schema, &expected)?;
        let actual_schema = &actual[0].schema();
        let actual_batch = concat_batches(actual_schema, &actual)?;

        assert_eq!(
            expected_batch.num_rows(),
            actual_batch.num_rows(),
            "MOR time-travel: manual reader should return same row count as table.read()"
        );

        let mut expected_riders = QuickstartTripsTable::uuid_rider_and_fare(&expected_batch);
        let mut actual_riders = QuickstartTripsTable::uuid_rider_and_fare(&actual_batch);
        expected_riders.sort_unstable_by_key(|(uuid, _, _)| uuid.clone());
        actual_riders.sort_unstable_by_key(|(uuid, _, _)| uuid.clone());
        assert_eq!(
            expected_riders, actual_riders,
            "MOR time-travel: manual reader data should match table.read() data"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_incremental_with_explicit_range_manual_reader_matches_table_read() -> Result<()> {
        let base_url = SampleTable::V9NonpartitionedRollback.url_to_mor_avro();
        let hudi_table = Table::new(base_url.path()).await?;

        let deltacommits: Vec<_> = hudi_table
            .timeline
            .get_completed_deltacommits(false)
            .await?;
        assert!(deltacommits.len() >= 2);
        let first_commit = &deltacommits[0].requested_time;
        let second_commit = &deltacommits[1].requested_time;

        let options = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp("19700101000000000")
            .with_end_timestamp(first_commit.as_str());

        let expected = hudi_table.read(&options).await?;
        let actual = read_via_manual_reader(&hudi_table, &options).await?;

        assert_eq!(
            txn_rows(&expected),
            txn_rows(&actual),
            "incremental (explicit range up to first commit): rows must match"
        );

        let options = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp(first_commit.as_str())
            .with_end_timestamp(second_commit.as_str());

        let expected = hudi_table.read(&options).await?;
        let actual = read_via_manual_reader(&hudi_table, &options).await?;

        assert_eq!(
            txn_rows(&expected),
            txn_rows(&actual),
            "incremental (first..second commit): rows must match"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_incremental_with_start_only_manual_reader_matches_table_read() -> Result<()> {
        let base_url = SampleTable::V9NonpartitionedRollback.url_to_mor_avro();
        let hudi_table = Table::new(base_url.path()).await?;

        let deltacommits: Vec<_> = hudi_table
            .timeline
            .get_completed_deltacommits(false)
            .await?;
        let first_commit = &deltacommits[0].requested_time;

        let options = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp(first_commit.as_str());

        let expected = hudi_table.read(&options).await?;
        let actual = read_via_manual_reader(&hudi_table, &options).await?;

        assert_eq!(
            txn_rows(&expected),
            txn_rows(&actual),
            "incremental (start only, end defaults to latest): rows must match"
        );

        Ok(())
    }
}

#[cfg(feature = "lance")]
mod lance_tables {
    use super::*;
    use arrow_array::{Float64Array, Int32Array, Int64Array, StringArray};
    use std::collections::HashMap;
    use url::Url;

    async fn read_lance_table(
        base_url: Url,
        projection: impl IntoIterator<Item = &'static str>,
    ) -> Result<RecordBatch> {
        let hudi_table = Table::new(base_url.path()).await?;
        let batches = hudi_table
            .read(&ReadOptions::new().with_projection(projection))
            .await?;
        let schema = batches[0].schema();
        Ok(concat_batches(&schema, &batches)?)
    }

    fn string_column<'a>(batch: &'a RecordBatch, name: &str) -> &'a StringArray {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
    }

    fn int64_column<'a>(batch: &'a RecordBatch, name: &str) -> &'a Int64Array {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
    }

    fn float64_column<'a>(batch: &'a RecordBatch, name: &str) -> &'a Float64Array {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
    }

    fn sorted_string_values(batch: &RecordBatch, name: &str) -> Vec<String> {
        let values = string_column(batch, name);
        let mut strings = (0..batch.num_rows())
            .map(|row| values.value(row).to_string())
            .collect::<Vec<_>>();
        strings.sort_unstable();
        strings
    }

    fn assert_float_eq(actual: f64, expected: f64) {
        assert!(
            (actual - expected).abs() < 1e-9,
            "expected {expected}, got {actual}"
        );
    }

    fn txn_rows(batch: &RecordBatch) -> HashMap<String, (String, i64, Option<String>)> {
        let txn_ids = string_column(batch, "txn_id");
        let txn_types = string_column(batch, "txn_type");
        let txn_timestamps = int64_column(batch, "txn_ts");
        let regions = batch
            .column_by_name("region")
            .map(|column| column.as_any().downcast_ref::<StringArray>().unwrap());

        let mut rows = HashMap::new();
        for row_idx in 0..batch.num_rows() {
            rows.insert(
                txn_ids.value(row_idx).to_string(),
                (
                    txn_types.value(row_idx).to_string(),
                    txn_timestamps.value(row_idx),
                    regions.map(|column| column.value(row_idx).to_string()),
                ),
            );
        }
        rows
    }

    fn assert_lance_txn_table_rows(batch: &RecordBatch, partitioned: bool) {
        let rows = txn_rows(batch);
        let mut actual_ids = rows.keys().cloned().collect::<Vec<_>>();
        actual_ids.sort_unstable();
        assert_eq!(
            actual_ids,
            [
                "TXN-001", "TXN-003", "TXN-004", "TXN-006", "TXN-007", "TXN-008", "TXN-009",
                "TXN-010", "TXN-011", "TXN-012", "TXN-013", "TXN-014", "TXN-015", "TXN-016",
            ]
        );
        assert!(
            !rows.contains_key("TXN-002"),
            "deleted TXN-002 must be absent"
        );
        assert!(
            !rows.contains_key("TXN-005"),
            "deleted TXN-005 must be absent"
        );
        assert_eq!(rows.get("TXN-001").unwrap().0, "reversal");
        assert_eq!(rows.get("TXN-001").unwrap().1, 1700100000001);
        assert_eq!(rows.get("TXN-007").unwrap().1, 1700300000007);
        assert_eq!(rows.get("TXN-016").unwrap().0, "debit");

        if partitioned {
            let region_rows = rows
                .iter()
                .map(|(txn_id, (_, _, region))| {
                    (txn_id.as_str(), region.as_ref().unwrap().as_str())
                })
                .collect::<HashMap<_, _>>();
            assert_eq!(region_rows.get("TXN-001"), Some(&"us"));
            assert_eq!(region_rows.get("TXN-004"), Some(&"eu"));
            assert_eq!(region_rows.get("TXN-007"), Some(&"apac"));
            assert_eq!(region_rows.get("TXN-016"), Some(&"apac"));
        }
    }

    fn trips_rows(batch: &RecordBatch) -> HashMap<String, (String, f64, i64)> {
        let riders = string_column(batch, "rider");
        let drivers = string_column(batch, "driver");
        let fares = float64_column(batch, "fare");
        let timestamps = int64_column(batch, "ts");

        let mut rows = HashMap::new();
        for row_idx in 0..batch.num_rows() {
            rows.insert(
                riders.value(row_idx).to_string(),
                (
                    drivers.value(row_idx).to_string(),
                    fares.value(row_idx),
                    timestamps.value(row_idx),
                ),
            );
        }
        rows
    }

    #[tokio::test]
    async fn test_v9_lance_nonpartitioned_cow_snapshot_applies_hudi_updates_deletes_and_inserts()
    -> Result<()> {
        let batch = read_lance_table(
            SampleTable::V9LanceNonpartitioned.url_to_cow(),
            ["id", "name", "score", "updated_at"],
        )
        .await?;

        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = batch
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let scores = batch
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let updated_at = batch
            .column_by_name("updated_at")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();

        let mut rows = HashMap::new();
        for row_idx in 0..batch.num_rows() {
            rows.insert(
                ids.value(row_idx),
                (
                    names.value(row_idx).to_string(),
                    scores.value(row_idx),
                    updated_at.value(row_idx),
                ),
            );
        }

        let mut actual_ids = rows.keys().copied().collect::<Vec<_>>();
        actual_ids.sort_unstable();
        assert_eq!(actual_ids, vec![1, 2, 3, 5, 6, 7, 8, 9, 10]);
        assert!(!rows.contains_key(&4), "deleted id 4 must be absent");
        assert!(
            (rows.get(&1).unwrap().1 - 0.96).abs() < 1e-9,
            "id 1 should reflect the score update"
        );
        assert_eq!(rows.get(&1).unwrap().2, 1700100000000);
        assert!(
            (rows.get(&2).unwrap().1 - 0.93).abs() < 1e-9,
            "id 2 should reflect the score update"
        );
        assert_eq!(rows.get(&2).unwrap().2, 1700100000001);
        assert_eq!(rows.get(&9).unwrap().0, "feature-set-iota");
        assert_eq!(rows.get(&10).unwrap().0, "feature-set-kappa");

        Ok(())
    }

    #[tokio::test]
    async fn test_v9_lance_txns_nonpart_cow_snapshot_applies_updates_deletes_and_inserts()
    -> Result<()> {
        let batch = read_lance_table(
            SampleTable::V9LanceTxnsNonpart.url_to_cow(),
            ["txn_id", "txn_type", "txn_ts"],
        )
        .await?;
        assert_lance_txn_table_rows(&batch, false);
        Ok(())
    }

    #[tokio::test]
    async fn test_v9_lance_txns_simple_cow_snapshot_applies_updates_deletes_and_inserts()
    -> Result<()> {
        let batch = read_lance_table(
            SampleTable::V9LanceTxnsSimple.url_to_cow(),
            ["txn_id", "txn_type", "txn_ts", "region"],
        )
        .await?;
        assert_lance_txn_table_rows(&batch, true);
        Ok(())
    }

    #[tokio::test]
    async fn test_v9_trips_lance_cow_snapshot_applies_updates_deletes_and_inserts() -> Result<()> {
        let batch = read_lance_table(
            QuickstartTripsTable::V9TripsLance.url_to_cow(),
            ["rider", "driver", "fare", "ts"],
        )
        .await?;
        let rows = trips_rows(&batch);
        let mut riders = rows.keys().cloned().collect::<Vec<_>>();
        riders.sort_unstable();
        assert_eq!(
            riders,
            [
                "rider-A", "rider-C", "rider-D", "rider-E", "rider-G", "rider-I", "rider-J",
                "rider-K", "rider-L", "rider-M", "rider-N",
            ]
        );
        assert!(
            !rows.contains_key("rider-F"),
            "deleted rider-F must be absent"
        );
        assert_float_eq(rows.get("rider-A").unwrap().1, 0.0);
        assert_eq!(rows.get("rider-A").unwrap().2, 1695200000000);
        assert_float_eq(rows.get("rider-G").unwrap().1, 0.0);
        assert_eq!(rows.get("rider-K").unwrap().0, "driver-U");
        assert_eq!(rows.get("rider-N").unwrap().0, "driver-X");
        Ok(())
    }

    #[tokio::test]
    async fn test_v9_lance_nonhivestyle_mor_snapshot_merges_available_log_update_and_base_files()
    -> Result<()> {
        let batch = read_lance_table(
            SampleTable::V9LanceNonhivestyle.url_to_mor_avro(),
            ["event_id", "user_id", "payload", "event_ts", "event_date"],
        )
        .await?;
        let event_ids = sorted_string_values(&batch, "event_id");
        assert_eq!(
            event_ids,
            [
                "evt-001", "evt-002", "evt-003", "evt-004", "evt-005", "evt-006", "evt-007",
                "evt-008", "evt-009", "evt-010", "evt-011", "evt-012", "evt-013", "evt-014",
            ]
        );

        let event_id_col = string_column(&batch, "event_id");
        let user_id_col = string_column(&batch, "user_id");
        let payload_col = string_column(&batch, "payload");
        let event_ts_col = int64_column(&batch, "event_ts");
        let mut rows = HashMap::new();
        for row_idx in 0..batch.num_rows() {
            rows.insert(
                event_id_col.value(row_idx).to_string(),
                (
                    user_id_col.value(row_idx).to_string(),
                    payload_col.value(row_idx).to_string(),
                    event_ts_col.value(row_idx),
                ),
            );
        }

        assert_eq!(
            rows.get("evt-001").unwrap().1,
            r#"{"page": "/home", "session": "sess-abc123"}"#
        );
        assert_eq!(rows.get("evt-001").unwrap().2, 1700000000001);
        assert_eq!(rows.get("evt-002").unwrap().1, r#"{"button": "signup"}"#);
        assert_eq!(rows.get("evt-013").unwrap().0, "user-100");
        assert_eq!(rows.get("evt-014").unwrap().0, "user-101");
        Ok(())
    }

    #[tokio::test]
    async fn test_v9_trips_lance_mor_snapshot_merges_available_log_update_and_base_files()
    -> Result<()> {
        let batch = read_lance_table(
            QuickstartTripsTable::V9TripsLance.url_to_mor_avro(),
            ["rider", "driver", "fare", "ts"],
        )
        .await?;
        let rows = trips_rows(&batch);
        let mut riders = rows.keys().cloned().collect::<Vec<_>>();
        riders.sort_unstable();
        assert_eq!(
            riders,
            [
                "rider-A", "rider-C", "rider-D", "rider-E", "rider-F", "rider-G", "rider-I",
                "rider-J", "rider-M", "rider-N", "rider-O", "rider-P",
            ]
        );
        assert_float_eq(rows.get("rider-A").unwrap().1, 0.0);
        assert_eq!(rows.get("rider-A").unwrap().2, 1695200000000);
        assert_float_eq(rows.get("rider-C").unwrap().1, 27.70);
        assert_float_eq(rows.get("rider-G").unwrap().1, 43.40);
        assert_eq!(rows.get("rider-O").unwrap().0, "driver-Y");
        assert_eq!(rows.get("rider-P").unwrap().0, "driver-Z");
        Ok(())
    }

    #[tokio::test]
    async fn test_v9_lance_nonpartitioned_cow_read_uses_extension_fallback_without_format_config()
    -> Result<()> {
        // Safe because this test asks for a fresh extraction before mutating
        // hoodie.properties in place.
        let table_path = SampleTable::V9LanceNonpartitioned.path_to_cow_fresh();
        let props_path = std::path::Path::new(&table_path).join(".hoodie/hoodie.properties");
        let props = std::fs::read_to_string(&props_path).unwrap();
        let props_without_format = props
            .lines()
            .filter(|line| !line.starts_with("hoodie.table.base.file.format="))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&props_path, props_without_format).unwrap();

        let hudi_table = Table::new(&table_path).await?;
        let file_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;
        assert!(
            file_slices.iter().any(|slice| slice
                .base_file_relative_path()
                .is_ok_and(|path| path.is_some_and(|p| p.ends_with(".lance")))),
            "table listing should discover .lance base files without an explicit format config"
        );

        let batches = hudi_table
            .read(&ReadOptions::new().with_projection(["id"]))
            .await?;
        let total_rows = batches.iter().map(|batch| batch.num_rows()).sum::<usize>();
        assert_eq!(total_rows, 9);

        Ok(())
    }

    /// A Lance MOR read whose table names no base file format, served by each
    /// reader version, on both the eager and the streaming path.
    ///
    /// Version 2 resolves the base file format from the file's path. With
    /// `hoodie.table.base.file.format` stripped, the extension is the only thing
    /// that names the format — which is why this fixture discriminates and the
    /// ones that set the config do not: they pass whether or not the path
    /// reaches the resolution. With the resolution reverted to config alone,
    /// this fails with `Invalid Parquet file. Corrupt footer`.
    ///
    /// Merge-on-read rather than copy-on-write, so the log blocks merge over a
    /// Lance base file rather than the base file being returned alone. The
    /// streaming path is covered too: it reaches version 2 through a separate
    /// entry point (`read_stream`), and before this change it served Lance from
    /// version 1 collected into one batch.
    ///
    /// Every shape is compared against the others as well as against literal
    /// rows, so a shape that starts returning something different fails here
    /// rather than in whichever downstream test happens to notice.
    #[tokio::test]
    async fn test_v9_lance_nonhivestyle_mor_read_resolves_format_from_path_per_reader_version()
    -> Result<()> {
        // Safe because this asks for a fresh extraction before mutating
        // hoodie.properties in place.
        let table_path = SampleTable::V9LanceNonhivestyle.path_fresh(TableFormat::MorAvro);
        let props_path = std::path::Path::new(&table_path).join(".hoodie/hoodie.properties");
        let props = std::fs::read_to_string(&props_path).unwrap();
        assert!(
            props
                .lines()
                .any(|line| line == "hoodie.table.base.file.format=LANCE"),
            "the fixture must name LANCE before this test strips it, or stripping proves nothing"
        );
        let props_without_format = props
            .lines()
            .filter(|line| !line.starts_with("hoodie.table.base.file.format="))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&props_path, props_without_format).unwrap();

        let hudi_table = Table::new(&table_path).await?;

        /// One projected row: event id, payload, ordering value, partition value.
        /// Named so the cross-shape accumulator below reads as a list of reads
        /// rather than as nested tuples.
        type MergedRow = (String, String, i64, String);

        let mut per_shape: Vec<(String, Vec<MergedRow>)> = Vec::new();
        for reader_version in ["2", "1"] {
            let options = ReadOptions::new()
                .with_hudi_option(
                    HudiReadConfig::FileGroupReaderVersion.as_ref(),
                    reader_version,
                )
                .with_projection(["event_id", "user_id", "payload", "event_ts", "event_date"]);

            for read_path in ["eager", "streaming"] {
                let batches = if read_path == "eager" {
                    hudi_table.read(&options).await?
                } else {
                    collect_stream_batches(hudi_table.read_stream(&options).await?).await?
                };
                let schema = batches[0].schema();
                let batch = concat_batches(&schema, &batches)?;
                let shape = format!("reader version {reader_version}, {read_path}");

                assert_eq!(
                    sorted_string_values(&batch, "event_id"),
                    [
                        "evt-001", "evt-002", "evt-003", "evt-004", "evt-005", "evt-006",
                        "evt-007", "evt-008", "evt-009", "evt-010", "evt-011", "evt-012",
                        "evt-013", "evt-014",
                    ],
                    "{shape}: every key must survive the merge"
                );

                let event_id_col = string_column(&batch, "event_id");
                let payload_col = string_column(&batch, "payload");
                let event_ts_col = int64_column(&batch, "event_ts");
                let event_date_col = string_column(&batch, "event_date");
                let mut rows = (0..batch.num_rows())
                    .map(|row_idx| {
                        (
                            event_id_col.value(row_idx).to_string(),
                            payload_col.value(row_idx).to_string(),
                            event_ts_col.value(row_idx),
                            event_date_col.value(row_idx).to_string(),
                        )
                    })
                    .collect::<Vec<_>>();
                rows.sort();

                let by_id: HashMap<_, _> = rows
                    .iter()
                    .map(|(id, payload, ts, date)| (id.clone(), (payload, ts, date)))
                    .collect();
                // A log update, not a base-file value: this is what proves the
                // log blocks merged over the Lance base file rather than being
                // dropped.
                assert_eq!(
                    by_id.get("evt-001").unwrap().0,
                    r#"{"page": "/home", "session": "sess-abc123"}"#,
                    "{shape}: the log's update must win"
                );
                assert_eq!(
                    *by_id.get("evt-001").unwrap().1,
                    1700000000001,
                    "{shape}: the log's ordering value must win"
                );
                // The partition column, asserted rather than merely projected.
                // This table is non-hive-style, and a reader that null-filled the
                // column would pass every assertion above: a null renders as an
                // empty string here. Checked on every row, not one.
                assert!(
                    rows.iter().all(|(_, _, _, date)| !date.is_empty()),
                    "{shape}: no row may lose its partition column value"
                );

                per_shape.push((shape, rows));
            }
        }

        // Cross-check every shape against version 1's eager read, which is what
        // served this fixture before the change.
        let (baseline_shape, baseline) = per_shape
            .iter()
            .find(|(shape, _)| shape == "reader version 1, eager")
            .expect("version 1's eager read must be one of the shapes");
        for (shape, rows) in &per_shape {
            assert_eq!(
                rows, baseline,
                "{shape} disagrees with {baseline_shape} over a Lance base file"
            );
        }

        Ok(())
    }

    /// The same Lance MOR fixture read read-optimized, per reader version.
    ///
    /// A read-optimized read consults no merger and returns base rows, so it
    /// reaches version 2 through the base-file-only shape rather than the merge
    /// path — a different branch of the capability gate, and one that served
    /// Lance from version 1 before this change. The format config is stripped
    /// again, so the extension is the only thing naming the format.
    ///
    /// Asserted as version-1-versus-version-2 agreement rather than against
    /// literal rows: what matters is that swapping the engine under a Lance base
    /// file does not change what a read-optimized scan returns.
    #[tokio::test]
    async fn test_v9_lance_nonhivestyle_mor_read_optimized_agrees_across_reader_versions()
    -> Result<()> {
        // Safe because this asks for a fresh extraction before mutating
        // hoodie.properties in place.
        let table_path = SampleTable::V9LanceNonhivestyle.path_fresh(TableFormat::MorAvro);
        let props_path = std::path::Path::new(&table_path).join(".hoodie/hoodie.properties");
        let props = std::fs::read_to_string(&props_path).unwrap();
        let props_without_format = props
            .lines()
            .filter(|line| !line.starts_with("hoodie.table.base.file.format="))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&props_path, props_without_format).unwrap();

        let hudi_table = Table::new(&table_path).await?;

        let mut per_version = Vec::new();
        for reader_version in ["2", "1"] {
            let options = ReadOptions::new()
                .with_hudi_option(
                    HudiReadConfig::FileGroupReaderVersion.as_ref(),
                    reader_version,
                )
                .with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true")
                .with_projection(["event_id", "event_ts", "event_date"]);
            let batches = hudi_table.read(&options).await?;
            let schema = batches[0].schema();
            let batch = concat_batches(&schema, &batches)?;

            let event_id_col = string_column(&batch, "event_id");
            let event_ts_col = int64_column(&batch, "event_ts");
            let event_date_col = string_column(&batch, "event_date");
            let mut rows = (0..batch.num_rows())
                .map(|row_idx| {
                    (
                        event_id_col.value(row_idx).to_string(),
                        event_ts_col.value(row_idx),
                        event_date_col.value(row_idx).to_string(),
                    )
                })
                .collect::<Vec<_>>();
            rows.sort();
            assert!(
                !rows.is_empty(),
                "reader version {reader_version}: a read-optimized Lance read must return the \
                 base rows, or this test is vacuous"
            );
            per_version.push(rows);
        }

        assert_eq!(
            per_version[0], per_version[1],
            "the two reader versions must return the same read-optimized rows over a Lance \
             base file"
        );
        Ok(())
    }
}

/// Test module for tables with metadata table (MDT) enabled.
/// These tests verify MDT-accelerated file listing and partition normalization.
mod mdt_enabled_tables {
    use super::*;
    use hudi_core::table::partition::PartitionPruner;

    mod snapshot_queries {
        use super::*;

        /// Test reading a V9 MOR non-partitioned table with MDT enabled.
        /// Verifies:
        /// 1. Table can be read correctly via MDT file listing
        /// 2. MDT partition key normalization ("." -> "") works correctly
        /// 3. File slices are retrieved correctly from MDT
        #[tokio::test]
        async fn test_v9_nonpartitioned_with_mdt() -> Result<()> {
            let base_url = SampleTable::V9TxnsNonpartMeta.url_to_mor_avro();
            let hudi_table = Table::new(base_url.path()).await?;

            // Verify MDT is enabled
            assert!(
                hudi_table.is_metadata_table_enabled(),
                "Metadata table should be enabled"
            );

            // Get file slices - this uses MDT file listing
            let file_slices = hudi_table.get_file_slices(&ReadOptions::new()).await?;

            // Should have file slices for the non-partitioned table
            assert!(
                !file_slices.is_empty(),
                "Should have file slices from MDT listing"
            );

            // All file slices should be in the root partition (empty string)
            for fs in &file_slices {
                assert_eq!(
                    &fs.partition_path, "",
                    "Non-partitioned table should have files in root partition"
                );
            }

            Ok(())
        }

        #[tokio::test]
        async fn test_mdt_read_matches_nometa_read() -> Result<()> {
            let mdt_url = SampleTable::V9TxnsNonpartMeta.url_to_mor_avro();
            let mdt_table = Table::new(mdt_url.path()).await?;
            assert!(
                mdt_table.is_metadata_table_enabled(),
                "metadata-enabled fixture should use MDT listing"
            );

            let nometa_url = SampleTable::V9TxnsNonpartNometa.url_to_mor_avro();
            let nometa_table = Table::new(nometa_url.path()).await?;
            assert!(
                !nometa_table.is_metadata_table_enabled(),
                "nometa fixture should use storage listing"
            );

            let mdt_rows = txn_rows(&mdt_table.read(&ReadOptions::new()).await?);
            let nometa_rows = txn_rows(&nometa_table.read(&ReadOptions::new()).await?);

            assert_eq!(
                mdt_rows, nometa_rows,
                "MDT-backed read should return the same rows as storage listing"
            );
            Ok(())
        }

        /// Test MDT partition key normalization for non-partitioned tables.
        /// The metadata table stores "." as partition key, but external API should see "".
        /// For non-partitioned tables, we use a fast path that directly fetches "." without
        /// going through __all_partitions__ lookup.
        #[tokio::test]
        async fn test_v9_nonpartitioned_mdt_partition_normalization() -> Result<()> {
            let base_url = SampleTable::V9TxnsNonpartMeta.url_to_mor_avro();
            let hudi_table = Table::new(base_url.path()).await?;

            // Read MDT files partition records
            let partition_pruner = PartitionPruner::empty();
            let records = hudi_table
                .read_metadata_table_files_partition(&partition_pruner)
                .await?;

            // For non-partitioned tables, the fast path only fetches the files record.
            // __all_partitions__ is not fetched to avoid redundant HFile lookup.
            assert_eq!(
                records.len(),
                1,
                "Non-partitioned table fast path should only fetch files record"
            );

            // The files record should be keyed by "" (empty string)
            // not "." (which is the internal MDT representation)
            assert!(
                records.contains_key(""),
                "Non-partitioned table should have files record with empty string key"
            );
            assert!(
                !records.contains_key("."),
                "Non-partitioned table should NOT have files record with '.' key after normalization"
            );

            // Verify the files record has actual file entries
            let files_record = records.get("").unwrap();
            assert!(
                !files_record.files.is_empty(),
                "Files record should contain file entries"
            );

            Ok(())
        }
    }
}

/// A base file written by compaction carries records from every commit it
/// merged, so an incremental read that admits the file must still drop the
/// records outside its window.
///
/// The fixture's compacted base file holds `a@…526409`, `b@…528666` and
/// `c`/`d@…522627`. The window admits that file, but `d` has never been touched
/// inside the window and must not come back. A reader that decides per file
/// rather than per row returns it, which is the regression this pins.
///
/// Bounds are completion times, so the window opens at `c1`'s completion rather
/// than at its requested time — see [`C1_INSERT_ALL_COMPLETED`].
mod incremental_over_a_compacted_base_file {
    use super::*;

    /// `c1` inserted a, b, c and d; it completed at …524868. An incremental
    /// window bounds completion times, so starting here excludes c1 — which is
    /// what leaves `d` untouched inside the window.
    const C1_INSERT_ALL_COMPLETED: &str = "20260807223524868";
    /// Between `c`'s update completing (…530767) and `d`'s completing (…531886),
    /// so the window admits the former and not the latter without landing on
    /// either boundary.
    const AFTER_C_BEFORE_D: &str = "20260807223531000";

    async fn read_window(reader_version: &str) -> Result<Vec<(String, String, f64)>> {
        let base_url = QuickstartTripsTable::V9MorCompactedIncremental.url_to_mor_avro();
        let table = Table::new(base_url.path()).await?;

        // The reader version has to travel with the read: `Table::build` strips
        // every `hoodie.read.*` key from the table's own configs.
        let records = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(C1_INSERT_ALL_COMPLETED)
                    .with_end_timestamp(AFTER_C_BEFORE_D)
                    .with_hudi_option(
                        HudiReadConfig::FileGroupReaderVersion.as_ref(),
                        reader_version,
                    ),
            )
            .await?;
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let schema = &records[0].schema();
        let merged = concat_batches(schema, &records)?;
        let mut rows = QuickstartTripsTable::uuid_rider_and_fare(&merged);
        rows.sort_by(|l, r| l.0.cmp(&r.0));
        Ok(rows)
    }

    /// `d` sits in the compacted base file at a commit before the window opens.
    #[tokio::test]
    async fn version_two_drops_a_base_record_from_outside_the_window() -> Result<()> {
        let rows = read_window("2").await?;

        let ids: Vec<&str> = rows.iter().map(|(uuid, _, _)| uuid.as_str()).collect();
        assert_eq!(
            ids,
            vec!["a", "b", "c"],
            "the compacted base file is inside the window, but d's only commit is not"
        );
        Ok(())
    }

    /// Version 1 reaches the same answer, so the fixture pins behaviour rather
    /// than one reader's interpretation of it.
    #[tokio::test]
    async fn both_reader_versions_agree_on_the_window() -> Result<()> {
        assert_eq!(read_window("2").await?, read_window("1").await?);
        Ok(())
    }

    /// An incremental read still reads `_hoodie_commit_time` when the caller
    /// projects it away: `d` is left out only by the row-level commit time
    /// filter, which needs the column, and the column is not handed back.
    #[tokio::test]
    async fn a_projection_without_commit_time_still_drops_d() -> Result<()> {
        let base_url = QuickstartTripsTable::V9MorCompactedIncremental.url_to_mor_avro();
        let table = Table::new(base_url.path()).await?;
        let records = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(C1_INSERT_ALL_COMPLETED)
                    .with_end_timestamp(AFTER_C_BEFORE_D)
                    .with_projection(["uuid", "rider", "fare"])
                    .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2"),
            )
            .await?;
        let schema = &records[0].schema();
        let merged = concat_batches(schema, &records)?;
        let columns: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(columns, vec!["uuid", "rider", "fare"]);
        let mut rows = QuickstartTripsTable::uuid_rider_and_fare(&merged);
        rows.sort_by(|l, r| l.0.cmp(&r.0));
        assert_eq!(
            rows,
            read_window("2").await?,
            "the projected read keeps the same rows as the full one"
        );
        let ids: Vec<&str> = rows.iter().map(|(uuid, _, _)| uuid.as_str()).collect();
        assert_eq!(ids, vec!["a", "b", "c"]);
        Ok(())
    }
}

/// Incremental reads over a merge-on-read table whose delta commits only append.
///
/// Every update to a merge-on-read table writes a log file and nothing else, and
/// such a write stat records an empty `baseFile`. Reading one used to fail
/// outright with `Failed to parse file name '' for base file.`, so no
/// merge-on-read table could be read incrementally at all — unnoticed because
/// every other incremental test here reads a copy-on-write table.
mod incremental_over_append_only_delta_commits {
    use super::*;

    /// Commit 1 inserts ids 0-6, commit 2 deletes 0,1,2, commit 3 updates 4,5,6.
    const C1_INSERT: &str = "20260409002001492";
    const C3_UPDATE: &str = "20260409002003963";

    #[tokio::test]
    async fn a_log_only_delta_commit_no_longer_breaks_the_read() -> Result<()> {
        let base_url = QuickstartTripsTable::V9MorNonpart3Commits.url_to_mor_avro();
        let table = Table::new(base_url.path()).await?;

        let records = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(C1_INSERT)
                    .with_end_timestamp(C3_UPDATE),
            )
            .await?;

        let rows: usize = records.iter().map(|batch| batch.num_rows()).sum();
        assert!(
            rows > 0,
            "the window covers a delete and an update commit, so it cannot be empty"
        );
        Ok(())
    }
}

/// Incremental windows checked against what Hudi's own reader returns.
///
/// The gold files under the fixture's `gold_incremental/<window>` were produced
/// by Spark 3.5.3 / Hudi 1.2.0-SNAPSHOT reading the same table with
/// `hoodie.datasource.read.begin.instanttime` / `end.instanttime`. Comparing
/// against them checks this crate against the reference implementation rather
/// than against its own incumbent reader.
mod incremental_windows_match_hudi {
    use super::*;

    /// Both reader versions, so the comparison covers the reader being shipped
    /// as well as the one it replaces.
    const READER_VERSIONS: [&str; 2] = ["1", "2"];

    async fn read_window(reader_version: &str, start: &str, end: &str) -> Result<RecordBatch> {
        let base_url = QuickstartTripsTable::V9MorCompactedIncremental.url_to_mor_avro();
        let table = Table::new(base_url.path()).await?;
        // The reader version has to travel with the read: `Table::build` strips
        // every `hoodie.read.*` key from the table's own configs.
        let records = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(start)
                    .with_end_timestamp(end)
                    .with_hudi_option(
                        HudiReadConfig::FileGroupReaderVersion.as_ref(),
                        reader_version,
                    ),
            )
            .await?;
        if records.is_empty() {
            return Ok(RecordBatch::new_empty(std::sync::Arc::new(
                arrow_schema::Schema::empty(),
            )));
        }
        let schema = records[0].schema();
        Ok(concat_batches(&schema, &records)?)
    }

    fn gold_for(window: &str) -> Result<RecordBatch> {
        let dir = format!(
            "{}/gold_incremental/{window}",
            QuickstartTripsTable::V9MorCompactedIncremental.path_to_mor_avro()
        );
        hudi_test::gold::read_gold_parquet(&dir)
            .map_err(|e| CoreError::ReadFileSliceError(format!("gold '{window}': {e}")))
    }

    async fn assert_matches_gold(window: &str, start: &str, end: &str) -> Result<()> {
        let gold = gold_for(window)?;
        for reader_version in READER_VERSIONS {
            let actual = read_window(reader_version, start, end).await?;
            hudi_test::gold::compare_against_gold_keyed(&actual, &gold, "uuid").map_err(|e| {
                CoreError::ReadFileSliceError(format!(
                    "window '{window}', reader version '{reader_version}': {e}"
                ))
            })?;
        }
        Ok(())
    }

    /// Opens after the insert, closes on `c`'s update: `a`, `b`, `c` changed.
    #[tokio::test]
    async fn a_window_spanning_the_compaction_and_a_later_update() -> Result<()> {
        assert_matches_gold(
            "after_insert_through_c",
            "20260807223524868",
            "20260807223530767",
        )
        .await
    }

    /// Closes on the compaction: only `a` and `b` had changed by then.
    #[tokio::test]
    async fn a_window_closing_on_the_compaction() -> Result<()> {
        assert_matches_gold(
            "through_compaction",
            "20260807223524868",
            "20260807223529586",
        )
        .await
    }

    /// Regression test: a window whose bounds fall between one commit's requested and
    /// completion times must return that commit.
    ///
    /// Both readers range `(start, end]`; what they compare used to differ. Hudi
    /// compares the commit's **completion** time (…529143, inside the window, so
    /// `b` is returned); this crate compared its **requested** time (…528666,
    /// which is the window's own exclusive start, so nothing was). A commit that
    /// completes inside a window but was requested before it is the normal shape
    /// of a slow or contended write, and skipping it lost the change silently.
    #[tokio::test]
    async fn a_window_between_requested_and_completion_time_matches_hudi() -> Result<()> {
        assert_matches_gold("only_b", "20260807223528666", "20260807223529143").await?;
        let gold = gold_for("only_b")?;
        assert_eq!(gold.num_rows(), 1, "Hudi returns b for this window");
        Ok(())
    }
}

/// Incremental windows whose bounds land on a commit's requested or completion
/// time, checked against what Hudi returns for the same window.
///
/// Requires a table version 8 or later: only timeline layout v2 names completed
/// instants `{requested}_{completion}`, so only there can the two disagree.
///
/// Measured against Hudi 1.2.0-SNAPSHOT, both readers now range `(start, end]`
/// over the commit's **completion** time, so all four boundary positions agree.
///
/// They used to differ in that one input — this crate compared the *requested*
/// time — which meant they agreed only when a window's bounds fell in the gaps
/// between commits, and disagreed exactly when a bound landed between one
/// commit's requested and completion times. Hudi's config docs describe the start
/// as inclusive (`completion_time >= START_COMMIT`); the observed behaviour is
/// exclusive, which `starting_on_a_completion_time` pins.
mod incremental_window_boundaries {
    use super::*;

    /// c3 (`UPDATE b`) is the pivot: requested …723246, completed …723734.
    const C3_REQUESTED: &str = "20260808010723246";
    const C3_COMPLETED: &str = "20260808010723734";

    /// Both reader versions, so the comparison covers the reader being shipped
    /// as well as the one it replaces.
    const READER_VERSIONS: [&str; 2] = ["1", "2"];

    async fn uuids_in_window(reader_version: &str, start: &str, end: &str) -> Result<Vec<String>> {
        let base_url = QuickstartTripsTable::V8MorBoundaryWindows.url_to_mor_avro();
        let table = Table::new(base_url.path()).await?;
        // The reader version has to travel with the read: `Table::build` strips
        // every `hoodie.read.*` key from the table's own configs.
        let records = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(start)
                    .with_end_timestamp(end)
                    .with_hudi_option(
                        HudiReadConfig::FileGroupReaderVersion.as_ref(),
                        reader_version,
                    ),
            )
            .await?;
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let schema = records[0].schema();
        let merged = concat_batches(&schema, &records)?;
        let mut rows = QuickstartTripsTable::uuid_rider_and_fare(&merged);
        rows.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(rows.into_iter().map(|(uuid, _, _)| uuid).collect())
    }

    /// What Hudi returned for the same window, read from the fixture's gold.
    fn hudi_uuids(window: &str) -> Result<Vec<String>> {
        let dir = format!(
            "{}/gold_incremental/{window}",
            QuickstartTripsTable::V8MorBoundaryWindows.path_to_mor_avro()
        );
        let gold = hudi_test::gold::read_gold_parquet(&dir)
            .map_err(|e| CoreError::ReadFileSliceError(format!("gold '{window}': {e}")))?;
        let mut rows = QuickstartTripsTable::uuid_rider_and_fare(&gold);
        rows.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(rows.into_iter().map(|(uuid, _, _)| uuid).collect())
    }

    /// Neither bound touches a commit's timestamps, so requested and completion
    /// time pick the same commits and the readers agree.
    #[tokio::test]
    async fn a_window_between_commits_agrees_with_hudi() -> Result<()> {
        let hudi = hudi_uuids("between_commits")?;
        for reader_version in READER_VERSIONS {
            assert_eq!(
                uuids_in_window(reader_version, "20260808010722500", "20260808010724000").await?,
                hudi,
                "reader version '{reader_version}'"
            );
        }
        Ok(())
    }

    /// Starting on c3's *completion* time excludes c3 from both readers — Hudi
    /// because its start is exclusive on completion time, this crate because
    /// c3's requested time is earlier still. Agreement by different routes.
    #[tokio::test]
    async fn starting_on_a_completion_time_agrees_with_hudi() -> Result<()> {
        let hudi = hudi_uuids("start_on_completion")?;
        for reader_version in READER_VERSIONS {
            assert_eq!(
                uuids_in_window(reader_version, C3_COMPLETED, "20260808010725000").await?,
                hudi,
                "reader version '{reader_version}'"
            );
        }
        Ok(())
    }

    /// Regression test: starting on c3's *requested* time keeps c3, because it
    /// completed after the window opened.
    ///
    /// The window's start is exclusive on completion time, and c3's completion is
    /// strictly after its requested time — so bounding on the requested time
    /// dropped a commit Hudi returns.
    #[tokio::test]
    async fn starting_on_a_requested_time_agrees_with_hudi() -> Result<()> {
        let hudi = hudi_uuids("start_on_requested")?;
        assert_eq!(hudi, vec!["b".to_string()]);
        for reader_version in READER_VERSIONS {
            assert_eq!(
                uuids_in_window(reader_version, C3_REQUESTED, "20260808010724000").await?,
                hudi,
                "reader version '{reader_version}'"
            );
        }
        Ok(())
    }

    /// Regression test: a window from c3's requested time to its completion time
    /// contains exactly that one commit.
    ///
    /// The narrowest case of the same thing: the window brackets one commit's
    /// requested→completion span, and only completion-time bounds see it.
    #[tokio::test]
    async fn a_window_spanning_one_commit_agrees_with_hudi() -> Result<()> {
        let hudi = hudi_uuids("requested_to_completion")?;
        assert_eq!(hudi, vec!["b".to_string()]);
        for reader_version in READER_VERSIONS {
            assert_eq!(
                uuids_in_window(reader_version, C3_REQUESTED, C3_COMPLETED).await?,
                hudi,
                "reader version '{reader_version}'"
            );
        }
        Ok(())
    }
}

mod hive_style_keygen_partition_pruning {
    use super::*;

    /// Partition paths a set of file slices actually resolves to, sorted and deduplicated.
    /// Asserting on these rather than on row counts is what distinguishes real pruning from
    /// a full scan that happens to be filtered afterwards at row level.
    fn partitions_of(slices: &[hudi_core::file_group::file_slice::FileSlice]) -> Vec<String> {
        let mut p: Vec<String> = slices
            .iter()
            .map(|s| s.partition_path.clone())
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();
        p.sort();
        p
    }

    /// Day-granularity hive-style table written by Hudi 0.15.0. Its paths are
    /// `ts_str=2024-03-01`, so the reader must build the same shape to prune at all.
    ///
    /// The 0.15 writer does not persist `hoodie.keygen.timebased.timestamp.type`
    /// (it is set at write time only), so the table is opened with it supplied as
    /// a read option — without it the keygen cannot be built and the transform
    /// never engages.
    #[tokio::test]
    async fn day_granularity_selects_only_the_requested_days() -> Result<()> {
        let base_url = SampleTable::V6TimebasedkeygenHivestyleDay.url_to_cow();
        let hudi_table = Table::new_with_options(
            base_url.path(),
            [("hoodie.keygen.timebased.timestamp.type", "DATE_STRING")],
        )
        .await?;

        let all = hudi_table.get_file_slices(&ReadOptions::new()).await?;
        assert_eq!(
            partitions_of(&all),
            vec![
                "ts_str=2024-02-29",
                "ts_str=2024-03-01",
                "ts_str=2024-03-02",
                "ts_str=2024-03-03",
            ],
            "unfiltered read must see every partition the writer produced"
        );

        let opts = ReadOptions::new().with_filters([
            ("ts_str", ">=", "2024-03-01T00:00:00.000Z"),
            ("ts_str", "<", "2024-03-03T00:00:00.000Z"),
        ])?;
        let selected = hudi_table.get_file_slices(&opts).await?;

        // Partition pruning alone widens the upper bound to the boundary partition, since
        // the transform has discarded the time of day and `ts_str=2024-03-03` could still
        // hold matching rows. File-level column statistics on the source column then drop
        // that file, because its actual range does not intersect the predicate. The two
        // stages compose and the observable result is the tighter of the two.
        assert_eq!(
            partitions_of(&selected),
            vec!["ts_str=2024-03-01", "ts_str=2024-03-02"],
            "only the days holding matching rows survive"
        );

        Ok(())
    }

    /// A predicate no partition can satisfy must select nothing at all. With the
    /// transform engaged this is a genuine partition-path mismatch: the literal
    /// names 1900-01-01, no partition carries that path, and none is read.
    #[tokio::test]
    async fn impossible_predicate_selects_no_files() -> Result<()> {
        let base_url = SampleTable::V6TimebasedkeygenHivestyleDay.url_to_cow();
        let hudi_table = Table::new_with_options(
            base_url.path(),
            [("hoodie.keygen.timebased.timestamp.type", "DATE_STRING")],
        )
        .await?;

        let opts =
            ReadOptions::new().with_filters([("ts_str", "=", "1900-01-01T00:00:00.000Z")])?;
        let selected = hudi_table.get_file_slices(&opts).await?;

        assert!(
            selected.is_empty(),
            "expected no file slices, got partitions {:?}",
            partitions_of(&selected)
        );
        Ok(())
    }

    /// `output.dateformat` of `yyyy/MM/dd/HH` produces ONE hive prefix followed by nested
    /// directories, i.e. `ts_str=2024/03/01/08`: the declared field once, over the whole
    /// formatted value, and no column name derived from the format tokens.
    #[tokio::test]
    async fn hour_granularity_keeps_one_hive_prefix_over_nested_directories() -> Result<()> {
        let base_url = SampleTable::V6TimebasedkeygenHivestyleHour.url_to_cow();
        let hudi_table = Table::new_with_options(
            base_url.path(),
            [("hoodie.keygen.timebased.timestamp.type", "DATE_STRING")],
        )
        .await?;

        let all = hudi_table.get_file_slices(&ReadOptions::new()).await?;
        assert_eq!(
            partitions_of(&all),
            vec![
                "ts_str=2024/03/01/08",
                "ts_str=2024/03/01/22",
                "ts_str=2024/03/01/23",
                "ts_str=2024/03/02/00",
                "ts_str=2024/03/02/01",
            ]
        );

        let opts = ReadOptions::new().with_filters([
            ("ts_str", ">=", "2024-03-01T22:00:00.000Z"),
            ("ts_str", "<=", "2024-03-02T00:00:00.000Z"),
        ])?;
        assert_eq!(
            partitions_of(&hudi_table.get_file_slices(&opts).await?),
            vec!["ts_str=2024/03/01/22", "ts_str=2024/03/01/23"],
            "an hour range spans the day boundary; the 00 hour holds only a row at 00:05, \
             which column statistics exclude"
        );
        Ok(())
    }

    /// A 1.x-written table persists `timestamp.type` in `hoodie.properties`, so the
    /// keygen transform engages from table config alone. Its `input.dateformat` is
    /// stored through `Properties.store` as `yyyy-MM-dd'T'HH\:mm\:ss.SSSZ`; read
    /// back without unescaping, any filter on the timestamp source column would
    /// fail with `TimestampParsingError` instead of pruning.
    #[tokio::test]
    async fn v9_table_prunes_through_its_persisted_keygen_config() -> Result<()> {
        let base_url = SampleTable::V9TimebasedkeygenNonhivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;

        let all = hudi_table.get_file_slices(&ReadOptions::new()).await?;
        assert_eq!(
            partitions_of(&all),
            vec![
                "2024/01/15/10",
                "2024/01/15/11",
                "2024/01/16/09",
                "2024/01/17/14",
                "2024/01/18/16",
            ]
        );

        let opts = ReadOptions::new().with_filters([
            ("ts_str", ">=", "2024-01-16T00:00:00.000Z"),
            ("ts_str", "<", "2024-01-18T00:00:00.000Z"),
        ])?;
        // The widened bounds retain the boundary hours; file-level column
        // statistics on the source column drop their files, whose rows all fall
        // outside the predicate.
        assert_eq!(
            partitions_of(&hudi_table.get_file_slices(&opts).await?),
            vec!["2024/01/16/09", "2024/01/17/14"]
        );
        Ok(())
    }

    /// Rows returned must agree with the partitions selected, so pruning cannot be hiding a
    /// row that the predicate should have kept.
    #[tokio::test]
    async fn pruned_read_returns_exactly_the_matching_rows() -> Result<()> {
        let base_url = SampleTable::V6TimebasedkeygenHivestyleDay.url_to_cow();
        let hudi_table = Table::new_with_options(
            base_url.path(),
            [("hoodie.keygen.timebased.timestamp.type", "DATE_STRING")],
        )
        .await?;

        let opts = ReadOptions::new().with_filters([
            ("ts_str", ">=", "2024-03-01T00:00:00.000Z"),
            ("ts_str", "<", "2024-03-02T00:00:00.000Z"),
        ])?;
        let records = hudi_table.read(&opts).await?;
        let schema = records[0].schema();
        let records = concat_batches(&schema, &records)?;

        let ids = records
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .unwrap();
        let mut got: Vec<i32> = (0..ids.len()).map(|i| ids.value(i)).collect();
        got.sort();

        // Rows 1 and 2 fall on 2024-03-01; row 3 is on 2024-03-02, whose partition is
        // retained by the widened bound but whose rows the row-level filter removes.
        assert_eq!(got, vec![1, 2]);
        Ok(())
    }
}

mod schema_on_read_evolution {
    use super::*;
    use arrow_array::{Array, Float64Array, Int32Array};

    fn assert_rename_refused(result: Result<impl std::fmt::Debug>, read: &str) {
        match result {
            Err(CoreError::Unsupported(msg)) => assert!(
                msg.contains("'name'") && msg.contains("'full_name'"),
                "{read}: the error should name both column names, got: {msg}"
            ),
            other => panic!("{read}: expected the renamed column to be refused, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_renamed_column_is_refused_when_planning_a_read() -> Result<()> {
        for base_url in SampleTable::V6SchemaOnReadRename.urls() {
            let hudi_table = Table::new(base_url.path()).await?;
            let first_commit = hudi_table.timeline.completed_commits[0]
                .requested_time
                .clone();

            assert_rename_refused(
                hudi_table.get_file_slices(&ReadOptions::new()).await,
                "file slices",
            );
            // The refusal wins over an error the plan itself raises.
            assert_rename_refused(
                hudi_table
                    .get_file_slices(&ReadOptions::new().with_filters([(
                        "no_such_field",
                        "=",
                        "1",
                    )])?)
                    .await,
                "file slices with an invalid filter",
            );
            assert_rename_refused(hudi_table.read(&ReadOptions::new()).await, "snapshot");
            assert_rename_refused(
                hudi_table
                    .read(&ReadOptions::new().with_as_of_timestamp(&first_commit))
                    .await,
                "time travel",
            );
            assert_rename_refused(
                hudi_table
                    .read(
                        &ReadOptions::new()
                            .with_query_type(QueryType::Incremental)
                            .with_start_timestamp("0"),
                    )
                    .await,
                "incremental",
            );
            assert_rename_refused(
                hudi_table
                    .read_stream(&ReadOptions::new())
                    .await
                    .map(|_| ()),
                "snapshot stream",
            );
            assert_rename_refused(
                hudi_table
                    .read_metadata_table_files_partition_arrow(&[])
                    .await,
                "metadata table files partition",
            );
            // A reader the table hands out reads the same files by name. A fresh
            // table, as no plan has checked the schema history on it yet.
            assert_rename_refused(
                Table::new(base_url.path())
                    .await?
                    .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
                    .await,
                "file group reader",
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_history_of_an_uncommitted_instant_is_ignored() -> Result<()> {
        let path = SampleTable::V6SchemaOnReadAddColumn.path_to_cow_fresh();
        let history_dir = std::path::Path::new(&path).join(".hoodie/.schema");
        // A rename that a failed ALTER left behind; its instant never completed.
        std::fs::write(
            history_dir.join("29991231235959999.schemacommit"),
            r#"{"schemas":[
                {"max_column_id":7,"version_id":2,"type":"record","fields":[{"id":6,"name":"full_name","optional":true,"type":"string"}]},
                {"max_column_id":7,"version_id":1,"type":"record","fields":[{"id":6,"name":"name","optional":true,"type":"string"}]}]}"#,
        )?;
        let hudi_table = Table::new(&path).await?;
        let records = hudi_table.read(&ReadOptions::new()).await?;
        assert_eq!(records.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn test_added_column_under_schema_on_read_reads() -> Result<()> {
        let hudi_table = Table::new(&SampleTable::V6SchemaOnReadAddColumn.path_to_cow()).await?;
        let records = hudi_table.read(&ReadOptions::new()).await?;
        let batch = concat_batches(&records[0].schema(), &records)?;

        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = batch
            .column_by_name("name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let scores = batch
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let mut rows: Vec<(i32, Option<String>, Option<f64>)> = (0..batch.num_rows())
            .map(|i| {
                (
                    ids.value(i),
                    names.is_valid(i).then(|| names.value(i).to_string()),
                    scores.is_valid(i).then(|| scores.value(i)),
                )
            })
            .collect();
        rows.sort_unstable_by_key(|(id, _, _)| *id);
        assert_eq!(
            rows,
            vec![
                (1, Some("a".to_string()), None),
                (2, Some("b".to_string()), None),
                (3, Some("c".to_string()), Some(0.5)),
            ]
        );
        Ok(())
    }
}

mod schema_on_write_evolution {
    use super::*;

    async fn ids(table: &Table, filter: (&str, &str, &str)) -> Result<Vec<String>> {
        let options = ReadOptions::new().with_filters([filter])?;
        let mut ids: Vec<String> = table
            .read(&options)
            .await?
            .iter()
            .flat_map(|batch| {
                let ids = batch.column_by_name("id").unwrap();
                let ids = ids.as_any().downcast_ref::<StringArray>().unwrap();
                ids.iter().flatten().map(str::to_string).collect::<Vec<_>>()
            })
            .collect();
        ids.sort();
        Ok(ids)
    }

    /// `v` was an int when the first file group and its column stats were
    /// written (9, 50, 100) and is a string since (`"7"`); as text, "9" sorts
    /// after "100", so those stats bound nothing. Pruning reads the metadata
    /// table's column stats, or the base file footers with it disabled.
    #[tokio::test]
    async fn test_stats_written_before_int_to_string_do_not_prune() -> Result<()> {
        let zip = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../test/data/schema_evolution/int_to_string_cow.zip");
        let path = hudi_test::extract_test_table_fresh(&zip).join("int_to_string_cow");
        for metadata_enabled in ["true", "false"] {
            let table = Table::new_with_options(
                path.to_str().unwrap(),
                [("hoodie.metadata.enable", metadata_enabled)],
            )
            .await?;
            for (filter, expected) in [
                (("v", "=", "9"), vec!["k1"]),
                (("v", "=", "50"), vec!["k2"]),
                (("v", "=", "100"), vec!["k3"]),
                (("v", "=", "7"), vec!["k4"]),
                (("v", ">=", "5"), vec!["k1", "k2", "k4"]),
                (("v", "<", "2"), vec!["k3"]),
            ] {
                let ids = ids(&table, filter).await?;
                assert_eq!(ids, expected, "{filter:?}, metadata {metadata_enabled}");
            }
            // The second file group's stats were written as strings and still prune.
            let slices = table
                .get_file_slices(&ReadOptions::new().with_filters([("v", "=", "50")])?)
                .await?;
            assert_eq!(slices.len(), 1, "metadata {metadata_enabled}");
        }
        Ok(())
    }
}

/// Debezium sends a placeholder for a large (TOAST) column that an update did
/// not change. Hudi Java names that placeholder in the table config, and the
/// merge keeps the stored value.
mod postgres_debezium_tables {
    use super::*;
    use arrow::compute::concat_batches;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;

    /// Completion time of the table's first commit, the insert of `a` and `b`.
    const INSERT_COMPLETED: &str = "20261225070937174";

    fn extract(table: &str) -> String {
        let zip = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("../test/data/postgres_debezium/{table}.zip"));
        let path = hudi_test::extract_test_table_fresh(&zip).join(table);
        path.to_str().unwrap().to_string()
    }

    async fn rows(uri: &str, options: ReadOptions) -> Result<Vec<(String, i32, String)>> {
        let batches = Table::new(uri).await?.read(&options).await?;
        let batch = concat_batches(&batches[0].schema(), &batches)?;
        let ids = batch["id"].as_string::<i32>();
        let ns = batch["n"].as_primitive::<Int32Type>();
        let bigs = batch["big"].as_string::<i32>();
        let mut rows: Vec<_> = (0..batch.num_rows())
            .map(|i| (ids.value(i).into(), ns.value(i), bigs.value(i).into()))
            .collect();
        rows.sort();
        Ok(rows)
    }

    /// Reads the table with and without a projection, before and after `compact()`.
    /// `a` and `b` are the `n` and `big` that Spark returns for the same table.
    async fn check_reads_and_compact(
        table: &str,
        num_log_files: usize,
        a: (i32, &str),
        b: (i32, &str),
    ) -> Result<()> {
        let uri = &extract(table);
        let expected = vec![
            ("a".to_string(), a.0, a.1.to_string()),
            ("b".to_string(), b.0, b.1.to_string()),
        ];
        let projected = || ReadOptions::new().with_projection(["id", "n", "big"]);
        assert_eq!(rows(uri, projected()).await?, expected);
        assert_eq!(rows(uri, ReadOptions::new()).await?, expected);

        let result = Table::new(uri).await?.compact().await?;
        assert_eq!(result.num_log_files, num_log_files);
        assert_eq!(rows(uri, projected()).await?, expected);
        assert_eq!(rows(uri, ReadOptions::new()).await?, expected);
        Ok(())
    }

    #[tokio::test]
    async fn test_unavailable_value_keeps_stored_value_after_read_and_compact() -> Result<()> {
        check_reads_and_compact("postgres_debezium_mor", 1, (1, "x"), (20, "y")).await
    }

    /// The placeholder keeps the value of the log update before it, not the base row's.
    #[tokio::test]
    async fn test_unavailable_value_keeps_value_of_an_earlier_log_update() -> Result<()> {
        check_reads_and_compact("postgres_debezium_two_updates", 2, (1, "x"), (30, "y2")).await
    }

    /// The log record holding the placeholder was written before `extra` was added,
    /// so it has fewer columns than the table.
    #[tokio::test]
    async fn test_unavailable_value_keeps_stored_value_after_a_column_is_added() -> Result<()> {
        check_reads_and_compact("postgres_debezium_added_column", 2, (10, "x2"), (20, "y")).await
    }

    /// The window leaves out the insert, so the update has no stored value to
    /// keep and returns the placeholder, as Spark does.
    #[tokio::test]
    async fn test_incremental_read_of_only_the_update_returns_unavailable_value() -> Result<()> {
        let options = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp(INSERT_COMPLETED)
            .with_projection(["id", "n", "big"]);
        assert_eq!(
            rows(&extract("postgres_debezium_mor"), options).await?,
            vec![(
                "b".to_string(),
                20,
                "__debezium_unavailable_value".to_string()
            )]
        );
        Ok(())
    }
}

/// Time travel to an instant the cleaner has already cleaned.
///
/// The expected outcomes are what Hudi 1.1.1's Spark reader returns for the
/// same reads of these fixtures.
mod time_travel_over_cleaned_commits {
    use super::*;

    const CLEANED: &str = "Cleaner cleaned up the timestamp of interest";
    const NOT_RETAINED: &str =
        "Please ensure sufficient commits are retained (uncleaned and un-archived)";

    async fn commit_timestamps(hudi_table: &Table) -> Result<Vec<String>> {
        Ok(hudi_table
            .get_timeline()
            .get_completed_commits(false)
            .await?
            .into_iter()
            .map(|i| i.requested_time)
            .collect())
    }

    async fn rows_as_of(hudi_table: &Table, timestamp: &str) -> Result<Vec<(i32, String, bool)>> {
        rows_of(
            hudi_table,
            &ReadOptions::new().with_as_of_timestamp(timestamp),
        )
        .await
    }

    async fn rows_of(
        hudi_table: &Table,
        options: &ReadOptions,
    ) -> Result<Vec<(i32, String, bool)>> {
        let batches = hudi_table.read(options).await?;
        let batch = concat_batches(&batches[0].schema(), &batches)?;
        Ok(SampleTable::sample_data_order_by_id(&batch)
            .into_iter()
            .map(|(id, name, is_active)| (id, name.to_string(), is_active))
            .collect())
    }

    fn assert_refused<T: std::fmt::Debug>(result: Result<T>, expected: &str, timestamp: &str) {
        match result {
            Err(CoreError::InvalidValue(message)) if message.contains(expected) => {}
            other => panic!(
                "as of {timestamp}: expected an error containing '{expected}', got {other:?}"
            ),
        }
    }

    /// The clean after the third commit retains from that commit on and deleted
    /// id 1's base file from the first, so every earlier as-of read is refused,
    /// on each planning entry point and on both timeline layouts.
    #[tokio::test]
    async fn test_time_travel_before_earliest_commit_to_retain_errors() -> Result<()> {
        for table in [
            SampleTable::V6CleanKeepLatestCommits,
            SampleTable::V9CleanKeepLatestCommits,
        ] {
            let hudi_table = Table::new(&table.path_to_cow()).await?;
            let commits = commit_timestamps(&hudi_table).await?;
            assert_eq!(commits.len(), 3, "{table:?}");
            for timestamp in &commits[..2] {
                let options = ReadOptions::new().with_as_of_timestamp(timestamp);
                assert_refused(hudi_table.read(&options).await, CLEANED, timestamp);
                assert_refused(
                    hudi_table.get_file_slices(&options).await.map(|s| s.len()),
                    CLEANED,
                    timestamp,
                );
                assert_refused(
                    hudi_table.read_stream(&options).await.map(|_| ()),
                    CLEANED,
                    timestamp,
                );
            }
            assert_eq!(
                rows_as_of(&hudi_table, &commits[2]).await?,
                vec![
                    (1, "Alicia".to_string(), false),
                    (2, "Bob".to_string(), false)
                ],
                "{table:?}"
            );
            // A version is held to the same bound as its requested time, even
            // when the clean retains from the very next commit.
            for version in 0..2 {
                let options = ReadOptions::new().with_as_of_version(version);
                assert_refused(
                    hudi_table.read(&options).await,
                    CLEANED,
                    &format!("version {version}"),
                );
            }
            assert_eq!(
                rows_of(&hudi_table, &ReadOptions::new().with_as_of_version(2)).await?,
                rows_as_of(&hudi_table, &commits[2]).await?,
                "{table:?}"
            );
        }
        Ok(())
    }

    /// File-version cleaning records no earliest commit to retain, so only an
    /// instant before the active timeline's first commit is refused. Hudi admits
    /// the first commit itself and returns only id 2, whose base file from it
    /// survived the clean. A read as of a version is refused instead when it
    /// leaves out a commit requested before the clean, and reads in full
    /// otherwise, including a version that leaves out only a later commit.
    #[tokio::test]
    async fn test_time_travel_under_file_version_cleaning_checks_first_active_commit() -> Result<()>
    {
        let hudi_table =
            Table::new(&SampleTable::V9CleanKeepLatestFileVersions.path_to_cow()).await?;
        let commits = commit_timestamps(&hudi_table).await?;
        let before_first = (commits[0].parse::<u64>().unwrap() - 1).to_string();
        assert_refused(
            hudi_table
                .read(&ReadOptions::new().with_as_of_timestamp(&before_first))
                .await,
            NOT_RETAINED,
            &before_first,
        );
        assert_eq!(
            rows_as_of(&hudi_table, &commits[0]).await?,
            vec![(2, "Bob".to_string(), false)]
        );

        // A version is not read partially: one that leaves out a commit
        // requested before the clean is refused, and the latest reads in full.
        let last = commits.len() - 1;
        for version in 0..last {
            assert_refused(
                hudi_table
                    .read(&ReadOptions::new().with_as_of_version(version))
                    .await,
                "Cleaner may have cleaned up the file versions of interest",
                &format!("version {version}"),
            );
        }
        let latest = vec![
            (1, "Alicia".to_string(), false),
            (2, "Bob".to_string(), false),
        ];
        assert_eq!(
            rows_of(&hudi_table, &ReadOptions::new().with_as_of_version(last)).await?,
            latest
        );

        // A commit requested after the clean leaves the version before it
        // readable, since the clean saw that version's slices as the latest.
        let path = SampleTable::V9CleanKeepLatestFileVersions.path_to_cow_fresh();
        let mut writer = Table::new(&path).await?;
        let schema = std::sync::Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, true),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("isActive", arrow_schema::DataType::Boolean, true),
            arrow_schema::Field::new("longField", arrow_schema::DataType::Int64, true),
            arrow_schema::Field::new("byteField", arrow_schema::DataType::Int32, true),
        ]));
        let carol = RecordBatch::try_new(
            schema,
            vec![
                std::sync::Arc::new(arrow_array::Int32Array::from(vec![3])),
                std::sync::Arc::new(StringArray::from(vec!["Carol"])),
                std::sync::Arc::new(arrow_array::BooleanArray::from(vec![true])),
                std::sync::Arc::new(Int64Array::from(vec![3000])),
                std::sync::Arc::new(arrow_array::Int32Array::from(vec![30])),
            ],
        )
        .unwrap();
        writer.append([carol]).await?;
        let hudi_table = Table::new(&path).await?;
        for version in 0..last {
            assert_refused(
                hudi_table
                    .read(&ReadOptions::new().with_as_of_version(version))
                    .await,
                "Cleaner may have cleaned up the file versions of interest",
                &format!("version {version} after an append"),
            );
        }
        assert_eq!(
            rows_of(&hudi_table, &ReadOptions::new().with_as_of_version(last)).await?,
            latest
        );
        let mut all = latest;
        all.push((3, "Carol".to_string(), true));
        assert_eq!(
            rows_of(
                &hudi_table,
                &ReadOptions::new().with_as_of_version(last + 1)
            )
            .await?,
            all
        );
        Ok(())
    }
}

/// A custom key generator combines an identity partition field with a
/// time-derived one, so the on-disk shape is `region=eu/ts_str=2024-03-01`. The
/// reader does not transform filters through `CustomKeyGenerator` — no keygen
/// rewrite runs — but plain partition-column predicates must still prune.
///
/// The pair also pins how each table version spells `partition.fields`: version
/// 6 records bare names and persists no per-field types at all, while version 9
/// records `region:SIMPLE,ts_str:TIMESTAMP`, which must not leak the annotation
/// into schema lookups.
mod custom_keygen_partition_paths {
    use super::*;
    use hudi_core::table::{ReadOptions, Table};

    fn partitions_of(slices: &[hudi_core::file_group::file_slice::FileSlice]) -> Vec<String> {
        let mut p: Vec<String> = slices
            .iter()
            .map(|s| s.partition_path.clone())
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect();
        p.sort();
        p
    }

    async fn table_and_partitions(table: SampleTable) -> Result<(Table, Vec<String>)> {
        let base_url = table.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await?;
        let all = hudi_table.get_file_slices(&ReadOptions::new()).await?;
        let partitions = partitions_of(&all);
        Ok((hudi_table, partitions))
    }

    #[tokio::test]
    async fn identity_field_prunes_like_a_plain_partition_column() -> Result<()> {
        let (hudi_table, partitions) =
            table_and_partitions(SampleTable::V6CustomkeygenHivestyle).await?;
        assert_eq!(
            partitions,
            vec![
                "region=eu/ts_str=2024-03-01",
                "region=eu/ts_str=2024-03-02",
                "region=eu/ts_str=2024-03-03",
                "region=us/ts_str=2024-03-01",
                "region=us/ts_str=2024-03-02",
            ]
        );

        let opts = ReadOptions::new().with_filters([("region", "=", "eu")])?;
        assert_eq!(
            partitions_of(&hudi_table.get_file_slices(&opts).await?),
            vec![
                "region=eu/ts_str=2024-03-01",
                "region=eu/ts_str=2024-03-02",
                "region=eu/ts_str=2024-03-03",
            ],
            "a plain partition-column predicate prunes without any keygen rewrite"
        );
        Ok(())
    }

    #[tokio::test]
    async fn annotated_partition_field_names_still_resolve_v9() -> Result<()> {
        let (hudi_table, partitions) =
            table_and_partitions(SampleTable::V9CustomkeygenHivestyle).await?;
        assert_eq!(
            partitions,
            vec![
                "region=eu/ts_str=2024-03-01",
                "region=eu/ts_str=2024-03-02",
                "region=us/ts_str=2024-03-01",
            ]
        );

        // The `:SIMPLE`/`:TIMESTAMP` annotations must not reach the schema
        // lookup, where `region:SIMPLE` names no column of the table schema.
        let opts = ReadOptions::new().with_filters([("region", "=", "eu")])?;
        assert_eq!(
            partitions_of(&hudi_table.get_file_slices(&opts).await?),
            vec!["region=eu/ts_str=2024-03-01", "region=eu/ts_str=2024-03-02",]
        );
        Ok(())
    }

    /// `ts_str:TIMESTAMP` is written as the formatted day, while its rows hold the raw
    /// timestamp. A raw-timestamp filter therefore cannot be compared with the path and
    /// must reach the rows instead, without pruning the partition that holds them.
    #[tokio::test]
    async fn timestamp_field_filter_is_evaluated_on_rows_v9() -> Result<()> {
        let (hudi_table, _) = table_and_partitions(SampleTable::V9CustomkeygenHivestyle).await?;
        let opts =
            ReadOptions::new().with_filters([("ts_str", "=", "2024-03-01T08:00:00.000Z")])?;

        assert_eq!(
            partitions_of(&hudi_table.get_file_slices(&opts).await?).len(),
            3,
            "a filter on a TIMESTAMP field prunes no partition"
        );

        let records = hudi_table.read(&opts).await?;
        let ids: Vec<i32> = records
            .iter()
            .flat_map(|batch| hudi_test::util::get_i32_column(batch, "id"))
            .collect();
        assert_eq!(ids, vec![1]);
        Ok(())
    }
}

/// A Lance 2.0 base file stores no struct nulls: a null struct reads back as one
/// whose children are all null. In this Java-written table, whose BLOB fields are
/// all nullable, the null `reference` of an inline BLOB row is such a struct; it
/// must read as null.
#[cfg(feature = "lance")]
#[tokio::test]
async fn test_lance_base_file_restores_null_structs() {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    let zip = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../test/data/lance_blob/lance_blob_vec_cow.zip");
    let base = hudi_test::extract_test_table(&zip).join("lance_blob_vec_cow");
    let table = Table::new(base.to_str().unwrap()).await.unwrap();
    let batches = table
        .read(&ReadOptions::new().with_projection(["id", "payload"]))
        .await
        .unwrap();
    let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
    let order = arrow::compute::sort_to_indices(batch.column(0), None, None).unwrap();
    let ids = arrow::compute::take(batch.column(0), &order, None).unwrap();
    let payload = arrow::compute::take(batch.column(1), &order, None).unwrap();
    let ids: Vec<_> = ids.as_string::<i32>().iter().map(Option::unwrap).collect();
    assert_eq!(ids, ["k1", "k2", "k3", "k4", "k5", "k6", "k7"]);

    let payload = payload.as_struct();
    let data = payload.column(1).as_binary::<i32>();
    let reference = payload.column(2).as_struct();
    let offsets = reference.column(1).as_primitive::<Int64Type>();
    let lengths = reference.column(2).as_primitive::<Int64Type>();
    let inline = |row: usize| {
        (!reference.is_valid(row) && data.is_valid(row)).then(|| data.value(row).to_vec())
    };
    let out_of_line = |row: usize| {
        reference
            .is_valid(row)
            .then(|| (offsets.value(row), lengths.value(row)))
    };
    assert_eq!(inline(0), Some(b"hello".to_vec()));
    assert_eq!(inline(1), Some(vec![]));
    assert_eq!(out_of_line(2), Some((0, 10)));
    assert_eq!(out_of_line(3), Some((10, 20)));
    assert_eq!(
        inline(4),
        Some((0..2048).map(|i| (i % 256) as u8).collect())
    );
    assert_eq!(inline(5), Some((0..300).map(|i| (i % 7) as u8).collect()));
    assert_eq!(out_of_line(6), Some((1000, 3000)));
}

/// An engine's Arrow stream reader can poll a slice's stream again after it
/// ended, as one that pulls the first batch up front does for a slice whose
/// merge yields no rows. The cases read each planned slice the way such an
/// engine does, and the table through `read_stream`, and poll each stream
/// twice past its end.
mod streams_polled_past_their_end {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use hudi_core::config::table::TableTypeValue;
    use hudi_core::file_group::reader::FileGroupReader;
    use hudi_core::index::HoodieKey;
    use std::path::PathBuf;
    use std::sync::Arc;

    fn rows(keys: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("ts", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys.to_vec())),
                Arc::new(StringArray::from(vec!["1"; keys.len()])),
            ],
        )
        .unwrap()
    }

    fn hoodie_keys(keys: &[&str]) -> Vec<HoodieKey> {
        keys.iter()
            .map(|key| HoodieKey {
                record_key: key.to_string(),
                partition_path: String::new(),
            })
            .collect()
    }

    async fn create(uri: &str, table_type: TableTypeValue) -> Result<Table> {
        Table::create(uri)
            .with_table_name("t")
            .with_table_type(table_type)
            .with_record_key_fields(["id"])
            .with_ordering_fields(["ts"])
            .create()
            .await
    }

    /// Rows in `stream`, after asserting two more polls past its end return
    /// nothing.
    async fn drain_and_poll_past_end(
        mut stream: BoxStream<'static, Result<RecordBatch>>,
        what: &str,
    ) -> Result<usize> {
        let mut num_rows = 0;
        while let Some(batch) = stream.next().await {
            num_rows += batch?.num_rows();
        }
        for _ in 0..2 {
            assert!(stream.next().await.is_none(), "{what}: polled past its end");
        }
        Ok(num_rows)
    }

    /// One planned file slice: whether it has a base file and log files, and
    /// the rows its stream yields.
    #[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct SliceRows {
        has_base_file: bool,
        has_log_files: bool,
        num_rows: usize,
    }

    /// Each planned slice's rows, sorted, and the rows `read_stream` returns.
    async fn read_every_path(uri: &str) -> Result<(Vec<SliceRows>, usize)> {
        read_every_path_with(uri, []).await
    }

    async fn read_every_path_with<const N: usize>(
        uri: &str,
        hudi_options: [(&str, &str); N],
    ) -> Result<(Vec<SliceRows>, usize)> {
        let table = Table::new_with_options(uri, hudi_options).await?;
        let plan = ReadOptions::new();
        let reader = table
            .create_file_group_reader_with_options(Some(&plan), std::iter::empty::<(&str, &str)>())
            .await?;
        let slice_options = ReadOptions::new()
            .with_batch_size(2)?
            .with_projection(["ts"]);
        let mut slices = Vec::new();
        for slice in table.get_file_slices(&plan).await? {
            let stream = reader
                .read_file_slice_stream(&slice, &slice_options)
                .await?;
            slices.push(SliceRows {
                has_base_file: slice.base_file.is_some(),
                has_log_files: slice.has_log_file(),
                num_rows: drain_and_poll_past_end(stream, slice.file_id()).await?,
            });
        }
        slices.sort();
        let stream = table.read_stream(&plan).await?;
        let table_rows = drain_and_poll_past_end(stream, "read_stream").await?;
        Ok((slices, table_rows))
    }

    fn slice(has_base_file: bool, has_log_files: bool, num_rows: usize) -> SliceRows {
        SliceRows {
            has_base_file,
            has_log_files,
            num_rows,
        }
    }

    /// The shape of the engine failure: a second file group's only record
    /// deleted, which leaves its slice a base file and a delete log that merge
    /// to nothing. Compaction then drops the slice's log.
    #[tokio::test]
    async fn mor_file_group_whose_records_are_all_deleted() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = create(uri, TableTypeValue::MergeOnRead).await?;
        table.upsert([rows(&["a", "b"])]).await?;
        table.upsert([rows(&["c"])]).await?;
        table.delete_keys(hoodie_keys(&["c"])).await?;
        assert_eq!(
            read_every_path(uri).await?,
            (vec![slice(true, false, 2), slice(true, true, 0)], 2)
        );
        // Unmerged, the deleted file group's base record comes back.
        assert_eq!(
            read_every_path_with(uri, [("hoodie.datasource.merge.type", "skip_merge")]).await?,
            (vec![slice(true, false, 2), slice(true, true, 1)], 3)
        );

        table.compact().await?;
        let (slices, table_rows) = read_every_path(uri).await?;
        assert_eq!(table_rows, 2);
        assert!(slices.iter().all(|s| !s.has_log_files), "{slices:?}");
        Ok(())
    }

    /// A table with commits and no rows left: its one file group is a base
    /// file whose every record a delete log removes.
    #[tokio::test]
    async fn mor_table_whose_records_are_all_deleted() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = create(uri, TableTypeValue::MergeOnRead).await?;
        table.upsert([rows(&["a", "b"])]).await?;
        table.delete_keys(hoodie_keys(&["a", "b"])).await?;
        assert_eq!(read_every_path(uri).await?, (vec![slice(true, true, 0)], 0));
        Ok(())
    }

    /// A file group with no base file: three log files that insert k1 to k3,
    /// update k1 and delete k3.
    #[tokio::test]
    async fn mor_log_only_file_group() -> Result<()> {
        let uri = QuickstartTripsTable::MorLayoutLogOnly.path_to_mor_avro();
        assert_eq!(
            read_every_path(&uri).await?,
            (vec![slice(false, true, 2)], 2)
        );
        Ok(())
    }

    #[tokio::test]
    async fn cow_file_group_whose_records_are_all_deleted() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = create(uri, TableTypeValue::CopyOnWrite).await?;
        table.upsert([rows(&["a", "b"])]).await?;
        table.upsert([rows(&["c"])]).await?;
        table.delete_keys(hoodie_keys(&["c"])).await?;
        let (slices, table_rows) = read_every_path(uri).await?;
        assert_eq!(table_rows, 2);
        assert!(slices.iter().all(|s| !s.has_log_files), "{slices:?}");
        Ok(())
    }

    /// Lance base files, alone under copy-on-write and with logs under
    /// merge-on-read.
    #[cfg(feature = "lance")]
    #[tokio::test]
    async fn lance_base_files() -> Result<()> {
        let fixture = QuickstartTripsTable::V9TripsLance;
        for url in [fixture.url_to_cow(), fixture.url_to_mor_avro()] {
            let table = Table::new(url.path()).await?;
            let reader = table
                .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
                .await?;
            let mut slice_rows = 0;
            for slice in table.get_file_slices(&ReadOptions::new()).await? {
                let stream = reader
                    .read_file_slice_stream(&slice, &ReadOptions::new())
                    .await?;
                slice_rows += drain_and_poll_past_end(stream, slice.file_id()).await?;
            }
            let stream = table.read_stream(&ReadOptions::new()).await?;
            let table_rows = drain_and_poll_past_end(stream, "read_stream").await?;
            let expected: usize = table
                .read(&ReadOptions::new())
                .await?
                .iter()
                .map(|batch| batch.num_rows())
                .sum();
            assert!(expected > 0, "{url}");
            assert_eq!((slice_rows, table_rows), (expected, expected), "{url}");
        }
        Ok(())
    }

    /// The base file of an HFile table alone: four records, no merge.
    #[tokio::test]
    async fn hfile_base_file() -> Result<()> {
        let table_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../test/data/hfile_base_file_table")
            .canonicalize()
            .unwrap();
        let reader = FileGroupReader::new_with_options(
            table_dir.to_str().unwrap(),
            std::iter::empty::<(&str, &str)>(),
        )
        .await?;
        let stream = reader
            .read_file_slice_from_paths_stream(
                "f0000000-0000-0000-0000-000000000001-0_0-1-1_20250101000000000.hfile",
                Vec::<&str>::new(),
                &ReadOptions::new(),
            )
            .await?;
        assert_eq!(drain_and_poll_past_end(stream, "hfile").await?, 4);
        Ok(())
    }

    /// A table with no commit plans no slices, and its stream ends at once.
    #[tokio::test]
    async fn empty_table() -> Result<()> {
        for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            let table = create(uri, table_type).await?;
            assert!(table.get_file_slices(&ReadOptions::new()).await?.is_empty());
            let stream = table.read_stream(&ReadOptions::new()).await?;
            assert_eq!(drain_and_poll_past_end(stream, "read_stream").await?, 0);
        }
        Ok(())
    }
}
