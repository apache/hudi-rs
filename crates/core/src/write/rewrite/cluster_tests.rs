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

//! Scheduling a clustering, and writes around a pending one.

use std::path::Path;
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow_schema::{Field, Schema};

use super::*;
use crate::config::table::TableTypeValue;
use crate::metadata::clustering::ClusteringPlan;
use crate::write::{ClusteringOptions, CompactionOptions};

fn batch(rows: &[(&str, &str, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

/// A partitioned table of `table_type` with `options`.
async fn table_of(path: &Path, table_type: TableTypeValue, options: &[(&str, &str)]) -> Table {
    let mut builder = Table::create(path.to_str().unwrap())
        .with_table_name("t")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"]);
    for (key, value) in options {
        builder = match *key {
            "hoodie.metadata.enable" => builder.with_metadata_table_enabled(*value == "true"),
            _ => builder.with_option(*key, *value),
        };
    }
    builder.create().await.unwrap()
}

fn timeline_names(path: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(path.join(".hoodie/timeline"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with(|c: char| c.is_ascii_digit()))
        .collect();
    names.sort();
    names
}

fn requested_plan(path: &Path, instant: &str) -> ClusteringPlan {
    let bytes =
        std::fs::read(path.join(format!(".hoodie/timeline/{instant}.clustering.requested")))
            .unwrap();
    ClusteringPlan::from_requested_avro_bytes(&bytes)
        .unwrap()
        .unwrap()
}

/// With nothing to cluster no instant is written; once there is, the plan is
/// stored at a requested instant, without an inflight file or a heartbeat.
/// Its file groups are left out of the next schedule, and a write that
/// updates one is refused while a new key goes elsewhere.
#[tokio::test]
async fn test_schedule_clustering_stores_a_plan_its_file_groups_refuse_writes_to() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = table_of(dir.path(), table_type.clone(), &[]).await;
        assert_eq!(
            table
                .schedule_clustering(&ClusteringOptions::default())
                .await
                .unwrap(),
            None
        );
        assert!(timeline_names(dir.path()).is_empty());

        table
            .append([batch(&[("a", "sf", 1), ("b", "ny", 1)])])
            .await
            .unwrap();
        let instant = table
            .schedule_clustering(&ClusteringOptions::default())
            .await
            .unwrap()
            .unwrap();
        let names = timeline_names(dir.path());
        assert_eq!(
            names.last().unwrap(),
            &format!("{instant}.clustering.requested")
        );
        assert!(
            !names
                .iter()
                .any(|name| name.ends_with(".clustering.inflight"))
        );
        assert!(
            !dir.path()
                .join(crate::write::heartbeat::heartbeat_path(&instant))
                .exists()
        );
        let plan = requested_plan(dir.path(), &instant);
        let mut partitions: Vec<String> = plan
            .file_group_ids()
            .map(|(partition, _)| partition)
            .collect();
        partitions.sort();
        assert_eq!(partitions, ["city=ny", "city=sf"]);

        assert_eq!(
            table
                .schedule_clustering(&ClusteringOptions::default())
                .await
                .unwrap(),
            None
        );
        let error = table
            .upsert([batch(&[("a", "sf", 2)])])
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("in pending clustering {instant}")),
            "{table_type:?}: {error}"
        );
        table.append([batch(&[("c", "sf", 1)])]).await.unwrap();
    }
}

/// `from` copied whole into `to`.
fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A clustering plan another process stores while a direct write runs, as
/// Spark stores `{t}.clustering.requested`, is not looked for at the write's
/// completion, so the write commits: Java parity for single-writer mode, whose
/// commit runs no conflict check and whose `SparkRejectUpdateStrategy` reads
/// the pending plans only when the write starts. Catching it takes a
/// multi-writer concurrency mode, not yet implemented.
#[tokio::test]
async fn test_write_commits_past_a_plan_another_process_stored_meanwhile_as_java_single_writer() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = table_of(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    table
        .append([batch(&[("a", "sf", 1), ("b", "ny", 1)])])
        .await
        .unwrap();
    // The plan is made on a copy of the table, so this process's count of the
    // clusterings it scheduled on this table does not move.
    let elsewhere = tempfile::tempdir().unwrap();
    copy_dir(dir.path(), elsewhere.path());
    let stored = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        |location| {
            let location = location.as_ref();
            location.contains("/city=sf/") && location.ends_with(".parquet")
        },
        Box::pin({
            let (path, elsewhere, stored) = (
                dir.path().to_path_buf(),
                elsewhere.path().to_path_buf(),
                stored.clone(),
            );
            async move {
                let mut other = Table::new(elsewhere.to_str().unwrap()).await.unwrap();
                let instant = other
                    .schedule_clustering(&ClusteringOptions::default())
                    .await
                    .unwrap()
                    .unwrap();
                let name = format!("{instant}.clustering.requested");
                std::fs::copy(
                    elsewhere.join(".hoodie/timeline").join(&name),
                    path.join(".hoodie/timeline").join(&name),
                )
                .unwrap();
                *stored.lock().unwrap() = Some(instant);
            }
        }),
    );
    let mut writer = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    writer.upsert([batch(&[("a", "sf", 2)])]).await.unwrap();
    assert!(!store.is_armed());
    let clustering = stored.lock().unwrap().clone().unwrap();
    let table = Table::new(&uri).await.unwrap();
    let pending = crate::write::clustering::PendingClustering::of_listed(&table)
        .await
        .unwrap();
    let sf = table
        .get_file_slices(&ReadOptions::new())
        .await
        .unwrap()
        .into_iter()
        .find(|slice| slice.partition_path == "city=sf")
        .unwrap();
    assert_eq!(
        pending.instant_of("city=sf", sf.file_id()),
        Some(clustering.as_str())
    );
    let mut ts: Vec<i64> = table
        .read(&ReadOptions::new())
        .await
        .unwrap()
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    ts.sort();
    assert_eq!(ts, [1, 2]);
}

/// A direct write that planned before a clustering of its file group was
/// scheduled, by another handle while it wrote, is refused under its
/// completion lock as a lost race, and leaves no data file behind.
#[tokio::test]
async fn test_write_into_a_group_a_clustering_planned_meanwhile_is_refused_at_completion() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = table_of(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    table
        .append([batch(&[("a", "sf", 1), ("b", "ny", 1)])])
        .await
        .unwrap();
    let scheduled = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        |location| {
            let location = location.as_ref();
            location.contains("/city=sf/") && location.ends_with(".parquet")
        },
        Box::pin({
            let (uri, scheduled) = (uri.clone(), scheduled.clone());
            async move {
                let mut other = Table::new(&uri).await.unwrap();
                *scheduled.lock().unwrap() = other
                    .schedule_clustering(&ClusteringOptions::default())
                    .await
                    .unwrap();
            }
        }),
    );
    let mut writer = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    let error = writer.upsert([batch(&[("a", "sf", 2)])]).await.unwrap_err();
    assert!(!store.is_armed());
    let clustering = scheduled
        .lock()
        .unwrap()
        .clone()
        .expect("a clustering was scheduled");
    assert!(
        matches!(
            &error,
            CoreError::WriteConflict {
                reason: crate::error::WriteConflictReason::ConflictingWrite,
                message,
            } if message.contains(&format!("in pending clustering {clustering}"))
        ),
        "{error}"
    );
    let upsert = timeline_names(dir.path())
        .into_iter()
        .filter_map(|name| name.strip_suffix(".commit.requested").map(str::to_string))
        .max()
        .unwrap();
    let left: Vec<String> = std::fs::read_dir(dir.path().join("city=sf"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.contains(&upsert))
        .collect();
    assert!(left.is_empty(), "{left:?}");
    let table = Table::new(&uri).await.unwrap();
    let mut ts: Vec<i64> = table
        .read(&ReadOptions::new())
        .await
        .unwrap()
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    ts.sort();
    assert_eq!(ts, [1, 1]);
}

/// A replacecommit whose replaced file groups the pending plan does not read
/// commits while the clustering is pending.
#[tokio::test]
async fn test_replace_of_groups_outside_a_pending_plan_commits() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = table_of(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    table
        .append([batch(&[("a", "sf", 1), ("b", "ny", 1)])])
        .await
        .unwrap();
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    table.append([batch(&[("c", "la", 1)])]).await.unwrap();
    table
        .dynamic_partition_overwrite([batch(&[("d", "la", 2)])])
        .await
        .unwrap();
    let names = timeline_names(dir.path());
    assert!(names.contains(&format!("{instant}.clustering.requested")));
    assert!(
        names
            .iter()
            .any(|name| name.contains('_') && name.ends_with(".replacecommit"))
    );
}

/// The options go into the stored plan, and options no plan can carry or a
/// limit no group fits store nothing.
#[tokio::test]
async fn test_schedule_clustering_stores_what_its_options_choose() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = table_of(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    table
        .append([batch(&[("a", "sf", 1), ("b", "ny", 1)])])
        .await
        .unwrap();
    let before = timeline_names(dir.path());
    let options = ClusteringOptions {
        sort_columns: vec!["ts".to_string(), "id".to_string()],
        partitions: Some(vec!["city=sf".to_string()]),
        ..Default::default()
    };
    let refused = [
        ClusteringOptions {
            max_input_bytes: Some(1),
            ..options.clone()
        },
        ClusteringOptions {
            sort_columns: vec!["ts,id".to_string()],
            ..options.clone()
        },
    ];
    for refused in refused {
        let error = table.schedule_clustering(&refused).await.unwrap_err();
        assert!(matches!(error, CoreError::InvalidValue(_)), "{error}");
        assert_eq!(timeline_names(dir.path()), before);
    }
    let instant = table.schedule_clustering(&options).await.unwrap().unwrap();
    let plan = requested_plan(dir.path(), &instant);
    let partitions: Vec<String> = plan
        .file_group_ids()
        .map(|(partition, _)| partition)
        .collect();
    assert_eq!(partitions, ["city=sf"]);
    assert_eq!(
        plan.missing_schedule_partitions,
        Some(vec!["city=ny".to_string()])
    );
    let params = plan.strategy.unwrap().strategy_params.unwrap();
    assert_eq!(params.into_values().collect::<Vec<_>>(), ["ts,id"]);
}

/// A pending compaction belongs to the engine that scheduled it: scheduling a
/// clustering neither refuses nor rolls it back, and leaves its file group out.
#[tokio::test]
async fn test_schedule_clustering_goes_around_a_pending_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = table_of(dir.path(), TableTypeValue::MergeOnRead, &[]).await;
    table
        .append([batch(&[("a", "sf", 1), ("b", "ny", 1)])])
        .await
        .unwrap();
    table.upsert([batch(&[("a", "sf", 2)])]).await.unwrap();
    let plan = table
        .plan_compaction(&CompactionOptions::default())
        .await
        .unwrap()
        .unwrap();
    let compaction = dir
        .path()
        .join(".hoodie/timeline/20260101000000001.compaction.requested");
    std::fs::write(&compaction, plan.to_avro_bytes().unwrap()).unwrap();

    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let partitions: Vec<String> = requested_plan(dir.path(), &instant)
        .file_group_ids()
        .map(|(partition, _)| partition)
        .collect();
    assert_eq!(partitions, ["city=ny"]);
    assert!(compaction.exists());
}

/// File group reader version 1 merges log files wrongly, so it refuses a
/// clustering only where there are log files to merge.
#[tokio::test]
async fn test_schedule_clustering_refuses_reader_version_one_only_on_merge_on_read() {
    let options = [("hoodie.read.file.group.reader.version", "1")];
    let dir = tempfile::tempdir().unwrap();
    let mut table = table_of(dir.path(), TableTypeValue::CopyOnWrite, &options).await;
    table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        requested_plan(dir.path(), &instant)
            .file_group_ids()
            .count(),
        1
    );

    let dir = tempfile::tempdir().unwrap();
    let mut table = table_of(dir.path(), TableTypeValue::MergeOnRead, &options).await;
    table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    let before = timeline_names(dir.path());
    let error = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CoreError::Unsupported(reason)
            if reason.contains("clustering on a MERGE_ON_READ table")),
        "{error}"
    );
    assert_eq!(timeline_names(dir.path()), before);
}
