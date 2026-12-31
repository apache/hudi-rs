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

//! Scheduling, running and recovering clustering.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow_schema::{Field, Schema};

use super::*;
use crate::config::table::TableTypeValue;
use crate::index::HoodieIndex;
use crate::metadata::clustering::ClusteringPlan;
use crate::write::clustering::SORT_COLUMNS;
use crate::write::{
    ClusteringOptions, ClusteringResult, CommitOptions, CompactionOptions, CreateHandle,
    WriteOperationType,
};

mod takeover;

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
            "hoodie.metadata.index.column.stats.enable" => {
                builder.with_column_stats_enabled(*value == "true")
            }
            "hoodie.metadata.record.level.index.enable" => {
                builder.with_record_index_enabled(*value == "true")
            }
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

/// Each insert opens a new file group, so a few writes leave several small
/// ones per partition.
const NO_SMALL_FILES: (&str, &str) = ("hoodie.parquet.small.file.limit", "0");

/// `(id, city, ts, _hoodie_commit_time, _hoodie_file_name)` by id.
async fn snapshot(table: &Table) -> Vec<(String, String, i64, String, String)> {
    let mut rows = Vec::new();
    for batch in table.read(&ReadOptions::new()).await.unwrap() {
        let strings = |name: &str| string_column(&batch, name).unwrap().clone();
        let ts = batch
            .column_by_name("ts")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .clone();
        let (id, city) = (strings("id"), strings("city"));
        let (commit_time, file_name) = (
            strings(MetaField::CommitTime.as_ref()),
            strings(MetaField::FileName.as_ref()),
        );
        for row in 0..batch.num_rows() {
            rows.push((
                id.value(row).to_string(),
                city.value(row).to_string(),
                ts.value(row),
                commit_time.value(row).to_string(),
                file_name.value(row).to_string(),
            ));
        }
    }
    rows.sort();
    rows
}

/// The rows without their file names, which a clustering changes.
fn without_files(
    rows: &[(String, String, i64, String, String)],
) -> Vec<(String, String, i64, String)> {
    rows.iter()
        .map(|r| (r.0.clone(), r.1.clone(), r.2, r.3.clone()))
        .collect()
}

/// The latest file slices as `(partition, file id, has logs)`, sorted.
async fn latest_groups(table: &Table) -> Vec<(String, String, bool)> {
    let mut groups: Vec<(String, String, bool)> = table
        .get_file_slices(&ReadOptions::new())
        .await
        .unwrap()
        .iter()
        .map(|slice| {
            (
                slice.partition_path.clone(),
                slice.file_id().to_string(),
                slice.has_log_file(),
            )
        })
        .collect();
    groups.sort();
    groups
}

fn replace_commit(
    path: &Path,
    instant: &str,
) -> crate::metadata::replace_commit::HoodieReplaceCommitMetadata {
    let name = timeline_names(path)
        .into_iter()
        .find(|name| name.starts_with(&format!("{instant}_")) && name.ends_with(".replacecommit"))
        .unwrap_or_else(|| panic!("no completed replacecommit of {instant}"));
    crate::metadata::replace_commit::HoodieReplaceCommitMetadata::from_avro_bytes(
        &std::fs::read(path.join(".hoodie/timeline").join(name)).unwrap(),
    )
    .unwrap()
}

/// A table of `table_type` with two small file groups in each of two
/// partitions; on merge-on-read, one group of each partition also has a log.
async fn clusterable(path: &Path, table_type: TableTypeValue, options: &[(&str, &str)]) -> Table {
    let mut all = vec![NO_SMALL_FILES];
    all.extend_from_slice(options);
    let mut table = table_of(path, table_type.clone(), &all).await;
    table
        .append([batch(&[("a", "sf", 3), ("c", "ny", 1)])])
        .await
        .unwrap();
    table
        .append([batch(&[("b", "sf", 1), ("d", "ny", 2)])])
        .await
        .unwrap();
    table
        .upsert([batch(&[("a", "sf", 2), ("c", "ny", 4)])])
        .await
        .unwrap();
    table
}

/// Clustering rewrites each partition's small file groups into one new file
/// group, keeping every row and its commit time, sorted by the plan's sort
/// column, and completes as a replacecommit Java's readers take: operation
/// type CLUSTER, the planned groups as replaced, one write stat per new file,
/// an empty inflight file before it. The metadata table's record index points
/// every key at its new file group.
#[tokio::test]
async fn test_cluster_rewrites_small_file_groups_into_new_ones() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let ctx = format!("{table_type:?}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = clusterable(
            dir.path(),
            table_type.clone(),
            &[
                ("hoodie.metadata.record.level.index.enable", "true"),
                ("hoodie.metadata.index.column.stats.enable", "true"),
            ],
        )
        .await;
        let before = snapshot(&table).await;
        let groups_before = latest_groups(&table).await;
        assert_eq!(groups_before.len(), 4, "{ctx}");

        let result = table
            .cluster(&ClusteringOptions {
                sort_columns: vec!["ts".to_string()],
                ..Default::default()
            })
            .await
            .unwrap();
        let instant = result.requested_time.clone().unwrap();
        assert_eq!(result.num_replaced_file_groups, 4, "{ctx}");
        assert_eq!(result.num_new_file_groups, 2, "{ctx}");
        assert_eq!(result.num_writes, 4, "{ctx}");

        let names = timeline_names(dir.path());
        assert!(
            names.contains(&format!("{instant}.clustering.requested")),
            "{ctx}"
        );
        let inflight = dir
            .path()
            .join(format!(".hoodie/timeline/{instant}.clustering.inflight"));
        assert!(std::fs::read(inflight).unwrap().is_empty(), "{ctx}");
        let metadata = replace_commit(dir.path(), &instant);
        assert_eq!(metadata.operation_type.as_deref(), Some("CLUSTER"), "{ctx}");
        let mut replaced: Vec<(String, String)> = metadata
            .partition_to_replace_file_ids
            .clone()
            .unwrap()
            .into_iter()
            .flat_map(|(partition, ids)| ids.into_iter().map(move |id| (partition.clone(), id)))
            .collect();
        replaced.sort();
        let planned: Vec<(String, String)> = groups_before
            .iter()
            .map(|(partition, id, _)| (partition.clone(), id.clone()))
            .collect();
        assert_eq!(replaced, planned, "{ctx}");
        let stats: Vec<_> = metadata
            .partition_to_write_stats
            .clone()
            .unwrap()
            .into_values()
            .flatten()
            .collect();
        assert_eq!(stats.len(), 2, "{ctx}");
        for stat in &stats {
            assert_eq!(stat.prev_commit.as_deref(), Some("null"), "{ctx}");
            assert_eq!(stat.num_writes, stat.num_inserts, "{ctx}");
            assert_eq!(stat.num_writes, Some(2), "{ctx}");
        }

        // Every row and its commit time survive; only the file changes.
        let after = snapshot(&table).await;
        assert_eq!(without_files(&after), without_files(&before), "{ctx}");
        let groups_after = latest_groups(&table).await;
        assert_eq!(groups_after.len(), 2, "{ctx}");
        assert!(groups_after.iter().all(|(_, _, logs)| !logs), "{ctx}");
        for (_, _, _, _, file) in &after {
            assert!(
                file.ends_with(&format!("_{instant}.parquet")),
                "{ctx}: {file}"
            );
        }
        // Sorted by ts within the new file of `city=sf`: b (1) before a (2).
        let sf = groups_after
            .iter()
            .find(|(p, _, _)| p == "city=sf")
            .unwrap();
        let slice = table
            .get_file_slices(&ReadOptions::new())
            .await
            .unwrap()
            .into_iter()
            .find(|slice| slice.file_id() == sf.1)
            .unwrap();
        let rows = table
            .create_file_group_reader_for_write()
            .await
            .unwrap()
            .read_file_slice(&slice, &ReadOptions::new())
            .await
            .unwrap();
        assert_eq!(
            string_column(&rows, "id")
                .unwrap()
                .iter()
                .flatten()
                .collect::<Vec<_>>(),
            ["b", "a"],
            "{ctx}"
        );

        // The record index moved every key to its new file group.
        let keys: Vec<crate::index::HoodieKey> = after
            .iter()
            .map(|row| crate::index::HoodieKey {
                record_key: row.0.clone(),
                partition_path: row.1.clone(),
            })
            .collect();
        let located = crate::index::RecordIndex
            .tag_location(&table, &keys)
            .await
            .unwrap();
        for (key, row) in keys.iter().zip(&after) {
            let file_id = located[key].as_ref().unwrap().file_id.clone();
            assert!(row.4.starts_with(&file_id), "{ctx}: {key:?} at {file_id}");
        }
        assert!(pending_timestamps(&dir.path().join(".hoodie/timeline")).is_empty());
        assert!(
            pending_timestamps(&dir.path().join(".hoodie/metadata/.hoodie/timeline")).is_empty()
        );
    }
}

/// Timestamps of the instants of the timeline at `dir` that have a requested
/// or inflight file and no completed one.
fn pending_timestamps(dir: &Path) -> Vec<String> {
    let names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(|c: char| c.is_ascii_digit()))
        .collect();
    let timestamp = |name: &str| name.split(['_', '.']).next().unwrap().to_string();
    let completed: HashSet<String> = names
        .iter()
        .filter(|name| !name.ends_with(".requested") && !name.ends_with(".inflight"))
        .map(|name| timestamp(name))
        .collect();
    let mut pending: Vec<String> = names
        .iter()
        .map(|name| timestamp(name))
        .filter(|ts| !completed.contains(ts))
        .collect();
    pending.sort();
    pending.dedup();
    pending
}

/// Where a crash stops a clustering, as the put that fails there.
#[derive(Clone, Copy, Debug)]
enum CrashPoint {
    /// After the requested file: the inflight put fails.
    Requested,
    /// After the inflight file: the markers put fails.
    Inflight,
    /// After one of two data files: the second data file put fails.
    DataFile,
    /// After the metadata table logs: the metadata delta commit fails.
    MetadataLogs,
    /// After the metadata delta commit: the completed replacecommit put fails.
    MetadataCommit,
}

impl CrashPoint {
    fn store(self, dir: &Path) -> Arc<crate::storage::fault::FaultyPutStore> {
        use crate::storage::fault::{FaultyPutStore, PutFault};
        let data_dir = dir.to_string_lossy().trim_start_matches('/').to_string();
        let data_files = std::sync::atomic::AtomicUsize::new(0);
        let matches = move |location: &object_store::path::Path| {
            let location = location.as_ref();
            let Some(relative) = location.strip_prefix(data_dir.as_str()) else {
                return false;
            };
            match self {
                Self::Requested => relative.ends_with(".clustering.inflight"),
                Self::Inflight => relative.contains("/.hoodie/.temp/"),
                Self::DataFile => {
                    !relative.contains("/.hoodie/")
                        && relative.ends_with(".parquet")
                        && data_files.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1
                }
                Self::MetadataLogs => {
                    relative.contains("/.hoodie/metadata/.hoodie/timeline/")
                        && relative.ends_with(".deltacommit")
                }
                Self::MetadataCommit => {
                    relative.contains("/.hoodie/timeline/") && relative.ends_with(".replacecommit")
                }
            }
        };
        FaultyPutStore::new_for_any_put(
            Arc::new(object_store::local::LocalFileSystem::new()),
            PutFault::NotLanded,
            matches,
        )
    }
}

/// The data files of `instant` in the two partitions of [`clusterable`],
/// sorted.
fn data_files_of(dir: &Path, instant: &str) -> Vec<String> {
    let mut files: Vec<String> = ["city=sf", "city=ny"]
        .iter()
        .flat_map(|partition| {
            std::fs::read_dir(dir.join(partition))
                .unwrap()
                .map(move |entry| {
                    format!(
                        "{partition}/{}",
                        entry.unwrap().file_name().to_string_lossy()
                    )
                })
        })
        .filter(|name| name.contains(&format!("_{instant}.")))
        .collect();
    files.sort();
    files
}

/// The completed rollbacks at `dir` that roll back `instant`.
fn completed_rollbacks_of(dir: &Path, instant: &str) -> usize {
    timeline_names(dir)
        .into_iter()
        .filter(|f| f.contains('_') && f.ends_with(".rollback"))
        .filter(|f| {
            crate::metadata::rollback::HoodieRollbackMetadata::from_avro_bytes(
                &std::fs::read(dir.join(".hoodie/timeline").join(f)).unwrap(),
            )
            .unwrap()
            .commits_rollback
                == [instant.to_string()]
        })
        .count()
}

/// A clusterable table whose clustering crashed at `point` in a handle that
/// then stopped, the rows the clustering keeps, and its instant.
async fn crashed_clustering(
    dir: &Path,
    point: CrashPoint,
    options: &[(&str, &str)],
) -> (Vec<(String, String, i64, String)>, String) {
    let table = clusterable(dir, TableTypeValue::CopyOnWrite, options).await;
    let before = without_files(&snapshot(&table).await);
    let store = point.store(dir);
    let mut crashing = crate::table::builder::TableBuilder::from_base_uri(dir.to_str().unwrap())
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    crashing
        .cluster(&ClusteringOptions::default())
        .await
        .unwrap_err();
    assert!(!store.is_armed(), "{point:?}: the fault fired");
    let crashed = timeline_names(dir)
        .into_iter()
        .find_map(|f| f.strip_suffix(".clustering.requested").map(str::to_string))
        .unwrap();
    (before, crashed)
}

/// After recovery: `crashed` completed with the rows the table had, nothing
/// is pending on either timeline, and the only files of `crashed` are its
/// committed ones, none of them the crashed run's.
async fn assert_recovered(
    table: &Table,
    dir: &Path,
    crashed: &str,
    before: &[(String, String, i64, String)],
    crashed_files: &[String],
) {
    assert_eq!(without_files(&snapshot(table).await), before);
    assert!(pending_timestamps(&dir.join(".hoodie/timeline")).is_empty());
    assert!(pending_timestamps(&dir.join(".hoodie/metadata/.hoodie/timeline")).is_empty());
    let mut committed: Vec<String> = table
        .get_file_slices(&ReadOptions::new())
        .await
        .unwrap()
        .iter()
        .map(|slice| {
            format!(
                "{}/{}",
                slice.partition_path,
                slice.base_file.as_ref().unwrap().file_name()
            )
        })
        .collect();
    committed.sort();
    assert_eq!(data_files_of(dir, crashed), committed);
    for file in crashed_files {
        assert!(!committed.contains(file), "the re-run reused {file}");
    }
}

/// A clustering that crashes at `point` is recovered by the next `cluster`:
/// it runs again at its instant and gives the rows it would have. A rollback
/// instant reverts it when it reached inflight, as Java writes one; a
/// requested one runs as it is.
async fn crash_then_recover(point: CrashPoint) {
    let dir = tempfile::tempdir().unwrap();
    let (before, crashed) = crashed_clustering(dir.path(), point, &[]).await;
    let inflight = dir
        .path()
        .join(format!(".hoodie/timeline/{crashed}.clustering.inflight"));
    assert_eq!(
        inflight.exists(),
        !matches!(point, CrashPoint::Requested),
        "{point:?}"
    );
    let crashed_files = data_files_of(dir.path(), &crashed);
    assert_eq!(
        crashed_files.len(),
        match point {
            CrashPoint::Requested | CrashPoint::Inflight | CrashPoint::MetadataLogs => 0,
            CrashPoint::DataFile => 1,
            CrashPoint::MetadataCommit => 2,
        },
        "{point:?}"
    );

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let result = table.cluster(&ClusteringOptions::default()).await.unwrap();
    assert_eq!(result.requested_time.as_deref(), Some(crashed.as_str()));
    assert_eq!(result.num_new_file_groups, 2, "{point:?}");
    assert_eq!(
        completed_rollbacks_of(dir.path(), &crashed),
        usize::from(!matches!(point, CrashPoint::Requested)),
        "{point:?}"
    );
    assert_recovered(&table, dir.path(), &crashed, &before, &crashed_files).await;
}

#[tokio::test]
async fn test_cluster_recovers_a_clustering_crashed_after_its_requested_file() {
    crash_then_recover(CrashPoint::Requested).await;
}

#[tokio::test]
async fn test_cluster_recovers_a_clustering_crashed_after_its_inflight_file() {
    crash_then_recover(CrashPoint::Inflight).await;
}

#[tokio::test]
async fn test_cluster_recovers_a_clustering_crashed_after_a_data_file() {
    crash_then_recover(CrashPoint::DataFile).await;
}

#[tokio::test]
async fn test_cluster_recovers_a_clustering_crashed_after_its_metadata_logs() {
    crash_then_recover(CrashPoint::MetadataLogs).await;
}

#[tokio::test]
async fn test_cluster_recovers_a_clustering_crashed_before_it_completed() {
    crash_then_recover(CrashPoint::MetadataCommit).await;
}

/// A Spark-scheduled clustering, which keeps no heartbeat, is run from its
/// plan: on merge-on-read its slices' logs are merged into the new base
/// files, the planned groups are replaced, and the table reads the same rows.
#[tokio::test]
async fn test_run_clustering_runs_a_plan_spark_scheduled() {
    for name in ["v9_cow", "v9_mor"] {
        let zip = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../test/data/clustering_plan")
            .join(format!("{name}.zip"));
        let root = hudi_test::extract_test_table_fresh(&zip);
        let path = root.as_path().join(name);
        let instant = timeline_names(&path)
            .into_iter()
            .filter_map(|f| f.strip_suffix(".clustering.requested").map(str::to_string))
            .filter(|ts| {
                !timeline_names(&path)
                    .iter()
                    .any(|f| f.starts_with(&format!("{ts}_")))
            })
            .max()
            .unwrap();
        let plan = requested_plan(&path, &instant);
        let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
        let rows = |batches: Vec<RecordBatch>| {
            let mut keys: Vec<(String, String)> = batches
                .iter()
                .flat_map(|batch| {
                    let keys = string_column(batch, MetaField::RecordKey.as_ref()).unwrap();
                    let times = string_column(batch, MetaField::CommitTime.as_ref()).unwrap();
                    (0..batch.num_rows())
                        .map(|row| (keys.value(row).to_string(), times.value(row).to_string()))
                        .collect::<Vec<_>>()
                })
                .collect();
            keys.sort();
            keys
        };
        let before = rows(table.read(&ReadOptions::new()).await.unwrap());

        let result = table.run_clustering(&instant, None).await.unwrap();

        assert_eq!(
            result.requested_time.as_deref(),
            Some(instant.as_str()),
            "{name}"
        );
        let metadata = replace_commit(&path, &instant);
        let mut replaced: Vec<(String, String)> = metadata
            .partition_to_replace_file_ids
            .unwrap()
            .into_iter()
            .flat_map(|(partition, ids)| ids.into_iter().map(move |id| (partition.clone(), id)))
            .collect();
        replaced.sort();
        let mut planned = plan.planned_file_groups().unwrap();
        planned.sort();
        assert_eq!(replaced, planned, "{name}");
        let table = Table::new(path.to_str().unwrap()).await.unwrap();
        assert_eq!(
            rows(table.read(&ReadOptions::new()).await.unwrap()),
            before,
            "{name}"
        );
        let latest: HashSet<(String, String)> = latest_groups(&table)
            .await
            .into_iter()
            .map(|(partition, id, _)| (partition, id))
            .collect();
        assert!(
            planned.iter().all(|group| !latest.contains(group)),
            "{name}"
        );
    }
}

/// A completed commit, at a new requested time completing after `after`,
/// holding the metadata of the completed commit `like` requested at: it
/// writes the file groups that commit wrote, as a write that listed the
/// timeline before a clustering was scheduled lands in its groups.
fn land_commit_after(path: &Path, like: &str, after: &str) -> std::path::PathBuf {
    let name = timeline_names(path)
        .into_iter()
        .find(|name| name.starts_with(&format!("{like}_")) && !name.ends_with("inflight"))
        .unwrap();
    let (_, action) = name.split_once('.').unwrap();
    let requested: u64 = after.parse::<u64>().unwrap() + 1;
    let landed = path.join(format!(
        ".hoodie/timeline/{requested}_{}.{action}",
        requested + 1
    ));
    std::fs::copy(path.join(".hoodie/timeline").join(name), &landed).unwrap();
    landed
}

/// The first completed data commit's requested time.
fn first_commit(path: &Path) -> String {
    timeline_names(path)
        .into_iter()
        .find(|name| name.contains('_') && name.ends_with(".commit"))
        .unwrap()
        .split('_')
        .next()
        .unwrap()
        .to_string()
}

/// A clustering that completed over a commit another engine landed in its
/// file groups after it was planned, as Java's default conflict resolution
/// strategy completes it: its replacecommit replaces every planned group, no
/// rollback was made, and its heartbeat is gone.
fn assert_completed_over_landed_commit(path: &Path, instant: &str, planned: usize) {
    assert_eq!(
        replace_commit(path, instant)
            .partition_to_replace_file_ids
            .unwrap_or_default()
            .values()
            .map(Vec::len)
            .sum::<usize>(),
        planned
    );
    assert_eq!(completed_rollbacks_of(path, instant), 0);
    assert!(
        !path
            .join(crate::write::heartbeat::heartbeat_path(instant))
            .exists()
    );
}

/// The upsert a hudi-rs writer makes into a planned file group, refused while
/// the clustering `instant` is pending.
async fn assert_upsert_into_plan_refused(uri: &str, instant: &str) {
    let mut writer = Table::new(uri).await.unwrap();
    let error = writer.upsert([batch(&[("a", "sf", 9)])]).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains(&format!("pending clustering {instant}")),
        "{error}"
    );
}

/// A commit another engine landed in a planned file group after the
/// clustering was planned does not refuse the clustering, which completes as
/// Java's default strategy completes it; a hudi-rs writer into the group is
/// refused instead.
#[tokio::test]
async fn test_run_clustering_completes_over_a_commit_landed_after_its_plan() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    assert_upsert_into_plan_refused(&uri, &instant).await;
    land_commit_after(dir.path(), &first_commit(dir.path()), &instant);

    let result = Table::new(&uri)
        .await
        .unwrap()
        .run_clustering(&instant, None)
        .await
        .unwrap();

    assert_eq!(result.num_replaced_file_groups, 4);
    assert_completed_over_landed_commit(dir.path(), &instant, 4);
}

/// A commit landed in a planned file group while the clustering writes does
/// not refuse its completion either, metadata table included; a hudi-rs
/// upsert into the group started meanwhile is refused.
#[tokio::test]
async fn test_cluster_completes_over_a_commit_landed_while_it_runs() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        &[("hoodie.metadata.record.level.index.enable", "true")],
    )
    .await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let like = first_commit(dir.path());
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| location.as_ref().ends_with(&format!("_{instant}.parquet"))
        },
        Box::pin({
            let (path, uri, instant) = (dir.path().to_path_buf(), uri.clone(), instant.clone());
            async move {
                assert_upsert_into_plan_refused(&uri, &instant).await;
                land_commit_after(&path, &like, &instant);
            }
        }),
    );
    let mut running = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();

    let result = running.run_clustering(&instant, None).await.unwrap();

    assert!(!store.is_armed());
    assert_eq!(result.num_replaced_file_groups, 4);
    assert_completed_over_landed_commit(dir.path(), &instant, 4);
    assert!(pending_timestamps(&dir.path().join(".hoodie/metadata/.hoodie/timeline")).is_empty());
}

const SHORT_HEARTBEAT: [(&str, &str); 2] = [
    ("hoodie.client.heartbeat.interval_in_ms", "2000"),
    ("hoodie.client.heartbeat.tolerable.misses", "1"),
];

/// A clustering whose process died keeps its heartbeat file until it
/// expires: it is left alone while the heartbeat is live, and recovered once
/// it expired.
#[tokio::test]
async fn test_cluster_recovers_a_dead_clustering_once_its_heartbeat_expired() {
    let dir = tempfile::tempdir().unwrap();
    let (before, crashed) = crashed_clustering(dir.path(), CrashPoint::DataFile, &[]).await;
    let crashed_files = data_files_of(dir.path(), &crashed);
    let heartbeat = dir
        .path()
        .join(crate::write::heartbeat::heartbeat_path(&crashed));
    let beat = || std::fs::write(&heartbeat, b"").unwrap();
    let timeline = timeline_names(dir.path());

    // The live half reads the heartbeat with the default expiry, so a slow
    // run between a beat and its check does not see it expire; the recovery
    // half with a short one.
    let mut live = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    beat();
    assert_eq!(
        live.cluster(&ClusteringOptions::default()).await.unwrap(),
        ClusteringResult::default()
    );
    beat();
    let error = live.run_clustering(&crashed, None).await.unwrap_err();
    assert!(
        matches!(error, CoreError::WriteConflict { .. }) && error.to_string().contains(&crashed),
        "{error}"
    );
    assert_eq!(timeline_names(dir.path()), timeline);
    assert_eq!(data_files_of(dir.path(), &crashed), crashed_files);
    assert!(heartbeat.exists());

    tokio::time::sleep(std::time::Duration::from_millis(2500)).await;
    let mut table =
        crate::table::builder::TableBuilder::from_base_uri(dir.path().to_str().unwrap())
            .with_options(SHORT_HEARTBEAT)
            .build()
            .await
            .unwrap();
    let result = table.cluster(&ClusteringOptions::default()).await.unwrap();
    assert_eq!(result.requested_time.as_deref(), Some(crashed.as_str()));
    assert_eq!(completed_rollbacks_of(dir.path(), &crashed), 1);
    assert_recovered(&table, dir.path(), &crashed, &before, &crashed_files).await;
}

/// The record index log a clustering stores under its instant.
fn record_index_log(path: &Path, instant: &str) -> Option<std::path::PathBuf> {
    std::fs::read_dir(path.join(".hoodie/metadata/record_index"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|log| {
            log.file_name()
                .unwrap()
                .to_string_lossy()
                .contains(&format!("_{instant}.log."))
        })
}

/// A runner that stalls past its heartbeat's expiry, at `stall_at`, while
/// another runner takes its clustering over and completes it, is refused and
/// leaves the winner's files: one data file per new file group, and the
/// record index log the winner stored under the instant, which it neither
/// replaces nor removes.
async fn overtaken_runner_keeps_the_winners_files(stall_at: &'static str, refusal: &str) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        &[("hoodie.metadata.record.level.index.enable", "true")],
    )
    .await;
    let before = without_files(&snapshot(&table).await);
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let winner_log = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| {
                let location = location.as_ref();
                match stall_at {
                    "data" => location.ends_with(&format!("_{instant}.parquet")),
                    _ => {
                        location.contains("/record_index/")
                            && location.contains(&format!("_{instant}.log."))
                    }
                }
            }
        },
        Box::pin({
            let (instant, heartbeats, uri, winner_log) = (
                instant.clone(),
                heartbeats.clone(),
                uri.clone(),
                winner_log.clone(),
            );
            async move {
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.release(&instant);
                let path = Path::new(&uri);
                std::fs::remove_file(path.join(crate::write::heartbeat::heartbeat_path(&instant)))
                    .unwrap();
                let mut other = Table::new(&uri).await.unwrap();
                other.run_clustering(&instant, None).await.unwrap();
                let log = record_index_log(path, &instant).unwrap();
                *winner_log.lock().unwrap() = Some((log.clone(), std::fs::read(&log).unwrap()));
            }
        }),
    );
    let mut stalled = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    *heartbeats.lock().unwrap() = Some(stalled.heartbeats.clone());
    let error = stalled.run_clustering(&instant, None).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(error.to_string().contains(refusal), "{stall_at}: {error}");
    let (log, bytes) = winner_log.lock().unwrap().clone().unwrap();
    assert_eq!(std::fs::read(&log).unwrap(), bytes, "{stall_at}");

    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before, "{stall_at}");
    assert_eq!(data_files_of(dir.path(), &instant).len(), 2, "{stall_at}");
    assert!(pending_timestamps(&dir.path().join(".hoodie/timeline")).is_empty());
}

#[tokio::test]
async fn test_run_clustering_overtaken_while_writing_leaves_the_winners_files() {
    overtaken_runner_keeps_the_winners_files("data", "completed it already").await;
}

#[tokio::test]
async fn test_run_clustering_overtaken_at_its_record_index_log_keeps_the_winners_log() {
    overtaken_runner_keeps_the_winners_files("record_index", "already exists").await;
}

/// A runner overtaken as it stores its first group's file, whose next group
/// is then refused, removes the file: it landed after the other runner rolled back
/// from the markers, so no later rollback finds it. The other runner has
/// completed the clustering, or holds it to run it again; its files or its
/// heartbeat stay.
#[tokio::test]
async fn test_run_clustering_overtaken_between_groups_removes_what_it_wrote() {
    use crate::storage::fault::BeforeRequestStore;
    use crate::write::heartbeat::{HeartbeatClient, heartbeat_path};
    use crate::write::rollback::{claim_pending_clustering, revert_clustering_to_requested};

    for completes in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
        let before = without_files(&snapshot(&table).await);
        let instant = table
            .schedule_clustering(&ClusteringOptions::default())
            .await
            .unwrap()
            .unwrap();
        let data_file = {
            let suffix = format!("_{instant}.parquet");
            move |location: &object_store::path::Path| location.as_ref().ends_with(&suffix)
        };

        let heartbeats = Arc::new(std::sync::Mutex::new(None::<Arc<HeartbeatClient>>));
        let other = Arc::new(std::sync::Mutex::new(None));
        let store = BeforeRequestStore::before_put(
            Arc::new(object_store::local::LocalFileSystem::new()),
            data_file,
            Box::pin({
                let (instant, heartbeats, uri, other) = (
                    instant.clone(),
                    heartbeats.clone(),
                    uri.clone(),
                    other.clone(),
                );
                async move {
                    let stalled = heartbeats.lock().unwrap().clone().unwrap();
                    stalled.expire_for_test(&instant);
                    let path = Path::new(&uri);
                    std::fs::remove_file(path.join(heartbeat_path(&instant))).unwrap();
                    let mut runner = Table::new(&uri).await.unwrap();
                    if completes {
                        runner.run_clustering(&instant, None).await.unwrap();
                    } else {
                        claim_pending_clustering(&runner, &instant).await.unwrap();
                        revert_clustering_to_requested(&runner, &instant)
                            .await
                            .unwrap();
                    }
                    let files = data_files_of(path, &instant);
                    *other.lock().unwrap() = Some((runner, files));
                }
            }),
        );
        let mut stalled = crate::table::builder::TableBuilder::from_base_uri(&uri)
            .with_option("hoodie.write.task.parallelism", "1")
            .with_object_store(store.clone())
            .build()
            .await
            .unwrap();
        *heartbeats.lock().unwrap() = Some(stalled.heartbeats.clone());
        let error = stalled.run_clustering(&instant, None).await.unwrap_err();
        assert!(!store.is_armed());

        let (runner, files) = other.lock().unwrap().take().unwrap();
        assert_eq!(files.len(), if completes { 2 } else { 0 });
        assert_eq!(data_files_of(dir.path(), &instant), files, "{completes}");
        assert!(
            matches!(error, CoreError::WriteConflict { .. }),
            "{completes}: {error}"
        );
        assert_eq!(
            dir.path().join(heartbeat_path(&instant)).exists(),
            !completes
        );
        runner.heartbeats.stop(&instant).await;
        let mut table = Table::new(&uri).await.unwrap();
        if !completes {
            table.run_clustering(&instant, None).await.unwrap();
        }
        assert_eq!(
            without_files(&snapshot(&table).await),
            before,
            "{completes}"
        );
        assert_eq!(data_files_of(dir.path(), &instant).len(), 2, "{completes}");
    }
}

/// A clustering that is not pending is refused, and one of an execution
/// strategy this build does not implement is refused and stays pending.
#[tokio::test]
async fn test_run_clustering_refuses_what_it_cannot_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let error = table
        .run_clustering("20200101000000000", None)
        .await
        .unwrap_err();
    assert!(matches!(error, CoreError::InvalidValue(_)), "{error}");

    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let requested = dir
        .path()
        .join(format!(".hoodie/timeline/{instant}.clustering.requested"));
    let mut plan = requested_plan(dir.path(), &instant);
    plan.strategy.as_mut().unwrap().strategy_class_name = Some("org.example.Other".to_string());
    std::fs::write(&requested, plan.to_requested_avro_bytes().unwrap()).unwrap();
    let error = table.run_clustering(&instant, None).await.unwrap_err();
    assert!(
        matches!(&error, CoreError::Unsupported(message) if message.contains("org.example.Other")),
        "{error}"
    );
    assert_eq!(
        table.cluster(&ClusteringOptions::default()).await.unwrap(),
        ClusteringResult::default()
    );
    assert!(requested.exists());
    assert!(
        !dir.path()
            .join(format!(".hoodie/timeline/{instant}.clustering.inflight"))
            .exists()
    );
}

/// Two handles that run one clustering at once: the claim under the table
/// lock lets one run it, and the other is refused, as running elsewhere or no
/// longer pending, leaving one completed replacecommit.
#[tokio::test]
async fn test_two_runners_of_one_clustering_complete_it_once() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(dir.path(), TableTypeValue::MergeOnRead, &[]).await;
    let before = without_files(&snapshot(&table).await);
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let mut first = Table::new(&uri).await.unwrap();
    let mut second = Table::new(&uri).await.unwrap();
    let (a, b) = tokio::join!(
        first.run_clustering(&instant, None),
        second.run_clustering(&instant, None)
    );
    let (won, lost) = match (a, b) {
        (Ok(won), Err(lost)) | (Err(lost), Ok(won)) => (won, lost),
        other => panic!("{other:?}"),
    };
    assert_eq!(won.requested_time.as_deref(), Some(instant.as_str()));
    assert!(
        matches!(
            lost,
            CoreError::WriteConflict { .. } | CoreError::InvalidValue(_)
        ),
        "{lost}"
    );
    assert_eq!(
        timeline_names(dir.path())
            .iter()
            .filter(|name| name.ends_with(".replacecommit"))
            .count(),
        1
    );
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
    assert_eq!(data_files_of(dir.path(), &instant).len(), 2);
    assert!(pending_timestamps(&dir.path().join(".hoodie/timeline")).is_empty());
}

/// Store `plan` as the requested plan of `instant`.
fn store_plan(path: &Path, instant: &str, plan: &ClusteringPlan) {
    std::fs::write(
        path.join(format!(".hoodie/timeline/{instant}.clustering.requested")),
        plan.to_requested_avro_bytes().unwrap(),
    )
    .unwrap();
}

/// A plan that does not preserve the rows' meta fields gives every row the
/// clustering's commit time and a sequence number of its instant, as Java
/// does when `preserveHoodieMetadata` is false.
#[tokio::test]
async fn test_run_clustering_restamps_rows_when_the_plan_does_not_preserve_meta_fields() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    // More rows than one batch of the output holds.
    let many = super::cluster::CHUNK_ROWS + 10;
    let ids: Vec<String> = (0..many).map(|i| format!("m{i}")).collect();
    let rows: Vec<(&str, &str, i64)> = ids.iter().map(|id| (id.as_str(), "sf", 1)).collect();
    table.append([batch(&rows)]).await.unwrap();
    let before = snapshot(&table).await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let mut plan = requested_plan(dir.path(), &instant);
    plan.preserve_hoodie_metadata = Some(false);
    store_plan(dir.path(), &instant, &plan);

    table.run_clustering(&instant, None).await.unwrap();

    let after = snapshot(&table).await;
    let ids = |rows: &[(String, String, i64, String, String)]| -> Vec<(String, i64)> {
        rows.iter().map(|r| (r.0.clone(), r.2)).collect()
    };
    assert_eq!(ids(&after), ids(&before));
    assert!(after.iter().all(|row| row.3 == instant), "{after:?}");
    // Each output file numbers its rows under its own write task, so no two
    // rows of the clustering share a sequence number.
    let mut seen = HashSet::new();
    for batch in table.read(&ReadOptions::new()).await.unwrap() {
        let seqnos = string_column(&batch, MetaField::CommitSeqno.as_ref()).unwrap();
        for seqno in seqnos.iter().flatten() {
            assert!(seqno.starts_with(&format!("{instant}_")), "{seqno}");
            assert!(seen.insert(seqno.to_string()), "{seqno} repeats");
        }
    }
    assert_eq!(seen.len(), many + 4);
}

/// The bytes on storage of the files each group of the plan reads.
fn planned_group_bytes(path: &Path, instant: &str) -> Vec<u64> {
    requested_plan(path, instant)
        .input_groups
        .unwrap()
        .iter()
        .map(|group| {
            group
                .slices
                .iter()
                .flatten()
                .flat_map(|info| {
                    let partition = info.partition_path.clone().unwrap_or_default();
                    info.data_file_path
                        .iter()
                        .chain(info.delta_file_paths.iter().flatten())
                        .map(move |file| {
                            let name = file.rsplit('/').next().unwrap().to_string();
                            std::fs::metadata(path.join(&partition).join(name))
                                .unwrap()
                                .len()
                        })
                        .collect::<Vec<_>>()
                })
                .sum()
        })
        .collect()
}

/// With a write task parallelism of one, groups are rewritten one at a time:
/// while the first group's data file is stored, no other group has written its
/// own.
#[tokio::test]
async fn test_run_clustering_bounds_the_groups_rewritten_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let others = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| location.as_ref().ends_with(&format!("_{instant}.parquet"))
        },
        Box::pin({
            let (path, instant, others) =
                (dir.path().to_path_buf(), instant.clone(), others.clone());
            async move {
                // Room for a group running beside this one to store its file.
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                *others.lock().unwrap() = Some(data_files_of(&path, &instant).len());
            }
        }),
    );
    let mut running = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .with_option("hoodie.write.task.parallelism", "1")
        .build()
        .await
        .unwrap();
    let result = running.run_clustering(&instant, None).await.unwrap();
    assert!(!store.is_armed());
    assert_eq!(result.num_new_file_groups, 2);
    assert_eq!(*others.lock().unwrap(), Some(0));
}

/// Groups share 2 GiB of input between them: two that together read more do
/// not run at once, and one larger than that takes all of it.
#[test]
fn test_group_weight_shares_two_gib_of_input() {
    use super::cluster::group_weight;
    const GIB: u64 = 1024 * 1024 * 1024;
    let whole = group_weight(2 * GIB);
    assert_eq!(whole, 2 * 1024 * 1024);
    assert_eq!(group_weight(GIB) * 2, whole);
    assert!(group_weight(GIB + 1) * 2 > whole);
    assert_eq!(group_weight(5 * GIB), whole);
    assert_eq!((group_weight(0), group_weight(1025)), (1, 2));
}

/// `max_input_bytes` is what a call reads in all. A pending plan over it is
/// refused by `run_clustering`, storing nothing, and left pending by
/// `cluster`; one that fits uses it up, so nothing is scheduled after it, and
/// the next call takes the rest.
#[tokio::test]
async fn test_cluster_limits_what_pending_and_new_plans_read() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let ctx = format!("{table_type:?}");
        let dir = tempfile::tempdir().unwrap();
        let mut table = clusterable(dir.path(), table_type, &[]).await;
        let before = without_files(&snapshot(&table).await);
        let only_sf = ClusteringOptions {
            partitions: Some(vec!["city=sf".to_string()]),
            ..Default::default()
        };
        let pending = table.schedule_clustering(&only_sf).await.unwrap().unwrap();
        let planned: u64 = planned_group_bytes(dir.path(), &pending).into_iter().sum();
        let other: u64 = table
            .get_file_slices(&ReadOptions::new())
            .await
            .unwrap()
            .iter()
            .filter(|slice| slice.partition_path == "city=ny")
            .map(|slice| slice.total_size_bytes())
            .sum();
        assert!(other > 0, "{ctx}");
        // Room for either partition, which differ by a few bytes, so only what
        // the pending plan reads keeps the other one out.
        let limit = planned.max(other);
        let timeline = timeline_names(dir.path());

        let error = table
            .run_clustering(&pending, Some(planned - 1))
            .await
            .unwrap_err();
        assert!(
            matches!(&error, CoreError::InvalidValue(message)
                if message.contains(&format!("reads {planned} bytes"))),
            "{ctx}: {error}"
        );
        assert_eq!(timeline_names(dir.path()), timeline, "{ctx}");
        assert!(data_files_of(dir.path(), &pending).is_empty(), "{ctx}");

        // Neither the pending plan nor a group of the other partition fits.
        let limited = |limit| ClusteringOptions {
            max_input_bytes: Some(limit),
            ..Default::default()
        };
        let error = table.cluster(&limited(1)).await.unwrap_err();
        assert!(
            matches!(error, CoreError::InvalidValue(_)),
            "{ctx}: {error}"
        );
        assert_eq!(timeline_names(dir.path()), timeline, "{ctx}");

        let result = table.cluster(&limited(limit)).await.unwrap();
        assert_eq!(result.requested_time.as_deref(), Some(pending.as_str()));
        assert_eq!(result.num_replaced_file_groups, 2, "{ctx}");
        assert!(
            !timeline_names(dir.path())
                .iter()
                .any(|name| name.ends_with(".clustering.requested") && !name.starts_with(&pending)),
            "{ctx}"
        );

        let next = table.cluster(&ClusteringOptions::default()).await.unwrap();
        let replaced = replace_commit(dir.path(), next.requested_time.as_deref().unwrap())
            .partition_to_replace_file_ids
            .unwrap();
        assert_eq!(replaced.keys().collect::<Vec<_>>(), ["city=ny"], "{ctx}");
        assert_eq!(replaced["city=ny"].len(), 2, "{ctx}");
        assert_eq!(without_files(&snapshot(&table).await), before, "{ctx}");
        // The calls come to an end.
        assert_eq!(
            table.cluster(&ClusteringOptions::default()).await.unwrap(),
            ClusteringResult::default(),
            "{ctx}"
        );
    }
}

/// Of two pending plans, `cluster` runs the first and leaves the one that no
/// longer fits as it is, also when a crash left it inflight, for a later call.
#[tokio::test]
async fn test_cluster_leaves_a_pending_plan_over_what_is_left() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let mut pending = Vec::new();
    for city in ["city=sf", "city=ny"] {
        let options = ClusteringOptions {
            partitions: Some(vec![city.to_string()]),
            ..Default::default()
        };
        pending.push(table.schedule_clustering(&options).await.unwrap().unwrap());
    }
    let inflight = format!("{}.clustering.inflight", pending[1]);
    std::fs::write(dir.path().join(".hoodie/timeline").join(&inflight), "").unwrap();
    // Room for either plan, which differ by a few bytes, and not for both.
    let limit = pending
        .iter()
        .map(|instant| planned_group_bytes(dir.path(), instant).into_iter().sum())
        .max();
    let limited = ClusteringOptions {
        max_input_bytes: limit,
        ..Default::default()
    };
    let result = table.cluster(&limited).await.unwrap();
    assert_eq!(result.requested_time.as_ref(), Some(&pending[0]));
    let names = timeline_names(dir.path());
    let kept: Vec<_> = names
        .iter()
        .filter(|n| n.starts_with(&pending[1]))
        .collect();
    assert_eq!(
        kept,
        [&inflight, &format!("{}.clustering.requested", pending[1])]
    );
    assert!(
        !names.iter().any(|name| name.ends_with(".rollback")),
        "{names:?}"
    );
    assert!(
        !dir.path()
            .join(crate::write::heartbeat::heartbeat_path(&pending[1]))
            .exists()
    );

    let result = table.cluster(&limited).await.unwrap();
    assert_eq!(result.requested_time.as_ref(), Some(&pending[1]));
}

/// Tasks run together only while their weights fit the budget, whatever the
/// parallelism.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_run_within_budget_bounds_what_runs_at_once() {
    use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
    for (weight, at_once) in [(1, 4), (2, 2), (3, 1), (4, 1)] {
        let (running, most) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
        let tasks = (0..6)
            .map(|index| {
                let (running, most) = (running.clone(), most.clone());
                let task = async move {
                    most.fetch_max(running.fetch_add(1, SeqCst) + 1, SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    running.fetch_sub(1, SeqCst);
                    Ok(index)
                };
                (
                    weight,
                    Box::pin(task) as futures::future::BoxFuture<'static, Result<i32>>,
                )
            })
            .collect();
        let results = super::cluster::run_within_budget(tasks, 4, 8).await;
        let results: Vec<i32> = results.into_iter().map(Result::unwrap).collect();
        assert_eq!(results, [0, 1, 2, 3, 4, 5]);
        assert_eq!(most.load(SeqCst), at_once, "weight {weight}");
    }
}

/// A group's rows come out in order across its slices' batches and in bounded
/// chunks, sorted with nulls first or as they were read.
#[test]
fn test_rows_in_order_chunks_a_group_across_its_batches() {
    use super::cluster::{CHUNK_ROWS, rows_in_order, sort_order};
    let part = |values: Vec<Option<String>>| {
        RecordBatch::try_from_iter_with_nullable([(
            "id",
            Arc::new(StringArray::from(values)) as ArrayRef,
            true,
        )])
        .unwrap()
    };
    let key = |i: usize| Some(format!("{i:06}"));
    let odd: Vec<_> = (0..CHUNK_ROWS).rev().map(|i| key(2 * i + 1)).collect();
    let mut even: Vec<_> = (0..CHUNK_ROWS).map(|i| key(2 * i)).collect();
    even.push(None);
    let read: Vec<_> = odd.iter().chain(&even).cloned().collect();
    let batches = [part(odd), part(even)];
    let mut sorted = read.clone();
    sorted.sort();

    for (columns, expected) in [(vec!["id".to_string()], sorted), (vec![], read)] {
        let order = sort_order(&batches, &columns).unwrap();
        for (start, len) in [(0, expected.len()), (5, CHUNK_ROWS + 7), (3, 1), (4, 0)] {
            let chunks = rows_in_order(&batches, order.as_ref(), start, len).unwrap();
            assert!(
                chunks
                    .iter()
                    .all(|chunk| (1..=CHUNK_ROWS).contains(&chunk.num_rows()))
            );
            let rows: Vec<Option<String>> = chunks
                .iter()
                .flat_map(|chunk| {
                    let ids = chunk
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    ids.iter()
                        .map(|id| id.map(str::to_string))
                        .collect::<Vec<_>>()
                })
                .collect();
            assert_eq!(
                rows,
                expected[start..start + len],
                "{columns:?} {start} {len}"
            );
        }
    }
}

/// A sort column the table cannot be sorted by is refused before a plan no run
/// could take is stored; a table without commits has no columns to check and
/// nothing to cluster.
#[tokio::test]
async fn test_cluster_refuses_an_unknown_sort_column_before_storing_a_plan() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = table_of(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let by = |column: &str| ClusteringOptions {
        sort_columns: vec!["ts".to_string(), column.to_string()],
        ..Default::default()
    };
    assert_eq!(table.schedule_clustering(&by("nope")).await.unwrap(), None);

    table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    let timeline = timeline_names(dir.path());
    for (column, expected) in [
        ("nope", "'nope' is not a column"),
        ("city.name", "nested field"),
    ] {
        for error in [
            table.plan_clustering(&by(column)).await.unwrap_err(),
            table.schedule_clustering(&by(column)).await.unwrap_err(),
            table.cluster(&by(column)).await.unwrap_err(),
        ] {
            assert!(
                matches!(&error, CoreError::Unsupported(m) if m.contains(expected)),
                "{column}: {error}"
            );
        }
    }
    assert_eq!(timeline_names(dir.path()), timeline);
    assert!(
        table
            .schedule_clustering(&by("CITY"))
            .await
            .unwrap()
            .is_some()
    );
}

/// A plan this build cannot run is refused before the instant moves to
/// inflight, writing nothing, and stays requested for an engine that can.
async fn assert_refused_before_running(
    table: &mut Table,
    path: &Path,
    instant: &str,
    expected: &str,
) {
    let timeline = timeline_names(path);
    let error = table.run_clustering(instant, None).await.unwrap_err();
    assert!(
        matches!(&error, CoreError::Unsupported(message) if message.contains(expected)),
        "{error}"
    );
    assert_eq!(timeline_names(path), timeline);
    assert!(data_files_of(path, instant).is_empty());
    assert!(
        !path
            .join(crate::write::heartbeat::heartbeat_path(instant))
            .exists()
    );
}

#[tokio::test]
async fn test_run_clustering_refuses_a_group_spanning_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let mut plan = requested_plan(dir.path(), &instant);
    let groups = plan.input_groups.as_mut().unwrap();
    assert_eq!(groups.len(), 2);
    let moved = groups.pop().unwrap().slices.unwrap();
    groups[0].slices.as_mut().unwrap().extend(moved);
    store_plan(dir.path(), &instant, &plan);
    assert_refused_before_running(&mut table, dir.path(), &instant, "reads partitions").await;
}

#[tokio::test]
async fn test_run_clustering_refuses_a_slice_over_a_bootstrap_file() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let mut plan = requested_plan(dir.path(), &instant);
    let slice = &mut plan.input_groups.as_mut().unwrap()[0]
        .slices
        .as_mut()
        .unwrap()[0];
    slice.bootstrap_file_path = Some("/source/city=sf/part-0.parquet".to_string());
    store_plan(dir.path(), &instant, &plan);
    assert_refused_before_running(&mut table, dir.path(), &instant, "bootstrap file").await;
}

/// The plan's sort columns with `columns` in place of what it was planned with.
fn store_sort_columns(path: &Path, instant: &str, columns: &str) {
    let mut plan = requested_plan(path, instant);
    plan.strategy
        .as_mut()
        .unwrap()
        .strategy_params
        .get_or_insert_with(Default::default)
        .insert(SORT_COLUMNS.to_string(), columns.to_string());
    store_plan(path, instant, &plan);
}

/// A sort column named in another case resolves to the table's column, as
/// Spark resolves it by default, and the rows are sorted by it.
#[tokio::test]
async fn test_run_clustering_resolves_a_sort_column_in_another_case() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    store_sort_columns(dir.path(), &instant, "TS");

    table.run_clustering(&instant, None).await.unwrap();

    let slice = table
        .get_file_slices(&ReadOptions::new())
        .await
        .unwrap()
        .into_iter()
        .find(|slice| slice.partition_path == "city=sf")
        .unwrap();
    let rows = table
        .create_file_group_reader_for_write()
        .await
        .unwrap()
        .read_file_slice(&slice, &ReadOptions::new())
        .await
        .unwrap();
    // b (ts 1) before a (ts 2); unsorted, a's slice is read first.
    assert_eq!(
        string_column(&rows, "id")
            .unwrap()
            .iter()
            .flatten()
            .collect::<Vec<_>>(),
        ["b", "a"]
    );
}

/// A plan whose sort column is nested or not a column, or that names a file
/// gone from storage, is refused before the instant moves to inflight, and
/// `cluster` leaves it requested and runs the next plan.
#[tokio::test]
async fn test_cluster_skips_a_plan_it_cannot_run_and_runs_the_next() {
    for case in ["nested", "missing column", "missing file"] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
        let skipped = table
            .schedule_clustering(&ClusteringOptions::default())
            .await
            .unwrap()
            .unwrap();
        let expected = match case {
            "nested" => {
                store_sort_columns(dir.path(), &skipped, "ts.value");
                "nested field"
            }
            "missing column" => {
                store_sort_columns(dir.path(), &skipped, "ts,nope");
                "'nope' is not a column"
            }
            _ => {
                let plan = requested_plan(dir.path(), &skipped);
                let info = &plan.input_groups.as_ref().unwrap()[0]
                    .slices
                    .as_ref()
                    .unwrap()[0];
                let name = info
                    .data_file_path
                    .as_deref()
                    .unwrap()
                    .rsplit('/')
                    .next()
                    .unwrap()
                    .to_string();
                let partition = info.partition_path.clone().unwrap();
                std::fs::remove_file(dir.path().join(&partition).join(&name)).unwrap();
                "which is not on storage"
            }
        };
        let timeline = timeline_names(dir.path());
        let error = table.run_clustering(&skipped, None).await.unwrap_err();
        assert!(
            matches!(
                &error,
                CoreError::Unsupported(message) | CoreError::FileGroup(message)
                    if message.contains(expected)
            ),
            "{case}: {error}"
        );
        assert_eq!(timeline_names(dir.path()), timeline, "{case}");
        assert!(data_files_of(dir.path(), &skipped).is_empty(), "{case}");

        table.append([batch(&[("e", "la", 1)])]).await.unwrap();
        table.append([batch(&[("f", "la", 2)])]).await.unwrap();
        let next = table
            .schedule_clustering(&ClusteringOptions::default())
            .await
            .unwrap()
            .unwrap();
        let result = table.cluster(&ClusteringOptions::default()).await.unwrap();
        assert_eq!(
            result.requested_time.as_deref(),
            Some(next.as_str()),
            "{case}"
        );
        let names = timeline_names(dir.path());
        assert!(
            names.contains(&format!("{skipped}.clustering.requested"))
                && !names.iter().any(|name| name.starts_with(&skipped)
                    && name != &format!("{skipped}.clustering.requested")),
            "{case}: {names:?}"
        );
    }
}

/// A runner whose heartbeat is live cannot complete a clustering another
/// process rolled back while it wrote: it is refused at completion, leaves no
/// file, and the plan stays requested for the next run.
#[tokio::test]
async fn test_run_clustering_rolled_back_elsewhere_is_refused_at_completion() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        &[("hoodie.metadata.enable", "false")],
    )
    .await;
    let before = without_files(&snapshot(&table).await);
    let options = ClusteringOptions {
        partitions: Some(vec!["city=sf".to_string()]),
        ..Default::default()
    };
    let instant = table.schedule_clustering(&options).await.unwrap().unwrap();
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            // The only data file, after which the runner completes.
            move |location| location.as_ref().ends_with(&format!("_{instant}.parquet"))
        },
        Box::pin({
            let (instant, uri) = (instant.clone(), uri.clone());
            async move {
                // The other process reads the heartbeat as expired, as one
                // with another clock does; the runner's own never lapses.
                let heartbeat =
                    Path::new(&uri).join(crate::write::heartbeat::heartbeat_path(&instant));
                let live = std::fs::read(&heartbeat).unwrap();
                std::fs::remove_file(&heartbeat).unwrap();
                let other = Table::new(&uri).await.unwrap();
                crate::write::rollback::claim_pending_clustering(&other, &instant)
                    .await
                    .unwrap();
                crate::write::rollback::revert_clustering_to_requested(&other, &instant)
                    .await
                    .unwrap();
                other.stop_holding(&instant).await;
                std::fs::write(&heartbeat, live).unwrap();
            }
        }),
    );
    let mut stalled = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    let error = stalled.run_clustering(&instant, None).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(
        matches!(error, CoreError::WriteConflict { .. })
            && error.to_string().contains("no longer inflight"),
        "{error}"
    );
    let names = timeline_names(dir.path());
    assert!(
        !names.iter().any(|name| name.ends_with(".replacecommit")),
        "{names:?}"
    );
    assert!(
        names.contains(&format!("{instant}.clustering.requested")),
        "{names:?}"
    );
    assert!(data_files_of(dir.path(), &instant).is_empty());

    let mut table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
    table.run_clustering(&instant, None).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
}

/// A runner that reaches completion after another runner took its
/// clustering over and completed it is refused, removes the files it wrote,
/// and leaves the other runner's replacecommit and data files as they were.
#[tokio::test]
async fn test_run_clustering_completed_by_another_runner_is_refused_and_keeps_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        &[("hoodie.metadata.enable", "false")],
    )
    .await;
    let before = without_files(&snapshot(&table).await);
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let winner = Arc::new(std::sync::Mutex::new(None));
    let data_puts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| {
                // The second data file: the runner has written one already.
                location.as_ref().ends_with(&format!("_{instant}.parquet"))
                    && data_puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1
            }
        },
        Box::pin({
            let (instant, heartbeats, uri, winner) = (
                instant.clone(),
                heartbeats.clone(),
                uri.clone(),
                winner.clone(),
            );
            async move {
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.release(&instant);
                let path = Path::new(&uri);
                std::fs::remove_file(path.join(crate::write::heartbeat::heartbeat_path(&instant)))
                    .unwrap();
                let mut other = Table::new(&uri).await.unwrap();
                other.run_clustering(&instant, None).await.unwrap();
                let completed = timeline_names(path)
                    .into_iter()
                    .find(|name| {
                        name.starts_with(&format!("{instant}_")) && name.ends_with(".replacecommit")
                    })
                    .unwrap();
                let bytes = std::fs::read(path.join(".hoodie/timeline").join(&completed)).unwrap();
                *winner.lock().unwrap() = Some((completed, bytes, data_files_of(path, &instant)));
            }
        }),
    );
    let mut stalled = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    *heartbeats.lock().unwrap() = Some(stalled.heartbeats.clone());
    let error = stalled.run_clustering(&instant, None).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(
        matches!(error, CoreError::WriteConflict { .. })
            && error.to_string().contains("completed it already"),
        "{error}"
    );

    let (completed, bytes, files) = winner.lock().unwrap().clone().unwrap();
    assert_eq!(files.len(), 2);
    assert_eq!(
        std::fs::read(dir.path().join(".hoodie/timeline").join(completed)).unwrap(),
        bytes
    );
    assert_eq!(data_files_of(dir.path(), &instant), files);
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
    assert!(pending_timestamps(&dir.path().join(".hoodie/timeline")).is_empty());
}

/// `(min, max, valueCount, nullCount)` of column `ts` in each record of a
/// stats partition, by the record's file name (a partition path in
/// `partition_stats`), leaving out deleted records.
async fn ts_stats(table: &Table, partition: &str) -> HashMap<String, (i64, i64, i64, i64)> {
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    let batch = table
        .read_metadata_table_partition_arrow(partition, &[])
        .await
        .unwrap();
    let stats = batch
        .column_by_name("ColumnStatsMetadata")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow::array::StructArray>()
        .unwrap();
    let cell = |name: &str, row: usize| {
        ArrayFormatter::try_new(
            stats.column_by_name(name).unwrap().as_ref(),
            &FormatOptions::default(),
        )
        .unwrap()
        .value(row)
        .to_string()
    };
    let wrapped = |formatted: String| -> i64 {
        let start = formatted.rfind("value: ").unwrap() + "value: ".len();
        formatted[start..].trim_end_matches('}').parse().unwrap()
    };
    (0..batch.num_rows())
        .filter(|row| cell("columnName", *row) == "ts" && cell("isDeleted", *row) == "false")
        .map(|row| {
            (
                cell("fileName", row),
                (
                    wrapped(cell("minValue", row)),
                    wrapped(cell("maxValue", row)),
                    cell("valueCount", row).parse().unwrap(),
                    cell("nullCount", row).parse().unwrap(),
                ),
            )
        })
        .collect()
}

/// The column stats of each new file are those of the files it replaced
/// taken together, the replaced files keep theirs until a clean, as in Java,
/// and the partition stats, over the same rows, are unchanged.
#[tokio::test]
async fn test_cluster_column_and_partition_stats_cover_the_replaced_files() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = clusterable(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        &[("hoodie.metadata.index.column.stats.enable", "true")],
    )
    .await;
    let latest_files = |slices: Vec<crate::file_group::file_slice::FileSlice>| {
        slices
            .into_iter()
            .map(|slice| {
                (
                    slice.partition_path.clone(),
                    slice.base_file.unwrap().file_name(),
                )
            })
            .collect::<Vec<_>>()
    };
    let replaced = latest_files(table.get_file_slices(&ReadOptions::new()).await.unwrap());
    let column_before = ts_stats(&table, "column_stats").await;
    let partition_before = ts_stats(&table, "partition_stats").await;
    assert_eq!(partition_before.len(), 2);

    table.cluster(&ClusteringOptions::default()).await.unwrap();

    let column_after = ts_stats(&table, "column_stats").await;
    let new_files = latest_files(table.get_file_slices(&ReadOptions::new()).await.unwrap());
    assert_eq!(new_files.len(), 2);
    for (partition, file) in &new_files {
        let mut expected: Option<(i64, i64, i64, i64)> = None;
        for (_, name) in replaced.iter().filter(|(p, _)| p == partition) {
            let stats = column_before[name];
            expected = Some(match expected {
                None => stats,
                Some(e) => (
                    e.0.min(stats.0),
                    e.1.max(stats.1),
                    e.2 + stats.2,
                    e.3 + stats.3,
                ),
            });
        }
        assert_eq!(
            column_after.get(file),
            expected.as_ref(),
            "{partition}/{file}"
        );
    }
    for (_, name) in &replaced {
        assert_eq!(column_after.get(name), column_before.get(name), "{name}");
    }
    assert_eq!(ts_stats(&table, "partition_stats").await, partition_before);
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

/// A direct write into a file group that another handle clustered, scheduling
/// and completing the clustering while the write ran, is refused under its
/// completion lock: the replacecommit retired the group, so the write's
/// update would be lost. It leaves no data file, and the rows read as the
/// clustering left them.
#[tokio::test]
async fn test_write_into_a_group_clustered_meanwhile_is_refused_at_completion() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let before = without_files(&snapshot(&table).await);
    let clustered = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        |location| {
            let location = location.as_ref();
            location.contains("/city=sf/") && location.ends_with(".parquet")
        },
        Box::pin({
            let (uri, clustered) = (uri.clone(), clustered.clone());
            async move {
                let mut other = Table::new(&uri).await.unwrap();
                let instant = other
                    .schedule_clustering(&ClusteringOptions::default())
                    .await
                    .unwrap()
                    .unwrap();
                other.run_clustering(&instant, None).await.unwrap();
                *clustered.lock().unwrap() = Some(instant);
            }
        }),
    );
    let mut writer = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    let error = writer.upsert([batch(&[("a", "sf", 9)])]).await.unwrap_err();
    assert!(!store.is_armed());
    let clustering = clustered.lock().unwrap().clone().unwrap();
    assert!(
        matches!(
            &error,
            CoreError::WriteConflict {
                reason: crate::error::WriteConflictReason::ConflictingWrite,
                message,
            } if message.contains("a replacecommit retired file group")
        ),
        "{error}"
    );
    let upsert = timeline_names(dir.path())
        .into_iter()
        .filter_map(|name| name.strip_suffix(".commit.requested").map(str::to_string))
        .max()
        .unwrap();
    assert!(upsert < clustering, "the write started first");
    assert!(data_files_of(dir.path(), &upsert).is_empty());
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
}

/// A sort column whose name matches two columns but for case is ambiguous,
/// as Spark finds it, and refused; one matching a single column in another
/// case resolves to it.
#[test]
fn test_sort_column_matching_two_columns_but_for_case_is_ambiguous() {
    let schema = Schema::new(vec![
        Field::new("ts", DataType::Int64, true),
        Field::new("TS", DataType::Int64, true),
        Field::new("city", DataType::Utf8, true),
    ]);
    let error = super::cluster::resolve_sort_column(&schema, "Ts").unwrap_err();
    assert!(
        error.contains("is ambiguous between columns 'ts' and 'TS'"),
        "{error}"
    );
    assert_eq!(
        super::cluster::resolve_sort_column(&schema, "CITY").unwrap(),
        "city"
    );
}

/// A direct write into a file group of a clustering plan another process
/// stored after the write listed the timeline is refused at its completion
/// while a handle of this process is running that plan: starting the run
/// moves this process's count, so the write finds the inflight plan. The run
/// then completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_write_into_a_group_of_another_processes_plan_running_here_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let before = without_files(&snapshot(&table).await);
    let elsewhere = tempfile::tempdir().unwrap();
    copy_dir(dir.path(), elsewhere.path());
    let (release, released) = tokio::sync::oneshot::channel::<()>();
    let released = Arc::new(std::sync::Mutex::new(Some(released)));
    let running = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        |location| {
            let location = location.as_ref();
            location.contains("/city=sf/") && location.ends_with(".parquet")
        },
        Box::pin({
            let (path, uri, elsewhere, released, running) = (
                dir.path().to_path_buf(),
                uri.clone(),
                elsewhere.path().to_path_buf(),
                released.clone(),
                running.clone(),
            );
            async move {
                let mut planner = Table::new(elsewhere.to_str().unwrap()).await.unwrap();
                let instant = planner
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
                // The run is held at its first data file, after its inflight
                // file and before its completion.
                let (started, held) = tokio::sync::oneshot::channel::<()>();
                let released = released.lock().unwrap().take().unwrap();
                let runner_store = crate::storage::fault::BeforeRequestStore::before_put(
                    Arc::new(object_store::local::LocalFileSystem::new()),
                    {
                        let instant = instant.clone();
                        move |location| {
                            let location = location.as_ref();
                            location.ends_with(".parquet") && location.contains(&instant)
                        }
                    },
                    Box::pin(async move {
                        started.send(()).unwrap();
                        released.await.unwrap();
                    }),
                );
                let mut runner = crate::table::builder::TableBuilder::from_base_uri(&uri)
                    .with_object_store(runner_store)
                    .build()
                    .await
                    .unwrap();
                let run = tokio::spawn({
                    let instant = instant.clone();
                    async move { runner.run_clustering(&instant, None).await.map(|_| ()) }
                });
                held.await.unwrap();
                assert!(
                    path.join(format!(".hoodie/timeline/{instant}.clustering.inflight"))
                        .exists()
                );
                *running.lock().unwrap() = Some((instant, run));
            }
        }),
    );
    let mut writer = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    let error = writer.upsert([batch(&[("a", "sf", 9)])]).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(
        matches!(
            &error,
            CoreError::WriteConflict {
                reason: crate::error::WriteConflictReason::ConflictingWrite,
                message,
            } if message.contains("pending clustering")
        ),
        "{error}"
    );
    let upsert = timeline_names(dir.path())
        .into_iter()
        .filter_map(|name| name.strip_suffix(".commit.requested").map(str::to_string))
        .max()
        .unwrap();
    assert!(data_files_of(dir.path(), &upsert).is_empty());
    release.send(()).unwrap();
    let (instant, run) = running.lock().unwrap().take().unwrap();
    run.await.unwrap().unwrap();
    assert!(
        timeline_names(dir.path()).iter().any(
            |name| name.starts_with(&format!("{instant}_")) && name.ends_with(".replacecommit")
        ),
        "{:?}",
        timeline_names(dir.path())
    );
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
}

/// A direct write into a file group of a clustering plan another process
/// stored after the write listed the timeline, which a handle of this process
/// then ran and completed while the write was in flight, is refused at its
/// completion: the run moves this process's count, so the write re-checks
/// the groups the replacecommit retired, and its update is not lost.
#[tokio::test]
async fn test_write_into_a_group_another_processes_plan_retired_meanwhile_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let before = without_files(&snapshot(&table).await);
    // The plan is made on a copy of the table, as another process would make
    // it, so scheduling it moves no count of this table.
    let elsewhere = tempfile::tempdir().unwrap();
    copy_dir(dir.path(), elsewhere.path());
    let clustered = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        |location| {
            let location = location.as_ref();
            location.contains("/city=sf/") && location.ends_with(".parquet")
        },
        Box::pin({
            let (path, uri, elsewhere, clustered) = (
                dir.path().to_path_buf(),
                uri.clone(),
                elsewhere.path().to_path_buf(),
                clustered.clone(),
            );
            async move {
                let mut planner = Table::new(elsewhere.to_str().unwrap()).await.unwrap();
                let instant = planner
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
                let mut runner = Table::new(&uri).await.unwrap();
                runner.run_clustering(&instant, None).await.unwrap();
                *clustered.lock().unwrap() = Some(instant);
            }
        }),
    );
    let mut writer = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    let error = writer.upsert([batch(&[("a", "sf", 9)])]).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(clustered.lock().unwrap().is_some());
    assert!(
        matches!(
            &error,
            CoreError::WriteConflict {
                reason: crate::error::WriteConflictReason::ConflictingWrite,
                message,
            } if message.contains("a replacecommit retired file group")
        ),
        "{error}"
    );
    let upsert = timeline_names(dir.path())
        .into_iter()
        .filter_map(|name| name.strip_suffix(".commit.requested").map(str::to_string))
        .max()
        .unwrap();
    assert!(data_files_of(dir.path(), &upsert).is_empty());
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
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

/// A commit open since before the clustering adds a column while the
/// clustering runs. The clustering, requested later, would hide the column from
/// readers, so it is refused, and the next run of its plan keeps the column. A
/// commit requested after the clustering, or one that changes no column, does
/// not refuse it.
#[tokio::test]
async fn test_run_clustering_refused_when_a_commit_changed_the_schema_meanwhile() {
    for (opened_before, adds_column) in [(true, true), (false, true), (true, false)] {
        clusters_beside_a_staged_commit(opened_before, adds_column).await;
    }
}

async fn clusters_beside_a_staged_commit(opened_before: bool, adds_column: bool) {
    let ctx = format!("opened before {opened_before}, adds a column {adds_column}");
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let mut writer = Table::new(&uri).await.unwrap();
    let mut instant = None;
    if !opened_before {
        instant = table
            .schedule_clustering(&ClusteringOptions::default())
            .await
            .unwrap();
    }
    let staged = writer
        .start_commit(WriteOperationType::BulkInsert)
        .await
        .unwrap();
    let mut fields: Vec<Field> = batch(&[])
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    if adds_column {
        fields.push(Field::new("note", DataType::Utf8, true));
    }
    let schema = Arc::new(Schema::new(fields));
    let text = |value: &str| Arc::new(StringArray::from(vec![value])) as ArrayRef;
    let mut columns = vec![
        ("_hoodie_record_key", text("z")),
        ("id", text("z")),
        ("city", text("sf")),
        ("ts", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
    ];
    if adds_column {
        columns.push(("note", text("added")));
    }
    let evolved = RecordBatch::try_from_iter(columns).unwrap();
    let mut handle = CreateHandle::builder(writer.base_url().as_str())
        .with_resolved_options(writer.hudi_options())
        .with_data_schema(schema.clone())
        .with_instant_time(&staged)
        .with_partition_path("city=sf")
        .with_file_id("evolved")
        .with_write_token("0-1-0")
        .with_task_partition_id(0)
        .build()
        .unwrap();
    handle.write(&evolved).await.unwrap();
    let status = handle.close().await.unwrap();

    if opened_before {
        instant = table
            .schedule_clustering(&ClusteringOptions::default())
            .await
            .unwrap();
    }
    let instant = instant.unwrap();
    assert_eq!(staged < instant, opened_before);
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| location.as_ref().ends_with(&format!("_{instant}.parquet"))
        },
        Box::pin(async move {
            writer
                .commit(&staged, vec![status], &schema, &CommitOptions::default())
                .await
                .unwrap();
        }),
    );
    let mut running = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    let refused = running.run_clustering(&instant, None).await.err();
    assert!(!store.is_armed());
    assert_eq!(refused.is_some(), opened_before && adds_column, "{ctx}");

    let has_note = |table: &Table| {
        let table = table.clone();
        async move {
            let batches = table.read(&ReadOptions::new()).await.unwrap();
            batches
                .iter()
                .filter_map(|batch| batch.column_by_name("note"))
                .map(|notes| notes.len() - notes.null_count())
                .sum::<usize>()
        }
    };
    let notes = usize::from(adds_column);
    let mut table = Table::new(&uri).await.unwrap();
    assert_eq!(has_note(&table).await, notes, "{ctx}");
    let Some(error) = refused else {
        return;
    };
    assert!(
        matches!(error, CoreError::WriteConflict { .. })
            && error.to_string().contains("changed the table's schema"),
        "{error}"
    );
    assert!(data_files_of(dir.path(), &instant).is_empty());
    let before = without_files(&snapshot(&table).await);
    table.run_clustering(&instant, None).await.unwrap();
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(has_note(&table).await, notes);
    assert_eq!(without_files(&snapshot(&table).await), before);
}

/// A copy-on-write table clusters with either file group reader version, over
/// files written before and after a column was added.
#[tokio::test]
async fn test_cluster_copy_on_write_with_reader_version_one() {
    let dir = tempfile::tempdir().unwrap();
    let options = [
        ("hoodie.read.file.group.reader.version", "1"),
        NO_SMALL_FILES,
    ];
    let mut table = table_of(dir.path(), TableTypeValue::CopyOnWrite, &options).await;
    table.append([batch(&[("a", "sf", 1)])]).await.unwrap();
    let mut fields: Vec<Field> = batch(&[])
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    fields.push(Field::new("note", DataType::Utf8, true));
    let schema = Arc::new(Schema::new(fields));
    let text = |value: &str| Arc::new(StringArray::from(vec![value])) as ArrayRef;
    let evolved = RecordBatch::try_from_iter([
        ("_hoodie_record_key", text("b")),
        ("id", text("b")),
        ("city", text("sf")),
        ("ts", Arc::new(Int64Array::from(vec![2]))),
        ("note", text("added")),
    ])
    .unwrap();
    let instant = table
        .start_commit(WriteOperationType::BulkInsert)
        .await
        .unwrap();
    let mut handle = CreateHandle::builder(table.base_url().as_str())
        .with_resolved_options(table.hudi_options())
        .with_data_schema(schema.clone())
        .with_instant_time(&instant)
        .with_partition_path("city=sf")
        .with_file_id("evolved")
        .with_write_token("0-1-0")
        .with_task_partition_id(0)
        .build()
        .unwrap();
    handle.write(&evolved).await.unwrap();
    let status = handle.close().await.unwrap();
    table
        .commit(&instant, vec![status], &schema, &CommitOptions::default())
        .await
        .unwrap();

    let result = table.cluster(&ClusteringOptions::default()).await.unwrap();
    assert_eq!(result.num_replaced_file_groups, 2);
    assert_eq!(result.num_writes, 2);
    let rows = table.read(&ReadOptions::new()).await.unwrap();
    let mut notes: Vec<(String, Option<String>)> = rows
        .iter()
        .flat_map(|rows| {
            let column = |name: &str| {
                rows.column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .clone()
            };
            let (ids, notes) = (column("id"), column("note"));
            (0..rows.num_rows())
                .map(|row| {
                    let note = notes.is_valid(row).then(|| notes.value(row).to_string());
                    (ids.value(row).to_string(), note)
                })
                .collect::<Vec<_>>()
        })
        .collect();
    notes.sort();
    assert_eq!(
        notes,
        [
            ("a".to_string(), None),
            ("b".to_string(), Some("added".to_string()))
        ]
    );
}
