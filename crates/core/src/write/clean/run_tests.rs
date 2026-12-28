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
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow::array::{Int64Array, StringArray};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema};

use super::run::{Claim, run_pending};
use crate::config::read_options::ReadOptions;
use crate::error::CoreError;
use crate::metadata::clean::{CleanerPlan, HoodieCleanMetadata};
use crate::table::Table;
use crate::table::builder::TableBuilder;
use crate::timeline::instant::Action;

fn batch(rows: &[(&'static str, &'static str, i64, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let strings = |f: fn(&(&'static str, &'static str, i64, i64)) -> &'static str| {
        Arc::new(StringArray::from(rows.iter().map(f).collect::<Vec<_>>())) as ArrayRef
    };
    let ints = |f: fn(&(&'static str, &'static str, i64, i64)) -> i64| {
        Arc::new(Int64Array::from(rows.iter().map(f).collect::<Vec<_>>())) as ArrayRef
    };
    RecordBatch::try_new(
        schema,
        vec![
            strings(|r| r.0),
            strings(|r| r.1),
            ints(|r| r.2),
            ints(|r| r.3),
        ],
    )
    .unwrap()
}

type Row = (String, String, i64, i64);

async fn rows_with(table: &Table, options: &ReadOptions) -> crate::Result<Vec<Row>> {
    let mut rows = Vec::new();
    for batch in table.read(options).await? {
        let s = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone()
        };
        let i = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .clone()
        };
        let (id, city, ts, v) = (s("id"), s("city"), i("ts"), i("v"));
        for row in 0..batch.num_rows() {
            rows.push((
                id.value(row).to_string(),
                city.value(row).to_string(),
                ts.value(row),
                v.value(row),
            ));
        }
    }
    rows.sort();
    Ok(rows)
}

async fn rows(table: &Table) -> Vec<Row> {
    rows_with(table, &ReadOptions::new()).await.unwrap()
}

/// A metadata table with its files and column stats partitions.
const WITH_MDT: [(&str, &str); 2] = [
    ("hoodie.metadata.enable", "true"),
    ("hoodie.metadata.index.column.stats.enable", "true"),
];
const WITHOUT_MDT: [(&str, &str); 1] = [("hoodie.metadata.enable", "false")];

/// A partitioned copy-on-write table cleaning under `KEEP_LATEST_COMMITS`
/// with one commit retained, after three writes to one file group in each
/// of two partitions: a clean is due and deletes the first version of each.
async fn cleanable_table(dir: &Path, options: &[(&str, &str)]) -> Table {
    let mut builder = Table::create(dir.to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .with_option("hoodie.clean.commits.retained", "1");
    for (key, value) in options {
        builder = match *key {
            "hoodie.metadata.enable" => builder.with_metadata_table_enabled(*value == "true"),
            "hoodie.metadata.index.column.stats.enable" => {
                builder.with_column_stats_enabled(*value == "true")
            }
            _ => builder.with_option(*key, *value),
        };
    }
    let mut table = builder.create().await.unwrap();
    table
        .append([batch(&[("a", "sf", 1, 10), ("c", "ny", 1, 30)])])
        .await
        .unwrap();
    for version in 2..=3 {
        table
            .upsert([batch(&[
                ("a", "sf", version, 10 + version),
                ("c", "ny", version, 30 + version),
            ])])
            .await
            .unwrap();
    }
    table
}

fn timeline_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join(".hoodie/timeline"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .filter(|name| name.starts_with(|c: char| c.is_ascii_digit()))
        .collect();
    names.sort();
    names
}

/// The completed clean files of the timeline at `dir`.
fn completed_cleans(dir: &Path) -> Vec<String> {
    timeline_files(dir)
        .into_iter()
        .filter(|name| name.ends_with(".clean") && name.contains('_'))
        .collect()
}

/// Timestamps of instants on the timeline directory `dir` with no completed
/// file.
fn pending_timestamps(dir: &Path) -> BTreeSet<String> {
    let names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with(|c: char| c.is_ascii_digit()))
        .collect();
    let timestamp = |name: &str| name.split(['_', '.']).next().unwrap().to_string();
    let completed: BTreeSet<String> = names
        .iter()
        .filter(|name| !name.ends_with(".requested") && !name.ends_with(".inflight"))
        .map(|name| timestamp(name))
        .collect();
    names
        .iter()
        .map(|name| timestamp(name))
        .filter(|ts| !completed.contains(ts))
        .collect()
}

fn read_clean_metadata(dir: &Path, instant: &str) -> HoodieCleanMetadata {
    let name = completed_cleans(dir)
        .into_iter()
        .find(|name| name.starts_with(&format!("{instant}_")))
        .unwrap_or_else(|| panic!("clean {instant} is not completed"));
    HoodieCleanMetadata::from_avro_bytes(
        &std::fs::read(dir.join(".hoodie/timeline").join(name)).unwrap(),
    )
    .unwrap()
}

fn read_plan(dir: &Path, instant: &str) -> CleanerPlan {
    CleanerPlan::from_avro_bytes(
        &std::fs::read(
            dir.join(".hoodie/timeline")
                .join(format!("{instant}.clean.requested")),
        )
        .unwrap(),
    )
    .unwrap()
}

/// `partition/name` of each file a plan deletes.
fn planned_files(plan: &CleanerPlan) -> BTreeSet<String> {
    plan.file_paths_to_be_deleted_per_partition
        .iter()
        .flatten()
        .flat_map(|(partition, files)| {
            files.iter().map(move |file| {
                let path = file.file_path.as_deref().unwrap();
                format!("{partition}/{}", path.rsplit('/').next().unwrap())
            })
        })
        .collect()
}

/// `partition/name` of each data file on storage.
fn data_files(dir: &Path) -> BTreeSet<String> {
    let mut files = BTreeSet::new();
    for partition in std::fs::read_dir(dir).unwrap() {
        let partition = partition.unwrap();
        let name = partition.file_name().to_string_lossy().to_string();
        if name.starts_with('.') || !partition.file_type().unwrap().is_dir() {
            continue;
        }
        for file in std::fs::read_dir(partition.path()).unwrap() {
            let file = file.unwrap().file_name().to_string_lossy().to_string();
            // Log files are hidden; partition metadata is not a data file.
            if !file.starts_with(".hoodie") {
                files.insert(format!("{name}/{file}"));
            }
        }
    }
    files
}

/// `partition/name` of each live file the metadata table's `files`
/// partition lists, and the partitions `__all_partitions__` lists.
async fn metadata_files(dir: &Path) -> (BTreeSet<String>, BTreeSet<String>) {
    let table = Table::new(dir.to_str().unwrap()).await.unwrap();
    let schema = table.get_partition_schema().await.unwrap();
    let pruner =
        crate::table::partition::PartitionPruner::new(&[], &schema, table.hudi_configs.as_ref())
            .unwrap();
    let records = table
        .read_metadata_table_files_partition(&pruner)
        .await
        .unwrap();
    let files = records
        .iter()
        .filter(|(partition, _)| partition.as_str() != "__all_partitions__")
        .flat_map(|(partition, record)| {
            record
                .active_file_names()
                .into_iter()
                .map(move |name| format!("{partition}/{name}"))
        })
        .collect();
    let partitions = records["__all_partitions__"]
        .active_file_names()
        .into_iter()
        .map(str::to_string)
        .collect();
    (files, partitions)
}

/// A clean deletes the files its plan names, completes as a `.clean` whose
/// metadata takes Java's shape, and leaves the metadata table, reads with
/// and without it, and time travel as Java does.
#[tokio::test]
async fn test_clean_deletes_planned_files_and_completes_in_java_shape() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = cleanable_table(dir.path(), &WITH_MDT).await;
    let before = rows(&table).await;
    let first_commit = timeline_files(dir.path())
        .into_iter()
        .find(|name| name.ends_with(".commit"))
        .unwrap();
    let first_commit = first_commit.split('_').next().unwrap().to_string();

    let result = table.clean().await.unwrap();
    let instant = result.requested_time.clone().unwrap();
    assert_eq!(result.num_files_deleted, 2);
    assert_eq!(result.num_partitions_deleted, 0);
    let plan = read_plan(dir.path(), &instant);
    let planned = planned_files(&plan);
    assert_eq!(planned.len(), 2);
    let on_storage = data_files(dir.path());
    assert!(on_storage.is_disjoint(&planned), "{on_storage:?}");
    assert!(
        dir.path()
            .join(format!(".hoodie/timeline/{instant}.clean.inflight"))
            .exists()
    );
    assert!(pending_timestamps(&dir.path().join(".hoodie/timeline")).is_empty());
    assert!(pending_timestamps(&dir.path().join(".hoodie/metadata/.hoodie/timeline")).is_empty());

    let metadata = read_clean_metadata(dir.path(), &instant);
    assert_eq!(metadata.start_clean_time, instant);
    assert_eq!(metadata.total_files_deleted, 2);
    assert_eq!(metadata.version, Some(2));
    assert_eq!(
        Some(metadata.earliest_commit_to_retain.clone()),
        plan.earliest_instant_to_retain.map(|i| i.timestamp)
    );
    assert_eq!(
        result.earliest_commit_to_retain,
        Some(metadata.earliest_commit_to_retain.clone())
    );
    assert_eq!(
        metadata.last_completed_commit_timestamp,
        plan.last_completed_commit_timestamp
    );
    assert_eq!(metadata.bootstrap_partition_metadata, Some(BTreeMap::new()));
    assert_eq!(
        metadata.partition_metadata.keys().collect::<Vec<_>>(),
        ["city=ny", "city=sf"]
    );
    for (partition, stat) in &metadata.partition_metadata {
        assert_eq!(&stat.partition_path, partition);
        assert_eq!(stat.policy, "KEEP_LATEST_COMMITS");
        assert_eq!(stat.delete_path_patterns.len(), 1);
        assert_eq!(stat.success_delete_files, stat.delete_path_patterns);
        assert!(stat.failed_delete_files.is_empty());
        assert_eq!(stat.is_partition_deleted, Some(false));
        let name = &stat.delete_path_patterns[0];
        assert!(planned.contains(&format!("{partition}/{name}")), "{name}");
    }

    // The metadata table lists what storage holds, the deleted files as
    // deleted, and drops their column stats.
    let (listed, partitions) = metadata_files(dir.path()).await;
    assert_eq!(listed, data_files(dir.path()));
    assert_eq!(
        partitions,
        BTreeSet::from(["city=ny".into(), "city=sf".into()])
    );
    let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let mut wanted = HashMap::new();
    for file in &planned {
        let (partition, name) = file.split_once('/').unwrap();
        wanted.insert(
            crate::metadata::table::hash::column_stats_index_key(partition, name, "v"),
            (name.to_string(), "v".to_string()),
        );
    }
    let valid = reader.valid_metadata_instants().await.unwrap();
    let stats = crate::write::metadata::load_column_stats_records(
        reader.file_system_view.storage.clone(),
        reader.hudi_configs.clone(),
        &wanted,
        &valid,
        None,
        1,
    )
    .await
    .unwrap();
    assert_eq!(stats.len(), 2, "{stats:?}");
    assert!(stats.values().all(|stat| stat.is_deleted), "{stats:?}");

    assert_eq!(rows(&reader).await, before);
    let without = Table::new_with_options(dir.path().to_str().unwrap(), WITHOUT_MDT)
        .await
        .unwrap();
    assert_eq!(rows(&without).await, before);
    match rows_with(
        &reader,
        &ReadOptions::new().with_as_of_timestamp(&first_commit),
    )
    .await
    {
        Err(CoreError::InvalidValue(message)) => {
            assert!(message.contains("Cleaner cleaned up"), "{message}")
        }
        other => panic!("{other:?}"),
    }
}

/// Scheduling stores the plan `plan_clean` gives as `.clean.requested`,
/// without a heartbeat left behind, and `run_clean` completes it.
#[tokio::test]
async fn test_schedule_clean_stores_the_plan_and_run_clean_completes_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = cleanable_table(dir.path(), &WITHOUT_MDT).await;
    let expected = table.plan_clean().await.unwrap().unwrap();
    let instant = table.schedule_clean().await.unwrap().unwrap();
    let plan = read_plan(dir.path(), &instant);
    assert_eq!(planned_files(&plan), planned_files(&expected));
    assert_eq!(plan.policy, expected.policy);
    assert_eq!(
        plan.earliest_instant_to_retain,
        expected.earliest_instant_to_retain
    );
    assert_eq!(
        pending_timestamps(&dir.path().join(".hoodie/timeline")),
        BTreeSet::from([instant.clone()])
    );
    assert!(
        !dir.path()
            .join(format!(".hoodie/timeline/{instant}.clean.inflight"))
            .exists()
    );
    assert!(
        !dir.path()
            .join(crate::write::heartbeat::heartbeat_path(&instant))
            .exists()
    );

    let mut other = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let result = other.run_clean(&instant).await.unwrap();
    assert_eq!(result.requested_time.as_deref(), Some(instant.as_str()));
    assert_eq!(result.num_files_deleted, 2);
    assert!(data_files(dir.path()).is_disjoint(&planned_files(&plan)));
    assert_eq!(completed_cleans(dir.path()).len(), 1);
    let error = other.run_clean(&instant).await.unwrap_err();
    assert!(matches!(error, CoreError::InvalidValue(_)), "{error}");
}

/// Nothing is scheduled, and nothing written, below the commit trigger;
/// with the trigger met again, a clean is.
#[tokio::test]
async fn test_schedule_clean_with_nothing_due_writes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = cleanable_table(dir.path(), &WITHOUT_MDT).await;
    let files = timeline_files(dir.path());
    let mut held = Table::new_with_options(
        dir.path().to_str().unwrap(),
        [("hoodie.clean.trigger.max.commits", "4")],
    )
    .await
    .unwrap();
    assert_eq!(held.schedule_clean().await.unwrap(), None);
    assert_eq!(held.clean().await.unwrap(), Default::default());
    assert_eq!(timeline_files(dir.path()), files);

    table.clean().await.unwrap();
    let files = timeline_files(dir.path());
    // The clean just completed after every commit: none is due.
    let mut again = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(again.schedule_clean().await.unwrap(), None);
    assert_eq!(timeline_files(dir.path()), files);
    // A commit later the trigger is met again.
    again.upsert([batch(&[("a", "sf", 4, 14)])]).await.unwrap();
    assert!(again.schedule_clean().await.unwrap().is_some());
}

/// On a version 6 table every clean entry point is refused before it
/// changes anything.
#[tokio::test]
async fn test_clean_refuses_a_version_6_table() {
    let dir = super::tests::fixture("v6_cow").join("table");
    let pending = timeline_files_v6(&dir);
    let instant = pending
        .iter()
        .find_map(|name| name.strip_suffix(".clean.requested"))
        .unwrap()
        .to_string();
    let mut table = Table::new(dir.to_str().unwrap()).await.unwrap();
    for result in [
        table.schedule_clean().await.map(|_| ()),
        table.run_clean(&instant).await.map(|_| ()),
        table.clean().await.map(|_| ()),
    ] {
        assert!(
            matches!(result, Err(CoreError::Unsupported(ref m)) if m.contains("version")),
            "{result:?}"
        );
    }
    assert_eq!(timeline_files_v6(&dir), pending);
}

fn timeline_files_v6(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join(".hoodie"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .filter(|name| name.starts_with(|c: char| c.is_ascii_digit()))
        .collect();
    names.sort();
    names
}

/// A copy of a fixture's table with its Spark clean made pending again: the
/// completed file removed and the plan's paths moved under the copy. Returns
/// the clean's instant and Spark's metadata for it.
fn spark_clean_made_pending(case: &str) -> (tempfile::TempDir, String, HoodieCleanMetadata) {
    let dir = tempfile::tempdir().unwrap();
    super::tests::copy_dir(&super::tests::fixture(case).join("table"), dir.path());
    let timeline = dir.path().join(".hoodie/timeline");
    let completed = completed_cleans(dir.path()).pop().unwrap();
    let instant = completed.split('_').next().unwrap().to_string();
    let spark =
        HoodieCleanMetadata::from_avro_bytes(&std::fs::read(timeline.join(&completed)).unwrap())
            .unwrap();
    std::fs::remove_file(timeline.join(&completed)).unwrap();
    let requested = timeline.join(format!("{instant}.clean.requested"));
    let mut plan = CleanerPlan::from_avro_bytes(&std::fs::read(&requested).unwrap()).unwrap();
    let base = url::Url::from_directory_path(dir.path()).unwrap();
    for (partition, files) in plan
        .file_paths_to_be_deleted_per_partition
        .iter_mut()
        .flatten()
    {
        for file in files {
            let path = file.file_path.as_mut().unwrap();
            let name = path.rsplit('/').next().unwrap().to_string();
            *path = base
                .join(&format!("{partition}/{name}"))
                .unwrap()
                .to_string();
        }
    }
    std::fs::write(&requested, plan.to_avro_bytes().unwrap()).unwrap();
    (dir, instant, spark)
}

/// A clean Spark scheduled and ran, made pending again, runs from its plan
/// in hudi-rs to the metadata Spark wrote, its files already gone counted
/// as deleted as Java counts them.
async fn assert_resumes_spark_clean(case: &str) {
    let (dir, instant, spark) = spark_clean_made_pending(case);
    assert!(!spark.partition_metadata.is_empty(), "{case}");
    let mut table = Table::new_with_options(
        dir.path().to_str().unwrap(),
        [("hoodie.clean.policy", "KEEP_LATEST_COMMITS")],
    )
    .await
    .unwrap();
    let pending = crate::write::rollback::pending_table_services(&table, &Action::Clean)
        .await
        .unwrap();
    assert_eq!(
        pending.iter().map(|p| p.0.as_str()).collect::<Vec<_>>(),
        [instant.as_str()]
    );
    let before = data_files(dir.path());
    let result = table.clean().await.unwrap();
    assert_eq!(
        result.requested_time.as_deref(),
        Some(instant.as_str()),
        "{case}"
    );
    assert_eq!(data_files(dir.path()), before, "{case}");
    let mut ours = read_clean_metadata(dir.path(), &instant);
    ours.time_taken_in_millis = spark.time_taken_in_millis;
    assert_eq!(ours, spark, "{case}");
    assert_eq!(completed_cleans(dir.path()).len(), 1);
}

#[tokio::test]
async fn test_resumes_a_spark_clean_to_its_metadata_v8_cow() {
    assert_resumes_spark_clean("v8_cow").await;
}

#[tokio::test]
async fn test_resumes_a_spark_clean_to_its_metadata_v8_mor() {
    assert_resumes_spark_clean("v8_mor").await;
}

#[tokio::test]
async fn test_resumes_a_spark_clean_to_its_metadata_v9_cow() {
    assert_resumes_spark_clean("v9_cow").await;
}

#[tokio::test]
async fn test_resumes_a_spark_clean_to_its_metadata_v9_mor() {
    assert_resumes_spark_clean("v9_mor").await;
}

/// A planned file whose delete fails while it still exists fails the clean,
/// which stays pending and completes on the next run.
#[tokio::test]
async fn test_clean_fails_while_a_planned_file_cannot_be_deleted() {
    let dir = tempfile::tempdir().unwrap();
    cleanable_table(dir.path(), &WITHOUT_MDT).await;
    let store = Arc::new(crate::storage::fault::DeleteFailsWhen(
        Arc::new(object_store::local::LocalFileSystem::new()),
        Arc::new(|location: &str| location.ends_with(".parquet")),
    ));
    let mut failing = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
        .with_object_store(store)
        .build()
        .await
        .unwrap();
    let error = failing.clean().await.unwrap_err();
    assert!(error.to_string().contains("failed to delete"), "{error}");
    let instant = pending_timestamps(&dir.path().join(".hoodie/timeline"))
        .pop_first()
        .unwrap();
    assert!(completed_cleans(dir.path()).is_empty());

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let result = table.clean().await.unwrap();
    assert_eq!(result.requested_time.as_deref(), Some(instant.as_str()));
    assert_eq!(
        read_clean_metadata(dir.path(), &instant).total_files_deleted,
        2
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CrashPoint {
    /// After the requested file: the inflight put fails.
    Requested,
    /// After the inflight file: every data file delete fails.
    Inflight,
    /// After one of the two deletes: the other fails.
    PartialDeletes,
    /// After every delete: the metadata table files log put fails.
    AllDeletes,
    /// After the metadata table logs: the metadata delta commit put fails.
    MetadataWrite,
    /// After the metadata delta commit: the completed clean put fails.
    BeforeCompleted,
}

impl CrashPoint {
    fn store(self, dir: &Path) -> Arc<dyn object_store::ObjectStore> {
        use crate::storage::fault::{DeleteFailsWhen, FaultyPutStore, PutFault};
        let local: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new());
        let data_dir = dir.to_string_lossy().trim_start_matches('/').to_string();
        let put_fails = |suffix: fn(&str) -> bool| -> Arc<dyn object_store::ObjectStore> {
            let data_dir = data_dir.clone();
            FaultyPutStore::new_for_any_put(local.clone(), PutFault::NotLanded, move |location| {
                location
                    .as_ref()
                    .strip_prefix(data_dir.as_str())
                    .is_some_and(suffix)
            })
        };
        match self {
            Self::Requested => put_fails(|p| p.ends_with(".clean.inflight")),
            Self::Inflight | Self::PartialDeletes => {
                let deletes = AtomicUsize::new(0);
                let fail_from = usize::from(self == Self::PartialDeletes);
                Arc::new(DeleteFailsWhen(
                    local,
                    Arc::new(move |location: &str| {
                        location.ends_with(".parquet")
                            && !location.contains("/.hoodie/")
                            && deletes.fetch_add(1, Ordering::SeqCst) >= fail_from
                    }),
                ))
            }
            Self::AllDeletes => put_fails(|p| p.contains("/.hoodie/metadata/files/")),
            Self::MetadataWrite => put_fails(|p| {
                p.contains("/.hoodie/metadata/.hoodie/timeline/") && p.ends_with(".deltacommit")
            }),
            Self::BeforeCompleted => put_fails(|p| {
                p.contains("/.hoodie/timeline/")
                    && !p.contains("/metadata/")
                    && p.ends_with(".clean")
            }),
        }
    }
}

/// A clean that crashes at `point` is resumed by the next `clean`, which
/// schedules none: it completes at its instant with every planned file
/// deleted and recorded as deleted, and leaves no instant pending on either
/// timeline and a metadata table listing what storage holds.
async fn crash_then_resume(point: CrashPoint) {
    let dir = tempfile::tempdir().unwrap();
    let table = cleanable_table(dir.path(), &WITH_MDT).await;
    let before = rows(&table).await;
    let expected = planned_files(&table.plan_clean().await.unwrap().unwrap());
    let mut crashing = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
        .with_object_store(point.store(dir.path()))
        .build()
        .await
        .unwrap();
    crashing.clean().await.unwrap_err();
    drop(crashing);
    let timeline = dir.path().join(".hoodie/timeline");
    let crashed = pending_timestamps(&timeline).pop_first().unwrap();
    assert_eq!(
        timeline.join(format!("{crashed}.clean.inflight")).exists(),
        point != CrashPoint::Requested,
        "{point:?}"
    );
    let left = data_files(dir.path()).intersection(&expected).count();
    assert_eq!(
        left,
        match point {
            CrashPoint::Requested | CrashPoint::Inflight => 2,
            CrashPoint::PartialDeletes => 1,
            _ => 0,
        },
        "{point:?}"
    );

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let result = table.clean().await.unwrap();
    assert_eq!(
        result.requested_time.as_deref(),
        Some(crashed.as_str()),
        "{point:?}"
    );
    assert_eq!(completed_cleans(dir.path()).len(), 1, "{point:?}");
    let metadata = read_clean_metadata(dir.path(), &crashed);
    let recorded: BTreeSet<String> = metadata
        .partition_metadata
        .values()
        .flat_map(|stat| {
            stat.success_delete_files
                .iter()
                .map(|name| format!("{}/{name}", stat.partition_path))
        })
        .collect();
    assert_eq!(recorded, expected, "{point:?}");
    assert_eq!(metadata.total_files_deleted, 2, "{point:?}");
    assert!(data_files(dir.path()).is_disjoint(&expected), "{point:?}");
    assert!(pending_timestamps(&timeline).is_empty(), "{point:?}");
    assert!(
        pending_timestamps(&dir.path().join(".hoodie/metadata/.hoodie/timeline")).is_empty(),
        "{point:?}"
    );
    assert_eq!(
        metadata_files(dir.path()).await.0,
        data_files(dir.path()),
        "{point:?}"
    );
    let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(rows(&reader).await, before, "{point:?}");
}

#[tokio::test]
async fn test_clean_resumes_after_a_crash_once_requested() {
    crash_then_resume(CrashPoint::Requested).await;
}

#[tokio::test]
async fn test_clean_resumes_after_a_crash_once_inflight() {
    crash_then_resume(CrashPoint::Inflight).await;
}

#[tokio::test]
async fn test_clean_resumes_after_a_crash_after_some_deletes() {
    crash_then_resume(CrashPoint::PartialDeletes).await;
}

#[tokio::test]
async fn test_clean_resumes_after_a_crash_after_every_delete() {
    crash_then_resume(CrashPoint::AllDeletes).await;
}

#[tokio::test]
async fn test_clean_resumes_after_a_crash_after_its_metadata_write() {
    crash_then_resume(CrashPoint::MetadataWrite).await;
}

#[tokio::test]
async fn test_clean_resumes_after_a_crash_before_it_completed() {
    crash_then_resume(CrashPoint::BeforeCompleted).await;
}

/// With a clean pending, `clean` runs it and schedules no other, as Java
/// does by default; with `hoodie.clean.multiple.enabled` it schedules one
/// more and runs both, oldest first.
#[tokio::test]
async fn test_clean_with_a_pending_clean_schedules_another_only_when_multiple_allowed() {
    for multiple in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = cleanable_table(dir.path(), &WITHOUT_MDT).await;
        let pending = table.schedule_clean().await.unwrap().unwrap();
        table
            .upsert([batch(&[("a", "sf", 4, 14), ("c", "ny", 4, 34)])])
            .await
            .unwrap();
        let mut cleaner = Table::new_with_options(
            dir.path().to_str().unwrap(),
            [("hoodie.clean.multiple.enabled", multiple.to_string())],
        )
        .await
        .unwrap();
        let result = cleaner.clean().await.unwrap();
        let cleans: Vec<String> = completed_cleans(dir.path())
            .iter()
            .map(|name| name.split('_').next().unwrap().to_string())
            .collect();
        assert!(pending_timestamps(&dir.path().join(".hoodie/timeline")).is_empty());
        if multiple {
            assert_eq!(cleans.len(), 2, "{cleans:?}");
            assert_eq!(cleans[0], pending);
            assert_eq!(result.requested_time.as_deref(), Some(cleans[1].as_str()));
        } else {
            assert_eq!(cleans, std::slice::from_ref(&pending));
            assert_eq!(result.requested_time, Some(pending));
        }
    }
}

/// A clean another runner holds is refused to `run_clean` and left pending
/// by `clean`, which schedules no other.
#[tokio::test]
async fn test_a_clean_another_runner_holds_is_not_run() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = cleanable_table(dir.path(), &WITHOUT_MDT).await;
    let instant = table.schedule_clean().await.unwrap().unwrap();
    let holder = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert!(
        crate::write::rollback::claim_pending_table_service(&holder, &instant, &Action::Clean)
            .await
            .unwrap()
    );
    let files = timeline_files(dir.path());
    let mut other = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let refused = other.run_clean(&instant).await.unwrap_err();
    assert!(
        matches!(refused, CoreError::WriteConflict { .. }),
        "{refused}"
    );
    assert_eq!(other.clean().await.unwrap(), Default::default());
    assert_eq!(timeline_files(dir.path()), files);
    assert!(
        dir.path()
            .join(crate::write::heartbeat::heartbeat_path(&instant))
            .exists()
    );
}

/// The scheduled clean of a table with its files partition only, and the
/// path of that clean's files partition log.
async fn scheduled_with_files_only(dir: &Path) -> (String, PathBuf) {
    let mut table = cleanable_table(
        dir,
        &[
            ("hoodie.metadata.enable", "true"),
            ("hoodie.metadata.index.column.stats.enable", "false"),
        ],
    )
    .await;
    let instant = table.schedule_clean().await.unwrap().unwrap();
    let log = dir.join(format!(
        ".hoodie/metadata/files/.files-0000-0_{instant}.log.1_0-0-0"
    ));
    (instant, log)
}

/// A runner that stalls past its heartbeat's expiry, while another claims
/// the clean and completes it, cannot replace the metadata log the other
/// stored, nor complete the clean a second time. It is refused at that log,
/// or, when the other stored the very bytes it would, at its completion.
#[tokio::test]
async fn test_run_clean_overtaken_after_its_check_keeps_the_winners_metadata_log() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let (instant, log) = scheduled_with_files_only(dir.path()).await;
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let winner_log = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| {
                location
                    .as_ref()
                    .ends_with(&format!("/files/.files-0000-0_{instant}.log.1_0-0-0"))
            }
        },
        Box::pin({
            let (instant, heartbeats, uri, log, winner_log) = (
                instant.clone(),
                heartbeats.clone(),
                uri.clone(),
                log.clone(),
                winner_log.clone(),
            );
            async move {
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.release(&instant);
                std::fs::remove_file(
                    Path::new(&uri).join(crate::write::heartbeat::heartbeat_path(&instant)),
                )
                .unwrap();
                let mut other = Table::new(&uri).await.unwrap();
                run_pending(&mut other, &instant, Claim::Pending, false)
                    .await
                    .unwrap()
                    .unwrap();
                *winner_log.lock().unwrap() = Some(std::fs::read(&log).unwrap());
            }
        }),
    );
    let mut stalled = TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    *heartbeats.lock().unwrap() = Some(stalled.heartbeats.clone());
    let error = stalled.run_clean(&instant).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(
        error.to_string().contains("already exists")
            || error.to_string().contains("completed it already"),
        "{error}"
    );
    let winner_log = winner_log.lock().unwrap().clone().unwrap();
    assert_eq!(std::fs::read(&log).unwrap(), winner_log);
    assert_eq!(completed_cleans(dir.path()).len(), 1);
    assert!(pending_timestamps(&dir.path().join(".hoodie/timeline")).is_empty());
    assert!(pending_timestamps(&dir.path().join(".hoodie/metadata/.hoodie/timeline")).is_empty());
    assert_eq!(metadata_files(dir.path()).await.0, data_files(dir.path()));
}

/// The logs under `.hoodie/metadata/{partition}` named by `instant`.
fn metadata_logs_of(dir: &Path, partition: &str, instant: &str) -> Vec<PathBuf> {
    let suffix = format!("_{instant}.log.");
    let Ok(entries) = std::fs::read_dir(dir.join(".hoodie/metadata").join(partition)) else {
        return Vec::new();
    };
    let mut logs: Vec<PathBuf> = entries
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().contains(&suffix))
        .collect();
    logs.sort();
    logs
}

/// A runner refused for its files log while another runner holds the clean,
/// before that runner completes it, removes none of the logs at its paths:
/// that runner rolled this one's back when it claimed the clean, so even a
/// column stats log with the very bytes this runner stored is that runner's.
#[tokio::test]
async fn test_run_clean_refused_while_another_runner_holds_it_keeps_the_logs() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = cleanable_table(dir.path(), &WITH_MDT).await;
    let instant = table.schedule_clean().await.unwrap().unwrap();
    let files_log = dir.path().join(format!(
        ".hoodie/metadata/files/.files-0000-0_{instant}.log.1_0-0-0"
    ));
    let heartbeat = dir
        .path()
        .join(crate::write::heartbeat::heartbeat_path(&instant));
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let held = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| {
                location
                    .as_ref()
                    .ends_with(&format!("/files/.files-0000-0_{instant}.log.1_0-0-0"))
            }
        },
        Box::pin({
            let (dir, instant, heartbeats, held) = (
                dir.path().to_path_buf(),
                instant.clone(),
                heartbeats.clone(),
                held.clone(),
            );
            let (files_log, heartbeat) = (files_log.clone(), heartbeat.clone());
            async move {
                let mut waited = 0;
                while metadata_logs_of(&dir, "column_stats", &instant).is_empty() {
                    assert!(waited < 1000, "the column stats log was not stored");
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    waited += 1;
                }
                // Another runner claims the clean after the stalled runner's
                // heartbeat expired, rolls its column stats log back and
                // stores the same bytes there, and its files log, and is
                // still running.
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.release(&instant);
                std::fs::write(&heartbeat, b"").unwrap();
                let log = metadata_logs_of(&dir, "column_stats", &instant).remove(0);
                let bytes = std::fs::read(&log).unwrap();
                std::fs::remove_file(&log).unwrap();
                std::fs::write(&log, &bytes).unwrap();
                std::fs::write(&files_log, b"theirs").unwrap();
                *held.lock().unwrap() = Some((log, bytes));
            }
        }),
    );
    let mut stalled = TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    *heartbeats.lock().unwrap() = Some(stalled.heartbeats.clone());
    let error = stalled.run_clean(&instant).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(error.to_string().contains("already exists"), "{error}");
    let (log, bytes) = held.lock().unwrap().clone().unwrap();
    assert_eq!(std::fs::read(&log).unwrap(), bytes);
    assert_eq!(std::fs::read(&files_log).unwrap(), b"theirs");
    assert!(heartbeat.exists(), "the holder's heartbeat is left");
}

/// A runner whose heartbeat expired stores a column stats log in a file
/// group the runner that took the clean over and completed it does not name,
/// and is refused at its own completion: it removes that log, which the
/// completed instant would otherwise hand to readers, and leaves the logs the
/// completed delta commit names.
#[tokio::test]
async fn test_run_clean_refused_at_completion_after_a_takeover_removes_its_uncommitted_log() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = cleanable_table(dir.path(), &WITH_MDT).await;
    let instant = table.schedule_clean().await.unwrap().unwrap();
    let files_log = dir.path().join(format!(
        ".hoodie/metadata/files/.files-0000-0_{instant}.log.1_0-0-0"
    ));
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let uncommitted = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| {
                location
                    .as_ref()
                    .ends_with(&format!("/files/.files-0000-0_{instant}.log.1_0-0-0"))
            }
        },
        Box::pin({
            let (dir, uri, instant, heartbeats, uncommitted, files_log) = (
                dir.path().to_path_buf(),
                uri.clone(),
                instant.clone(),
                heartbeats.clone(),
                uncommitted.clone(),
                files_log.clone(),
            );
            async move {
                let mut waited = 0;
                while metadata_logs_of(&dir, "column_stats", &instant).is_empty() {
                    assert!(waited < 1000, "the column stats log was not stored");
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    waited += 1;
                }
                let log = metadata_logs_of(&dir, "column_stats", &instant).remove(0);
                let stalled_bytes = std::fs::read(&log).unwrap();
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.release(&instant);
                std::fs::remove_file(dir.join(crate::write::heartbeat::heartbeat_path(&instant)))
                    .unwrap();
                let mut other = Table::new(&uri).await.unwrap();
                run_pending(&mut other, &instant, Claim::Pending, false)
                    .await
                    .unwrap()
                    .unwrap();
                // The other runner did not write this file group: its write
                // stat goes, and the stalled runner's log lands there after
                // the clean completed. With the other's files log gone, the
                // stalled runner stores its own and is refused only at its
                // completion.
                let metadata = dir.join(".hoodie/metadata");
                let relative = log
                    .strip_prefix(&metadata)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned();
                let timeline = metadata.join(".hoodie/timeline");
                let completed = std::fs::read_dir(&timeline)
                    .unwrap()
                    .map(|entry| entry.unwrap().path())
                    .find(|path| {
                        let name = path.file_name().unwrap().to_string_lossy();
                        name.starts_with(&format!("{instant}_")) && name.ends_with(".deltacommit")
                    })
                    .unwrap();
                let mut commit = crate::metadata::commit::HoodieCommitMetadata::from_avro_bytes(
                    &std::fs::read(&completed).unwrap(),
                )
                .unwrap();
                for stats in commit
                    .partition_to_write_stats
                    .as_mut()
                    .unwrap()
                    .values_mut()
                {
                    stats.retain(|stat| stat.path.as_deref() != Some(relative.as_str()));
                }
                std::fs::write(&completed, commit.to_avro_bytes().unwrap()).unwrap();
                std::fs::write(&log, &stalled_bytes).unwrap();
                std::fs::remove_file(&files_log).unwrap();
                *uncommitted.lock().unwrap() = Some(log);
            }
        }),
    );
    let mut stalled = TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    *heartbeats.lock().unwrap() = Some(stalled.heartbeats.clone());
    let error = stalled.run_clean(&instant).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(
        error.to_string().contains("completed it already"),
        "{error}"
    );
    let log = uncommitted.lock().unwrap().clone().unwrap();
    assert!(!log.exists(), "the uncommitted log {log:?} is left");
    assert!(files_log.exists(), "the committed files log was removed");
    assert_eq!(completed_cleans(dir.path()).len(), 1);
}

/// A log of the clean's instant that a runner the completing one overtook
/// stored, under a name the completing runner never writes, is removed at
/// completion rather than committed.
#[tokio::test]
async fn test_run_clean_removes_a_stale_runners_log_its_commit_does_not_name() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = cleanable_table(dir.path(), &WITH_MDT).await;
    let instant = table.schedule_clean().await.unwrap().unwrap();
    let stray = dir.path().join(format!(
        ".hoodie/metadata/column_stats/.col-stats-0000-0_{instant}.log.2_1-0-1"
    ));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| {
                location
                    .as_ref()
                    .ends_with(&format!("/files/.files-0000-0_{instant}.log.1_0-0-0"))
            }
        },
        Box::pin({
            let stray = stray.clone();
            async move {
                std::fs::write(&stray, b"stale runner's column stats").unwrap();
            }
        }),
    );
    let mut running = TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    running.run_clean(&instant).await.unwrap();
    assert!(!store.is_armed());
    assert!(!stray.exists(), "the stale log was committed");
    assert_eq!(completed_cleans(dir.path()).len(), 1);
    assert_eq!(metadata_files(dir.path()).await.0, data_files(dir.path()));
}

/// Java's cleaner keeps no heartbeat, so a Java process can run a clean this
/// handle holds. When it completes the clean while this handle deletes its
/// files, this handle's deletes of files already gone succeed and its
/// completion is refused, leaving the other's metadata log and completed
/// clean as they are.
#[tokio::test]
async fn test_run_clean_completed_by_a_runner_without_heartbeat_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let (instant, log) = scheduled_with_files_only(dir.path()).await;
    let completed = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_delete(
        Arc::new(object_store::local::LocalFileSystem::new()),
        |location| location.as_ref().ends_with(".parquet"),
        Box::pin({
            let (instant, uri, log, completed) =
                (instant.clone(), uri.clone(), log.clone(), completed.clone());
            async move {
                // As a Java runner, without claiming the instant.
                let mut java = Table::new(&uri).await.unwrap();
                run_pending(&mut java, &instant, Claim::Scheduled, false)
                    .await
                    .unwrap()
                    .unwrap();
                *completed.lock().unwrap() = Some((
                    std::fs::read(&log).unwrap(),
                    completed_cleans(Path::new(&uri)),
                ));
            }
        }),
    );
    let mut ours = TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    let error = ours.run_clean(&instant).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(error.to_string().contains("completed"), "{error}");
    let (their_log, their_clean) = completed.lock().unwrap().clone().unwrap();
    assert_eq!(std::fs::read(&log).unwrap(), their_log);
    assert_eq!(completed_cleans(dir.path()), their_clean);
    assert_eq!(their_clean.len(), 1);
    assert_eq!(metadata_files(dir.path()).await.0, data_files(dir.path()));
}

/// A partition the clean leaves with only replaced file groups is deleted,
/// recorded as deleted in the clean and the metadata table, and reads go on
/// without it.
#[tokio::test]
async fn test_clean_deletes_a_partition_left_with_only_replaced_groups() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .with_metadata_table_enabled(true)
        .with_option("hoodie.clean.commits.retained", "1")
        .create()
        .await
        .unwrap();
    table
        .append([batch(&[("a", "sf", 1, 10), ("c", "ny", 1, 30)])])
        .await
        .unwrap();
    table
        .overwrite([batch(&[("a", "sf", 2, 11)])])
        .await
        .unwrap();
    table.upsert([batch(&[("a", "sf", 3, 12)])]).await.unwrap();
    let before = rows(&table).await;

    let result = table.clean().await.unwrap();
    assert_eq!(result.num_partitions_deleted, 1);
    assert!(!dir.path().join("city=ny").exists());
    let metadata = read_clean_metadata(dir.path(), result.requested_time.as_deref().unwrap());
    assert_eq!(
        metadata.partition_metadata["city=ny"].is_partition_deleted,
        Some(true)
    );
    assert_eq!(
        metadata.partition_metadata["city=sf"].is_partition_deleted,
        Some(false)
    );
    let (listed, partitions) = metadata_files(dir.path()).await;
    assert_eq!(listed, data_files(dir.path()));
    assert_eq!(partitions, BTreeSet::from(["city=sf".to_string()]));
    let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(rows(&reader).await, before);
    let without = Table::new_with_options(dir.path().to_str().unwrap(), WITHOUT_MDT)
        .await
        .unwrap();
    assert_eq!(rows(&without).await, before);
}

/// Archival keeps a replace commit until a clean retains from past it, as
/// Java's archiver does; the replaced groups are gone by then, so reads are
/// unchanged once it is archived.
#[tokio::test]
async fn test_archival_passes_a_replace_commit_once_a_clean_retains_past_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .with_metadata_table_enabled(false)
        .with_option("hoodie.clean.commits.retained", "1")
        .with_option("hoodie.keep.min.commits", "2")
        .with_option("hoodie.keep.max.commits", "3")
        .create()
        .await
        .unwrap();
    table
        .append([batch(&[("a", "sf", 1, 10), ("c", "ny", 1, 30)])])
        .await
        .unwrap();
    table
        .overwrite([batch(&[("a", "sf", 2, 11)])])
        .await
        .unwrap();
    let replace = timeline_files(dir.path())
        .into_iter()
        .find(|name| name.ends_with(".replacecommit"))
        .unwrap();
    for ts in 3..=6 {
        table
            .upsert([batch(&[("a", "sf", ts, 10 + ts)])])
            .await
            .unwrap();
    }
    assert!(timeline_files(dir.path()).contains(&replace));

    table.clean().await.unwrap();
    for ts in 7..=9 {
        table
            .upsert([batch(&[("a", "sf", ts, 10 + ts)])])
            .await
            .unwrap();
    }
    assert!(!timeline_files(dir.path()).contains(&replace));
    let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(
        rows(&reader).await,
        vec![("a".to_string(), "sf".to_string(), 9, 19)]
    );
}

/// On a merge-on-read table the clean deletes the file slices a compaction
/// superseded, base and log files alike, and the metadata table follows.
#[tokio::test]
async fn test_clean_deletes_superseded_slices_of_a_merge_on_read_table() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(crate::config::table::TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .with_metadata_table_enabled(true)
        .with_column_stats_enabled(true)
        .with_option("hoodie.clean.commits.retained", "1")
        .with_option("hoodie.compact.inline.max.delta.commits", "1")
        .create()
        .await
        .unwrap();
    table
        .append([batch(&[("a", "sf", 1, 10), ("c", "ny", 1, 30)])])
        .await
        .unwrap();
    table
        .upsert([batch(&[("a", "sf", 2, 11), ("c", "ny", 2, 31)])])
        .await
        .unwrap();
    assert!(table.compact().await.unwrap().requested_time.is_some());
    table
        .upsert([batch(&[("a", "sf", 3, 12), ("c", "ny", 3, 32)])])
        .await
        .unwrap();
    let before = rows(&table).await;

    let result = table.clean().await.unwrap();
    let plan = read_plan(dir.path(), result.requested_time.as_deref().unwrap());
    let planned = planned_files(&plan);
    assert!(
        planned.iter().any(|file| file.contains(".log.")),
        "{planned:?}"
    );
    assert!(
        planned.iter().any(|file| file.ends_with(".parquet")),
        "{planned:?}"
    );
    assert_eq!(result.num_files_deleted, planned.len());
    assert!(data_files(dir.path()).is_disjoint(&planned));
    assert_eq!(metadata_files(dir.path()).await.0, data_files(dir.path()));
    let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(rows(&reader).await, before);
    let without = Table::new_with_options(dir.path().to_str().unwrap(), WITHOUT_MDT)
        .await
        .unwrap();
    assert_eq!(rows(&without).await, before);
}

/// Rewrite the plan of the pending clean `instant` with `edit`.
fn edit_plan(dir: &Path, instant: &str, edit: impl FnOnce(&mut CleanerPlan)) {
    let path = dir
        .join(".hoodie/timeline")
        .join(format!("{instant}.clean.requested"));
    let mut plan = CleanerPlan::from_avro_bytes(&std::fs::read(&path).unwrap()).unwrap();
    edit(&mut plan);
    std::fs::write(&path, plan.to_avro_bytes().unwrap()).unwrap();
}

/// A planned partition that resolves to the table base or above it, or to
/// `.hoodie`, fails the clean before anything is deleted, and so does
/// `clean()`, as Java throws: storage paths skip empty, `.` and `..`
/// segments and the URL parser strips tabs and newlines, so deleting it
/// would delete the table or more. A name that only starts with `.hoodie`
/// is a partition, as in Java.
#[tokio::test]
async fn test_run_clean_refuses_a_partition_that_is_not_one() {
    for partition in [
        ".",
        "/",
        "..",
        "./",
        "",
        "city=sf/../..",
        ".hoodie",
        "./.hoodie/timeline",
        "\t",
        ".\t",
        ".\t.",
        "\t.hoodie",
        "city=sf\n",
        ".HOODIE",
        "./.Hoodie/timeline",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = cleanable_table(dir.path(), &WITHOUT_MDT).await;
        let instant = table.schedule_clean().await.unwrap().unwrap();
        let planned = planned_files(&read_plan(dir.path(), &instant));
        edit_plan(dir.path(), &instant, |plan| {
            plan.partitions_to_be_deleted = Some(vec![partition.to_string()]);
        });
        let timeline = timeline_files(dir.path());
        let error = table.run_clean(&instant).await.unwrap_err();
        assert!(
            matches!(error, CoreError::InvalidValue(ref m) if m.contains("partition")),
            "{partition:?}: {error}"
        );
        assert!(planned.is_subset(&data_files(dir.path())), "{partition:?}");
        assert_eq!(timeline_files(dir.path()), timeline, "{partition:?}");
        let error = table.clean().await.unwrap_err();
        assert!(
            matches!(error, CoreError::InvalidValue(_)),
            "{partition:?}: {error}"
        );
        assert!(planned.is_subset(&data_files(dir.path())), "{partition:?}");
        assert!(dir.path().join(".hoodie/hoodie.properties").exists());
    }
}

/// A partition whose name only starts with `.hoodie` is deleted like any
/// other: Java's table listing leaves out only `.hoodie` itself.
#[tokio::test]
async fn test_run_clean_deletes_a_partition_named_like_table_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = cleanable_table(dir.path(), &WITHOUT_MDT).await;
    let instant = table.schedule_clean().await.unwrap().unwrap();
    let lookalike = dir.path().join(".hoodie_old");
    std::fs::create_dir_all(&lookalike).unwrap();
    std::fs::write(lookalike.join("f.parquet"), b"x").unwrap();
    edit_plan(dir.path(), &instant, |plan| {
        plan.partitions_to_be_deleted = Some(vec![".hoodie_old".to_string()]);
    });
    let result = table.run_clean(&instant).await.unwrap();
    assert_eq!(result.num_partitions_deleted, 1);
    assert!(!lookalike.exists());
    assert!(dir.path().join(".hoodie/hoodie.properties").exists());
}

/// A planned file under `.hoodie`, by any spelling, fails the clean before
/// anything is deleted, and so does `clean()`.
#[tokio::test]
async fn test_run_clean_refuses_a_file_under_table_metadata() {
    let spellings: [fn(&str, &str) -> String; 8] = [
        |base, _| format!("{base}/.hoodie/hoodie.properties"),
        |base, name| format!("{base}/../{name}/.hoodie/hoodie.properties"),
        |base, _| format!("{base}/city=sf/../.hoodie/hoodie.properties"),
        |base, _| format!("{base}/\t.hoodie/hoodie.properties"),
        |base, _| format!("{base}/./.hoodie/hoodie.properties"),
        |_, _| "../.hoodie/hoodie.properties".to_string(),
        |_, _| "\t.hoodie/hoodie.properties".to_string(),
        |base, _| format!("{base}/.HOODIE/hoodie.properties"),
    ];
    for spelling in spellings {
        let dir = tempfile::tempdir().unwrap();
        let mut table = cleanable_table(dir.path(), &WITHOUT_MDT).await;
        let instant = table.schedule_clean().await.unwrap().unwrap();
        let planned = planned_files(&read_plan(dir.path(), &instant));
        let base = url::Url::from_directory_path(dir.path())
            .unwrap()
            .to_string();
        let name = dir.path().file_name().unwrap().to_str().unwrap();
        let path = spelling(base.trim_end_matches('/'), name);
        edit_plan(dir.path(), &instant, |plan| {
            let files = plan
                .file_paths_to_be_deleted_per_partition
                .as_mut()
                .unwrap();
            files.values_mut().next().unwrap()[0].file_path = Some(path.clone());
        });
        let error = table.run_clean(&instant).await.unwrap_err();
        assert!(
            matches!(error, CoreError::InvalidValue(_)),
            "{path:?}: {error}"
        );
        let error = table.clean().await.unwrap_err();
        assert!(
            matches!(error, CoreError::InvalidValue(_)),
            "{path:?}: {error}"
        );
        assert!(
            dir.path().join(".hoodie/hoodie.properties").exists(),
            "{path:?}"
        );
        // The plan's other file is left too: nothing is deleted.
        assert_eq!(
            planned.intersection(&data_files(dir.path())).count(),
            planned.len(),
            "{path:?}"
        );
    }
}

/// A version 1 plan, which names files by name only, runs as Java's plan
/// migrator upgrades it, deleting those files; a later version naming files
/// only that way is refused rather than run as a plan that deletes nothing.
#[tokio::test]
async fn test_run_clean_upgrades_a_version_1_plan_and_refuses_a_malformed_one() {
    for version in [Some(1), Some(2)] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = cleanable_table(dir.path(), &WITHOUT_MDT).await;
        let instant = table.schedule_clean().await.unwrap().unwrap();
        let planned = planned_files(&read_plan(dir.path(), &instant));
        edit_plan(dir.path(), &instant, |plan| {
            let by_name = plan
                .file_paths_to_be_deleted_per_partition
                .take()
                .unwrap()
                .into_iter()
                .map(|(partition, files)| {
                    let names = files
                        .iter()
                        .map(|f| {
                            let path = f.file_path.as_deref().unwrap();
                            path.rsplit('/').next().unwrap().to_string()
                        })
                        .collect();
                    (partition, names)
                })
                .collect();
            plan.files_to_be_deleted_per_partition = Some(by_name);
            plan.version = version;
        });
        let result = table.run_clean(&instant);
        if version == Some(1) {
            let result = result.await.unwrap();
            assert_eq!(result.num_files_deleted, 2);
            assert!(data_files(dir.path()).is_disjoint(&planned));
            let metadata = read_clean_metadata(dir.path(), &instant);
            assert_eq!(metadata.total_files_deleted, 2);
        } else {
            let error = result.await.unwrap_err();
            assert!(
                matches!(error, CoreError::InvalidValue(ref m) if m.contains("filesToBeDeleted")),
                "{error}"
            );
            assert!(planned.is_subset(&data_files(dir.path())));
            assert!(completed_cleans(dir.path()).is_empty());
        }
    }
}

/// A pending clean that another runner completes while `clean()` runs it is
/// left to that runner, as Java's `checkIfOtherWriterCommitted` does, and
/// `clean()` goes on to the next pending clean.
#[tokio::test]
async fn test_clean_skips_a_clean_another_runner_completed_and_runs_the_next() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = cleanable_table(dir.path(), &WITHOUT_MDT).await;
    let first = table.schedule_clean().await.unwrap().unwrap();
    table
        .upsert([batch(&[("a", "sf", 4, 14), ("c", "ny", 4, 34)])])
        .await
        .unwrap();
    let second = table.schedule_clean().await.unwrap().unwrap();
    let store = crate::storage::fault::BeforeRequestStore::before_delete(
        Arc::new(object_store::local::LocalFileSystem::new()),
        |location| location.as_ref().ends_with(".parquet"),
        Box::pin({
            let (first, uri) = (first.clone(), uri.clone());
            async move {
                let mut other = Table::new(&uri).await.unwrap();
                run_pending(&mut other, &first, Claim::Scheduled, false)
                    .await
                    .unwrap()
                    .unwrap();
            }
        }),
    );
    let mut ours = TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    let result = ours.clean().await.unwrap();
    assert!(!store.is_armed());
    assert_eq!(result.requested_time.as_deref(), Some(second.as_str()));
    let cleans: Vec<String> = completed_cleans(dir.path())
        .iter()
        .map(|name| name.split('_').next().unwrap().to_string())
        .collect();
    assert_eq!(cleans, [first, second]);
    // A genuine failure still fails `clean()`.
    let dir = tempfile::tempdir().unwrap();
    cleanable_table(dir.path(), &WITHOUT_MDT).await;
    let failing = Arc::new(crate::storage::fault::DeleteFailsWhen(
        Arc::new(object_store::local::LocalFileSystem::new()),
        Arc::new(|location: &str| location.ends_with(".parquet")),
    ));
    let mut table = TableBuilder::from_base_uri(dir.path().to_str().unwrap())
        .with_object_store(failing)
        .build()
        .await
        .unwrap();
    assert!(table.clean().await.is_err());
}

/// On a Win32 file path, `\` separates segments, `:` names a stream and
/// trailing dots and spaces are dropped, so those spellings reach the base,
/// above it, or `.hoodie`, and are refused. Elsewhere they are literal names
/// Java may write in a partition, and are kept. Windows CI is disabled, so
/// the check is tested directly.
#[test]
fn test_safe_relative_refuses_windows_spellings_only_on_windows_paths() {
    let base = url::Url::parse("file:///tmp/t/").unwrap();
    for path in [
        "x\\..\\..",
        "x\\..\\.hoodie",
        "city=sf\\..\\..\\other",
        " ",
        "city=sf/ ",
        "...",
        ".hoodie::$INDEX_ALLOCATION",
        "city=sf:stream",
    ] {
        let refused = super::run::safe_relative_for(&base, path, true);
        assert!(
            matches!(refused, Err(CoreError::InvalidValue(_))),
            "{path:?}: {refused:?}"
        );
    }
    for path in ["city=a.", "city=a ", "a\\b", "x:y"] {
        assert!(
            super::run::safe_relative_for(&base, path, false).is_ok(),
            "{path:?}"
        );
    }
}

/// Every 8.3 short name `.hoodie` may get on Windows is refused on a Win32
/// file path; elsewhere such a name is a partition value like any other.
#[test]
fn test_safe_relative_refuses_short_names_only_on_windows_paths() {
    for base in ["file:///tmp/t/", "s3://bucket/t/", "az://container/t/"] {
        let base = url::Url::parse(base).unwrap();
        for path in [
            "hoodie~1",
            "HOODIE~1/timeline",
            "HOODIE~1.",
            "HOODIE~2",
            "hoodie~4",
            "HOODI~10",
            "ho1a2b~1",
            "HO1A2~10",
            "ho1a~100",
            "HO1~1000",
            "HO~1",
            "HOOD\u{0131}E~1",
            "ho~12",
        ] {
            let refused = super::run::safe_relative_for(&base, path, true);
            assert!(
                matches!(refused, Err(CoreError::InvalidValue(_))),
                "{base} {path:?}: {refused:?}"
            );
        }
        // Stems `.hoodie` cannot get are partition values on Windows too.
        for path in ["HOME~2", "HOTEL~1", "HOZZZZ~1", "HOODIEX~1"] {
            assert_eq!(
                super::run::safe_relative_for(&base, path, true).unwrap(),
                path,
                "{base}"
            );
        }
        for path in ["HOME~2", "HO1A2B~1", "HOODIE~2"] {
            assert_eq!(
                super::run::safe_relative_for(&base, path, false).unwrap(),
                path,
                "{base}"
            );
        }
    }
}

/// A raw partition value shaped like a short name `.hoodie` cannot get, such
/// as `HOME~2`, is cleaned like any other partition, on Windows too.
#[tokio::test]
async fn test_clean_deletes_files_under_a_partition_named_like_a_short_name() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .with_metadata_table_enabled(false)
        .with_hive_style_partitioning(false)
        .with_option("hoodie.clean.commits.retained", "1")
        .create()
        .await
        .unwrap();
    table
        .append([batch(&[("a", "HOME~2", 1, 10)])])
        .await
        .unwrap();
    for version in 2..=3 {
        table
            .upsert([batch(&[("a", "HOME~2", version, 10 + version)])])
            .await
            .unwrap();
    }
    let before = rows(&table).await;
    let result = table.clean().await.unwrap();
    let plan = read_plan(dir.path(), result.requested_time.as_deref().unwrap());
    let planned = planned_files(&plan);
    assert_eq!(planned.len(), 1);
    assert!(
        planned.iter().all(|file| file.starts_with("HOME~2/")),
        "{planned:?}"
    );
    assert_eq!(result.num_files_deleted, 1);
    assert!(data_files(dir.path()).is_disjoint(&planned));
    let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(rows(&reader).await, before);
}

/// A partition whose name holds a code point HFS+ ignores, such as the
/// zero-width joiner in an emoji sequence, is kept as written.
#[test]
fn test_safe_relative_keeps_a_partition_with_an_ignored_code_point() {
    let base = url::Url::parse("file:///tmp/t/").unwrap();
    for windows_paths in [false, true] {
        let partition = "city=\u{1F468}\u{200D}\u{1F469}";
        assert_eq!(
            super::run::safe_relative_for(&base, partition, windows_paths).unwrap(),
            partition
        );
    }
    for name in [
        "HOME",
        "HOME~",
        "HOX~Y",
        "HOODIE~",
        "HOODIE7~1",
        "city=ho~1x",
    ] {
        assert!(
            super::run::safe_relative_for(&base, name, false).is_ok(),
            "{name:?}"
        );
    }
}

/// A segment some file system takes for `.hoodie` is refused on every
/// scheme: FAT, exFAT and Azure drop trailing dots, case is ignored as an
/// up-case table maps it, and HFS+ ignores zero-width and directional code
/// points.
#[test]
fn test_safe_relative_refuses_lookalikes_of_table_metadata_everywhere() {
    for base in ["file:///tmp/t/", "s3://bucket/t/", "az://container/t/"] {
        let base = url::Url::parse(base).unwrap();
        for windows_paths in [false, true] {
            for path in [
                ".hoodie.",
                ".hoodie ",
                ".HOODIE. .",
                ".hoo\u{200C}die",
                "\u{FEFF}.hoodie/hoodie.properties",
                ".hoodie\u{202E}",
                ".hood\u{0131}e",
            ] {
                let refused = super::run::safe_relative_for(&base, path, windows_paths);
                assert!(
                    matches!(refused, Err(CoreError::InvalidValue(_))),
                    "{base} {windows_paths} {path:?}: {refused:?}"
                );
            }
        }
    }
}
