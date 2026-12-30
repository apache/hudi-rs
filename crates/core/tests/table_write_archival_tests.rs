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
//! LSM timeline archival: active-timeline pruning, history layout
//! (`manifest_N` + `_version_` + level-0 parquet), and reads that keep
//! working after both the data and MDT timelines have archived instants.

use std::path::Path;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::metadata::commit::HoodieCommitMetadata;
use hudi_core::table::Table;
use hudi_core::table::partition::PartitionPruner;
use tempfile::tempdir;

fn batch(rows: Vec<(&str, &str, i64)>) -> RecordBatch {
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

fn completed_commits(timeline: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(timeline)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.ends_with(".commit") && n.contains('_'))
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn test_archival_prunes_active_timeline_and_keeps_reads_working() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_option("hoodie.keep.min.commits", "4")
        .with_option("hoodie.keep.max.commits", "6")
        .with_option("hoodie.metadata.compact.max.delta.commits", "1")
        .create()
        .await
        .unwrap();

    let mut all_ids = Vec::new();
    for i in 0..8 {
        let id = format!("k{i}");
        table
            .append([batch(vec![(id.as_str(), "sf", i)])])
            .await
            .unwrap();
        all_ids.push(id);
    }

    // Active data timeline pruned: 8 commits written, archival at the 7th
    // (7 > 6) keeps 4 + 1 more commit afterwards.
    let data_timeline = dir.path().join(".hoodie/timeline");
    let active = completed_commits(&data_timeline);
    assert_eq!(
        active.len(),
        5,
        "expected archival down to min=4 plus one more commit: {active:?}"
    );

    // History layout: _version_, manifest, one L0 parquet with the 3 archived
    // commits whose metadata bytes still parse as commit metadata.
    let history = data_timeline.join("history");
    let version = std::fs::read_to_string(history.join("_version_")).unwrap();
    assert_eq!(version.trim(), "1");
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(history.join("manifest_1")).unwrap()).unwrap();
    let files = manifest["files"].as_array().unwrap();
    assert_eq!(files.len(), 1, "one L0 file after one archival run");
    let file_name = files[0]["fileName"].as_str().unwrap();
    assert!(file_name.ends_with("_0.parquet"), "{file_name}");
    assert!(files[0]["fileLen"].as_i64().unwrap() > 0);

    let parquet_bytes = std::fs::read(history.join(file_name)).unwrap();
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::from(parquet_bytes),
    )
    .unwrap()
    .build()
    .unwrap();
    let mut archived_rows = 0;
    for batch in reader {
        let batch = batch.unwrap();
        archived_rows += batch.num_rows();
        let actions = batch
            .column_by_name("action")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let metadata = batch
            .column_by_name("metadata")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            assert_eq!(actions.value(i), "commit");
            HoodieCommitMetadata::from_avro_bytes(metadata.value(i))
                .expect("archived metadata must be the completed instant bytes");
        }
    }
    assert_eq!(archived_rows, 3, "8 commits - 5 active = 3 archived");

    // Archived instants' fencing files are gone from the active timeline.
    let leftover_fencing = std::fs::read_dir(&data_timeline)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.ends_with(".requested") || n.ends_with(".inflight"))
        .count();
    assert_eq!(
        leftover_fencing, 10,
        "only the 5 active commits keep fencing files (requested + inflight each)"
    );

    // The metadata table's own timeline is not archived.
    let mdt_history = dir.path().join(".hoodie/metadata/.hoodie/timeline/history");
    assert!(
        !mdt_history.join("_version_").exists(),
        "the metadata timeline must not be archived"
    );

    // The MDT files partition still lists every data file even though the
    // early instants are archived on the data timeline.
    let reopened = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let partition_schema = reopened.get_partition_schema().await.unwrap();
    let pruner =
        PartitionPruner::new(&[], &partition_schema, reopened.hudi_configs.as_ref()).unwrap();
    let records = reopened
        .read_metadata_table_files_partition(&pruner)
        .await
        .unwrap();
    let sf = records.get("city=sf").expect("city=sf record");
    assert_eq!(
        sf.active_file_names().len(),
        8,
        "archived instants' MDT records must remain readable"
    );

    // Reads return all rows; RLI still resolves keys from archived commits.
    let mut reopened = reopened;
    let rows = reopened
        .read(&hudi_core::table::ReadOptions::new())
        .await
        .unwrap();
    let total: usize = rows.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 8);
    let result = reopened
        .upsert([batch(vec![("k0", "sf", 100)])])
        .await
        .unwrap();
    assert_eq!(
        result.num_updates, 1,
        "RLI entry from an archived commit must still tag"
    );
    assert_eq!(result.num_inserts, 0);
}

/// The SAME handle that ran the writes must keep seeing rows from archived
/// commits.
///
/// Regression: `reload_completed_commits` (run before every write) refreshed
/// the completed set but not the archival boundary upstream's `is_committed`
/// keys on. Once archival (inside a write) raised the real boundary, the
/// handle's stale boundary left newly-archived instants looking uncommitted:
/// reads on the handle dropped their file groups, and later writes planned on
/// the same view could silently miss the rows they were meant to rewrite.
/// A reopened table was never affected, which is why the test above could not
/// catch it.
#[tokio::test]
async fn test_stale_write_handle_sees_archived_commits() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_option("hoodie.keep.min.commits", "4")
        .with_option("hoodie.keep.max.commits", "6")
        .with_option("hoodie.metadata.compact.max.delta.commits", "1")
        .create()
        .await
        .unwrap();

    // 8 appends on one handle: archival runs at the 7th commit (7 > max=6),
    // pushing the first commits — and the rows only they wrote — into history.
    for i in 0..8 {
        let id = format!("k{i}");
        table
            .append([batch(vec![(id.as_str(), "sf", i)])])
            .await
            .unwrap();
    }

    // Read through the SAME handle, not a reopen.
    let rows = table
        .read(&hudi_core::table::ReadOptions::new())
        .await
        .unwrap();
    let total: usize = rows.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(
        total, 8,
        "rows written by archived commits must stay visible on the writing handle"
    );

    // A keyed mutation through the same handle must still find the row a
    // now-archived commit wrote (the write plans against the same view).
    let result = table.delete("id = 'k0'").await.unwrap();
    assert_eq!(
        result.num_deletes, 1,
        "delete must locate a row written by an archived commit"
    );
}

/// Archival writes the history where `hoodie.timeline.history.path` says,
/// which is where readers look for it.
#[tokio::test]
async fn test_archival_honors_configured_history_path() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_option("hoodie.keep.min.commits", "1")
        .with_option("hoodie.keep.max.commits", "2")
        .with_option("hoodie.metadata.compact.max.delta.commits", "1")
        .with_option("hoodie.timeline.history.path", "archived")
        .create()
        .await
        .unwrap();
    for i in 0..4 {
        let id = format!("k{i}");
        table
            .append([batch(vec![(id.as_str(), "sf", i)])])
            .await
            .unwrap();
    }
    let timeline = dir.path().join(".hoodie/timeline");
    assert!(timeline.join("archived/_version_").exists());
    assert!(!timeline.join("history").exists());
}

/// Snapshot reads of an MDT-enabled table never consult the archived timeline:
/// a history file that cannot be parsed must not fail a snapshot read, the MDT
/// file listing, or a stats-pruned read. Incremental reads do consult it.
#[tokio::test]
async fn test_reads_do_not_depend_on_archived_history() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_option("hoodie.keep.min.commits", "4")
        .with_option("hoodie.keep.max.commits", "6")
        .with_option("hoodie.metadata.compact.max.delta.commits", "1")
        .create()
        .await
        .unwrap();
    for i in 0..8 {
        let id = format!("k{i}");
        table
            .append([batch(vec![(id.as_str(), "sf", i)])])
            .await
            .unwrap();
    }

    let history = dir.path().join(".hoodie/timeline/history");
    let mut corrupted = 0;
    for entry in std::fs::read_dir(&history).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "parquet") {
            std::fs::write(&path, b"not a parquet file").unwrap();
            corrupted += 1;
        }
    }
    assert!(corrupted > 0, "archival must have written a history file");

    let reopened = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let slices = reopened
        .get_file_slices(&hudi_core::table::ReadOptions::new())
        .await
        .unwrap();
    assert_eq!(slices.len(), 8);

    let partition_schema = reopened.get_partition_schema().await.unwrap();
    let pruner =
        PartitionPruner::new(&[], &partition_schema, reopened.hudi_configs.as_ref()).unwrap();
    let records = reopened
        .read_metadata_table_files_partition(&pruner)
        .await
        .unwrap();
    assert_eq!(records["city=sf"].active_file_names().len(), 8);

    let rows = reopened
        .read(&hudi_core::table::ReadOptions::new())
        .await
        .unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 8);

    let filtered = reopened
        .read(
            &hudi_core::table::ReadOptions::new()
                .with_filters([("value", ">=", "5")])
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(filtered.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
}

/// Repeated archival runs must roll the manifest version, keep every L0 file
/// listed in the newest manifest, and prune manifests beyond the retention
/// window (3 versions).
#[tokio::test]
async fn test_repeated_archival_rotates_manifests_and_retains_three() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_option("hoodie.keep.min.commits", "4")
        .with_option("hoodie.keep.max.commits", "6")
        .with_option("hoodie.metadata.compact.max.delta.commits", "1")
        .create()
        .await
        .unwrap();

    for i in 0..16 {
        let id = format!("k{i}");
        table
            .append([batch(vec![(id.as_str(), "sf", i)])])
            .await
            .unwrap();
    }

    let history = dir.path().join(".hoodie/timeline/history");
    let names: Vec<String> = std::fs::read_dir(&history)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .collect();

    let parquets: Vec<&String> = names.iter().filter(|n| n.ends_with(".parquet")).collect();
    assert!(
        parquets.len() >= 2,
        "multiple archival runs must produce multiple L0 files: {names:?}"
    );

    let mut manifest_versions: Vec<u64> = names
        .iter()
        .filter_map(|n| n.strip_prefix("manifest_"))
        .filter_map(|v| v.parse().ok())
        .collect();
    manifest_versions.sort_unstable();
    assert!(
        manifest_versions.len() <= 3,
        "manifest retention must keep at most 3 versions: {manifest_versions:?}"
    );
    assert!(
        *manifest_versions.last().unwrap() >= 2,
        "manifest version must advance across archival runs: {manifest_versions:?}"
    );

    // The newest manifest lists every L0 file (readers depend on it).
    let latest = format!("manifest_{}", manifest_versions.last().unwrap());
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(history.join(latest)).unwrap()).unwrap();
    let listed: Vec<String> = manifest["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["fileName"].as_str().unwrap().to_string())
        .collect();
    for parquet in &parquets {
        assert!(
            listed.contains(parquet),
            "L0 file {parquet} missing from the latest manifest {listed:?}"
        );
    }

    // All 16 rows remain readable through the archival boundary on the same handle.
    let rows = table
        .read(&hudi_core::table::ReadOptions::new())
        .await
        .unwrap();
    let total: usize = rows.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 16);
}

/// Next 17-digit instant time after `ts` (1 ms later).
fn next_instant(ts: &str) -> String {
    format!("{:017}", ts.parse::<u64>().unwrap() + 1)
}

/// Plants a pending instant (`{ts}.{pending_suffix}`) right after the first
/// commit, with a stray base file in a new file group stamped with that
/// instant (the partial output of a table service that never completed),
/// then commits enough to trigger archival. Returns the first commit's
/// instant and whether its completed file is still on the active timeline.
async fn plant_pending_then_archive(
    dir: &Path,
    table_type: TableTypeValue,
    pending_suffix: &str,
) -> (String, bool) {
    let mut table = Table::create(dir.to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        // File listing then comes from storage, where the stray file is visible.
        .with_metadata_table_enabled(false)
        .with_option("hoodie.keep.min.commits", "2")
        .with_option("hoodie.keep.max.commits", "3")
        .create()
        .await
        .unwrap();
    let first = table
        .append([batch(vec![("k0", "sf", 0)])])
        .await
        .unwrap()
        .requested_time
        .unwrap();

    let pending_ts = next_instant(&first);
    let timeline = dir.join(".hoodie/timeline");
    std::fs::write(timeline.join(format!("{pending_ts}.{pending_suffix}")), b"").unwrap();
    let partition = dir.join("city=sf");
    let base = std::fs::read_dir(&partition)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .find(|n| n.ends_with(".parquet"))
        .unwrap();
    std::fs::copy(
        partition.join(&base),
        partition.join(format!(
            "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee-0_0-0-0_{pending_ts}.parquet"
        )),
    )
    .unwrap();

    for i in 1..6 {
        let id = format!("k{i}");
        table
            .append([batch(vec![(id.as_str(), "sf", i)])])
            .await
            .unwrap();
    }
    let first_active = std::fs::read_dir(&timeline)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .any(|n| n.starts_with(&format!("{first}_")));
    (first, first_active)
}

async fn read_row_count(dir: &Path) -> usize {
    let table = Table::new(dir.to_str().unwrap()).await.unwrap();
    table
        .read(&hudi_core::table::ReadOptions::new())
        .await
        .unwrap()
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

/// A pending clustering plan must keep the last completed commit before it on
/// the active timeline. Archiving that commit moves the reader's archival
/// boundary past the pending instant, and the plan's partial output (a new
/// file group) reads as committed.
#[tokio::test]
async fn test_archival_retains_commit_before_pending_clustering() {
    let dir = tempdir().unwrap();
    let (first, first_active) = plant_pending_then_archive(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        "clustering.requested",
    )
    .await;
    assert_eq!(
        read_row_count(dir.path()).await,
        6,
        "the pending clustering's output must not read as committed"
    );
    assert!(
        first_active,
        "the completed commit before the pending clustering ({first}) must stay active"
    );
}

/// Same for a pending compaction plan on a merge-on-read table.
#[tokio::test]
async fn test_archival_retains_commit_before_pending_compaction() {
    let dir = tempdir().unwrap();
    let (first, first_active) = plant_pending_then_archive(
        dir.path(),
        TableTypeValue::MergeOnRead,
        "compaction.requested",
    )
    .await;
    assert_eq!(
        read_row_count(dir.path()).await,
        6,
        "the pending compaction's output must not read as committed"
    );
    assert!(
        first_active,
        "the completed commit before the pending compaction ({first}) must stay active"
    );
}

/// A pending clean is not a write action and does not hold archival back
/// (Java bounds archival by the write timeline's pending instants only).
#[tokio::test]
async fn test_archival_not_blocked_by_pending_clean() {
    let dir = tempdir().unwrap();
    let (first, first_active) =
        plant_pending_then_archive(dir.path(), TableTypeValue::CopyOnWrite, "clean.requested")
            .await;
    assert!(
        !first_active,
        "a pending clean must not stop archival of {first}"
    );
}

fn value_for_key(batches: &[RecordBatch], key: &str) -> Option<i64> {
    for batch in batches {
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
        for row in 0..batch.num_rows() {
            if !ids.is_null(row) && ids.value(row) == key {
                return Some(values.value(row));
            }
        }
    }
    None
}

/// An archived deltacommit has no completion time on the active timeline, so
/// its log must still sort before logs of newer active deltacommits in the same
/// file slice and merge in instant order, both via the metadata table and via
/// storage listing.
#[tokio::test]
async fn test_archived_deltacommit_log_sorts_and_merges_before_newer_log() {
    for metadata_table_enabled in [true, false] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_metadata_table_enabled(metadata_table_enabled)
            .with_option("hoodie.keep.min.commits", "2")
            .with_option("hoodie.keep.max.commits", "3")
            .with_option("hoodie.metadata.compact.max.delta.commits", "1")
            // Commit counts would keep the delta commits for compaction.
            .with_option("hoodie.compact.inline.trigger.strategy", "TIME_ELAPSED")
            .create()
            .await
            .unwrap();
        assert_eq!(table.is_metadata_table_enabled(), metadata_table_enabled);
        assert_eq!(
            dir.path().join(".hoodie/metadata").exists(),
            metadata_table_enabled
        );

        table.append([batch(vec![("a", "sf", 0)])]).await.unwrap();
        let archived_instant = table
            .upsert([batch(vec![("a", "sf", 1)])])
            .await
            .unwrap()
            .requested_time
            .unwrap();

        for i in 0..4 {
            let id = format!("k{i}");
            table
                .append([batch(vec![(id.as_str(), "sf", i)])])
                .await
                .unwrap();
        }

        let timeline = dir.path().join(".hoodie/timeline");
        let archived_still_active = std::fs::read_dir(&timeline)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .any(|n| n.starts_with(&format!("{archived_instant}_")));
        assert!(
            !archived_still_active,
            "deltacommit {archived_instant} must have been archived"
        );

        let active_instant = table
            .upsert([batch(vec![("a", "sf", 2)])])
            .await
            .unwrap()
            .requested_time
            .unwrap();

        let reopened = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(reopened.is_metadata_table_enabled(), metadata_table_enabled);
        for handle in [&table, &reopened] {
            let slices = handle
                .get_file_slices(&hudi_core::table::ReadOptions::new())
                .await
                .unwrap();
            let slice = slices
                .iter()
                .find(|s| s.has_log_file())
                .expect("expected a file slice with log files");
            let logs: Vec<_> = slice.log_files.iter().collect();
            assert_eq!(
                logs.len(),
                2,
                "expected archived and active log in one slice (metadata_table_enabled={metadata_table_enabled})"
            );
            assert!(
                logs[0].completion_time.is_none(),
                "archived deltacommit log has no active completion time"
            );
            assert!(
                logs[1].completion_time.is_some(),
                "active deltacommit log has a completion time"
            );
            assert_eq!(
                logs.iter()
                    .map(|l| l.delta_commit_time.as_str())
                    .collect::<Vec<_>>(),
                vec![archived_instant.as_str(), active_instant.as_str()],
                "log files in a slice must be ordered by instant time (metadata_table_enabled={metadata_table_enabled})"
            );

            for reader_version in ["2", "1"] {
                let options = hudi_core::table::ReadOptions::new().with_hudi_option(
                    hudi_core::config::read::HudiReadConfig::FileGroupReaderVersion.as_ref(),
                    reader_version,
                );
                let rows = handle.read(&options).await.unwrap();
                assert_eq!(
                    value_for_key(&rows, "a"),
                    Some(2),
                    "reader v{reader_version} must merge newer log after archived log (metadata_table_enabled={metadata_table_enabled})"
                );
            }
        }
    }
}

/// An incremental read cannot see archived commits, so a window that starts
/// before the active timeline, or has no start, is refused, naming the boundary.
/// A window starting at the boundary reads the active commits, and a snapshot
/// read followed by an incremental read from the latest completion time reads
/// every row once.
#[tokio::test]
async fn test_incremental_window_before_the_active_timeline_is_refused() {
    use hudi_core::error::CoreError;
    use hudi_core::table::{QueryType, ReadOptions};

    let dir = tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_option("hoodie.keep.min.commits", "2")
        .with_option("hoodie.keep.max.commits", "3")
        .with_option("hoodie.clean.commits.retained", "1")
        .with_option("hoodie.commits.archival.batch", "1")
        // Commits stay active until a metadata table compaction covers them.
        .with_option("hoodie.metadata.compact.max.delta.commits", "1")
        .create()
        .await
        .unwrap();
    let rows = |batches: Vec<RecordBatch>| batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    let incremental = || ReadOptions::new().with_query_type(QueryType::Incremental);

    let mut completion_times = Vec::new();
    for i in 0..8 {
        if i == 2 {
            // Nothing is archived yet, so a window with no start misses nothing.
            let unarchived = Table::new(base_uri).await.unwrap();
            assert_eq!(rows(unarchived.read(&incremental()).await.unwrap()), 2);
        }
        let result = table
            .upsert([batch(vec![(&format!("k{i}"), "sf", i)])])
            .await
            .unwrap();
        completion_times.push(result.completion_time.unwrap());
    }
    let table = Table::new(base_uri).await.unwrap();
    let active = table.timeline.completed_commits.len();
    assert!(active < 8, "the fixture must archive some commits");
    // The error is where a caller learns the boundary.
    let err = table.read(&incremental()).await.unwrap_err().to_string();
    let boundary = err
        .split_once("begins at '")
        .and_then(|(_, rest)| rest.split_once('\''))
        .map(|(boundary, _)| boundary.to_string())
        .unwrap_or_else(|| panic!("the error must name the boundary: {err}"));

    // From an archived commit, and with no start at all: both windows reach
    // archived commits, and the error names the boundary.
    for (options, window) in [
        (
            incremental().with_start_timestamp(&completion_times[0]),
            format!("starts at '{}'", completion_times[0]),
        ),
        (incremental(), "has no start".to_string()),
    ] {
        // Planning the slices alone is refused too, not only the read.
        assert!(matches!(
            table.get_file_slices(&options).await.unwrap_err(),
            CoreError::Unsupported(_)
        ));
        let err = table.read(&options).await.unwrap_err();
        assert!(
            matches!(&err, CoreError::Unsupported(message)
                if message.contains(&window)
                    && message.contains(&format!("begins at '{boundary}'"))
                    && message.contains("snapshot read")),
            "{err}"
        );
    }

    // Starting at the boundary reads the active commits.
    let from_boundary = incremental().with_start_timestamp(&boundary);
    assert_eq!(rows(table.read(&from_boundary).await.unwrap()), active);

    // A window inside the active timeline is read as before.
    let inside = incremental().with_start_timestamp(&completion_times[6]);
    assert_eq!(rows(table.read(&inside).await.unwrap()), 1);

    // The way to read the whole table: a snapshot read, then incremental reads
    // from the latest completion time of the same handle. A commit made in
    // between is read once, and nothing the snapshot returned comes back.
    let checkpoint = table.timeline.get_latest_completion_time().unwrap();
    assert_eq!(rows(table.read(&ReadOptions::new()).await.unwrap()), 8);
    let mut writer = Table::new(base_uri).await.unwrap();
    writer
        .upsert([batch(vec![("k0", "sf", 10), ("k9", "sf", 9)])])
        .await
        .unwrap();
    let after = Table::new(base_uri).await.unwrap();
    let changes = incremental().with_start_timestamp(&checkpoint);
    assert_eq!(rows(after.read(&changes).await.unwrap()), 2);
}

/// Commits stay active until a metadata table compaction holds their changes:
/// once another engine archives the metadata timeline to match, a reader would
/// skip the metadata log files of an archived commit.
#[tokio::test]
async fn test_archival_waits_for_a_metadata_table_compaction() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_option("hoodie.keep.min.commits", "2")
        .with_option("hoodie.keep.max.commits", "3")
        .with_option("hoodie.metadata.compact.max.delta.commits", "10")
        .create()
        .await
        .unwrap();
    let timeline = dir.path().join(".hoodie/timeline");
    let metadata_timeline = dir.path().join(".hoodie/metadata/.hoodie/timeline");
    let mut held_back = 0;
    for i in 0..12 {
        let compacted = !completed_commits(&metadata_timeline).is_empty();
        let id = format!("k{i}");
        table
            .append([batch(vec![(id.as_str(), "sf", i)])])
            .await
            .unwrap();
        let active = completed_commits(&timeline).len();
        if !compacted {
            assert_eq!(active, i as usize + 1);
            held_back += usize::from(active > 3);
        }
    }
    assert!(held_back > 0, "compacted before archival was due");
    assert!(completed_commits(&timeline).len() < 12);
    assert_eq!(read_row_count(dir.path()).await, 12);
}

/// Without a metadata table there is no compaction to wait for, also when the
/// handle enables one that the table never built.
#[tokio::test]
async fn test_archival_without_a_metadata_table_does_not_wait() {
    for enable in [None, Some(("hoodie.metadata.enable", "true"))] {
        let dir = tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        Table::create(uri)
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap();
        let mut options = vec![
            ("hoodie.keep.min.commits", "2"),
            ("hoodie.keep.max.commits", "3"),
        ];
        options.extend(enable);
        let mut table = Table::new_with_options(uri, options).await.unwrap();
        for i in 0..5 {
            let id = format!("k{i}");
            table
                .append([batch(vec![(id.as_str(), "sf", i)])])
                .await
                .unwrap();
        }
        let active = completed_commits(&dir.path().join(".hoodie/timeline"));
        assert!(active.len() <= 3, "{enable:?}: {active:?}");
        assert_eq!(read_row_count(dir.path()).await, 5);
    }
}
