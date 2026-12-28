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

//! Parity with the compaction plans Spark wrote into the fixtures.
//!
//! Each fixture holds a `.compaction.requested` Spark scheduled. The table is
//! copied and rewound to the state Spark scheduled on: instants requested at
//! or after the compaction instant are removed with the data files they
//! wrote, and those requested before it that completed at or after it are
//! put back to inflight (their files stay, as they were on storage). The
//! copy is planned with the metadata table off, so file sizes come from the
//! storage listing. The plan built from that copy at the same instant must equal
//! Spark's, field for field, metrics included.

use std::path::Path;

use hudi_test::{QuickstartTripsTable, SampleTable};

use super::*;
use crate::table::Table;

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

fn leading_digits(text: &str) -> &str {
    let end = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    &text[..end]
}

/// The instant a data file name carries: a base file's commit time, or a log
/// file's delta commit (layout 2) or base (layout 1) instant.
fn data_file_instant(name: &str) -> Option<&str> {
    if let Some(log) = name.strip_prefix('.') {
        let (_, rest) = log.split_once('_')?;
        return rest.contains(".log.").then(|| leading_digits(rest));
    }
    let (stem, _) = name.rsplit_once('.')?;
    let (_, instant) = stem.rsplit_once('_')?;
    Some(instant)
}

fn rewind_data_files(dir: &Path, before: &str) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        if entry.file_type().unwrap().is_dir() {
            if name != ".hoodie" {
                rewind_data_files(&entry.path(), before);
            }
        } else if data_file_instant(&name).is_some_and(|instant| instant >= before) {
            std::fs::remove_file(entry.path()).unwrap();
        }
    }
}

/// Puts the table at `dir` back to its state before instant `before` was requested.
fn rewind(dir: &Path, before: &str, layout_two: bool) {
    let timeline = if layout_two {
        dir.join(".hoodie/timeline")
    } else {
        dir.join(".hoodie")
    };
    for entry in std::fs::read_dir(&timeline).unwrap() {
        let entry = entry.unwrap();
        if !entry.file_type().unwrap().is_file() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        let requested = leading_digits(&name);
        if requested.is_empty() {
            continue;
        }
        let completion = name[requested.len()..]
            .strip_prefix('_')
            .map(leading_digits);
        if requested >= before || completion.is_some_and(|completion| completion >= before) {
            std::fs::remove_file(entry.path()).unwrap();
        }
    }
    rewind_data_files(dir, before);
}

/// The plan Spark wrote at `instant`, and the plan this crate builds for the
/// rewound copy of `fixture` at the same instant with `options`.
async fn plans(
    fixture: &str,
    instant: &str,
    layout_two: bool,
    options: &[(&str, &str)],
) -> (CompactionPlan, Option<CompactionPlan>) {
    let timeline = if layout_two {
        ".hoodie/timeline"
    } else {
        ".hoodie"
    };
    let requested = Path::new(fixture).join(format!("{timeline}/{instant}.compaction.requested"));
    let java = CompactionPlan::from_avro_bytes(&std::fs::read(requested).unwrap()).unwrap();

    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("table");
    copy_dir(Path::new(fixture), &dir);
    rewind(&dir, instant, layout_two);
    let mut table_options = vec![("hoodie.metadata.enable", "false")];
    table_options.extend_from_slice(options);
    let mut table = Table::new_with_options(dir.to_str().unwrap(), table_options)
        .await
        .unwrap();
    let config = CompactionScheduleConfig::from_options(&table.hudi_configs.as_options()).unwrap();
    let snapshot = CompactionSnapshot::from_table(&mut table, instant)
        .await
        .unwrap();
    let ours = plan_compaction(&snapshot, instant, &config, java.extra_metadata.as_ref()).unwrap();
    // The Avro bytes this crate writes read back as the same plan.
    if let Some(plan) = &ours {
        let bytes = plan.to_avro_bytes().unwrap();
        assert_eq!(&CompactionPlan::from_avro_bytes(&bytes).unwrap(), plan);
    }
    (java, ours)
}

async fn assert_parity(fixture: &str, instant: &str, layout_two: bool, options: &[(&str, &str)]) {
    let (java, ours) = plans(fixture, instant, layout_two, options).await;
    assert_eq!(ours.as_ref(), Some(&java), "plan of {fixture} at {instant}");
}

/// Table version 6, timeline layout 1, non-partitioned: two delta commits,
/// so Spark scheduled with `max.delta.commits` at most 2.
#[tokio::test]
async fn test_plan_matches_spark_v6_pending_compaction() {
    let fixture = QuickstartTripsTable::MorPendingCompactionV6.path_to_mor_avro();
    let options = [("hoodie.compact.inline.max.delta.commits", "2")];
    assert_parity(&fixture, "20261107230653491", false, &options).await;
    // One more required delta commit and Java's trigger does not fire.
    let (_, ours) = plans(
        &fixture,
        "20261107230653491",
        false,
        &[("hoodie.compact.inline.max.delta.commits", "3")],
    )
    .await;
    assert_eq!(ours, None);
}

/// Table version 8, partitioned, with Java's default
/// trigger: five delta commits and no earlier compaction. Three file groups,
/// ordered by total log size.
#[tokio::test]
async fn test_plan_matches_spark_v8_trips() {
    let fixture = QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro();
    assert_parity(&fixture, "20251220210129235", true, &[]).await;
}

/// Table version 9, non-partitioned, three delta commits.
#[tokio::test]
async fn test_plan_matches_spark_v9_compacted_incremental() {
    let fixture = QuickstartTripsTable::V9MorCompactedIncremental.path_to_mor_avro();
    let options = [("hoodie.compact.inline.max.delta.commits", "3")];
    assert_parity(&fixture, "20260807223529164", true, &options).await;
}

/// Table version 9, partitioned, a clustering before the compaction: only
/// the file groups with log files after it are planned.
#[tokio::test]
async fn test_plan_matches_spark_v9_txns_simple() {
    let fixture = SampleTable::V9TxnsSimpleMeta.path_to_mor_avro();
    assert_parity(&fixture, "20260307162618152", true, &[]).await;
}

/// Table version 9, complex key generator, partitioned.
#[tokio::test]
async fn test_plan_matches_spark_v9_txns_complex() {
    let fixture = SampleTable::V9TxnsComplexMeta.path_to_mor_avro();
    assert_parity(&fixture, "20260307162648587", true, &[]).await;
}

/// Table version 9, non-partitioned, five log files in one file group.
#[tokio::test]
async fn test_plan_matches_spark_v9_txns_nonpart() {
    let fixture = SampleTable::V9TxnsNonpartMeta.path_to_mor_avro();
    assert_parity(&fixture, "20260307162714722", true, &[]).await;
}

/// Every row of the table at `dir` but its `_hoodie_file_name`, whose write
/// token differs between engines, sorted by record key, one line a row.
async fn rows_without_file_name(dir: &Path) -> String {
    let table = Table::new(dir.to_str().unwrap()).await.unwrap();
    let batches = table.read(&crate::table::ReadOptions::new()).await.unwrap();
    let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
    let keep: Vec<usize> = (0..batch.num_columns())
        .filter(|i| batch.schema().field(*i).name() != "_hoodie_file_name")
        .collect();
    let batch = batch.project(&keep).unwrap();
    let keys = batch.column_by_name("_hoodie_record_key").unwrap();
    let order = arrow::compute::sort_to_indices(keys, None, None).unwrap();
    let batch = arrow::compute::take_record_batch(&batch, &order).unwrap();
    let mut text = String::new();
    for row in 0..batch.num_rows() {
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            let value = arrow::util::display::array_value_to_string(column, row).unwrap();
            text.push_str(&format!("{}={value} ", field.name()));
        }
        text.push('\n');
    }
    text
}

/// `(partition, file id, prev commit, writes, log files compacted)` of each
/// write stat of a commit, and its operation type and compacted flag. Java's
/// `totalLogSizeCompacted` is left out: it sums the sizes of the log blocks its
/// reader scanned, which this crate's reader does not report, so the stat
/// holds the log files' sizes instead.
type CommitSummary = (
    Vec<(String, String, String, i64, i64)>,
    Option<String>,
    Option<bool>,
);

fn commit_summary(timeline: &Path, instant: &str) -> (String, CommitSummary) {
    let name = std::fs::read_dir(timeline)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .find(|name| name.starts_with(&format!("{instant}_")) && name.ends_with(".commit"))
        .unwrap_or_else(|| panic!("no completed commit at {instant}"));
    let metadata = crate::metadata::commit::HoodieCommitMetadata::from_avro_bytes(
        &std::fs::read(timeline.join(&name)).unwrap(),
    )
    .unwrap();
    let mut stats: Vec<_> = metadata
        .iter_write_stats()
        .map(|(partition, stat)| {
            (
                partition.clone(),
                stat.file_id.clone().unwrap(),
                stat.prev_commit.clone().unwrap(),
                stat.num_writes.unwrap(),
                stat.total_log_files_compacted.unwrap(),
            )
        })
        .collect();
    stats.sort();
    let suffix = name.rsplit_once('.').unwrap().1.to_string();
    (suffix, (stats, metadata.operation_type, metadata.compacted))
}

/// A compaction Spark scheduled, run here from its requested plan, gives the
/// rows, timeline files and commit metadata Spark's own run of it gave: the
/// fixture holds both the plan and Spark's completed commit.
#[tokio::test]
async fn test_run_compaction_runs_a_plan_spark_scheduled() {
    let fixture = QuickstartTripsTable::V9MorCompactedIncremental.path_to_mor_avro();
    let fixture = Path::new(&fixture);
    let instant = "20260807223529164";
    let next_write = "20260807223530452";
    let requested = format!(".hoodie/timeline/{instant}.compaction.requested");
    let temp = tempfile::tempdir().unwrap();

    let spark = temp.path().join("spark");
    copy_dir(fixture, &spark);
    rewind(&spark, next_write, true);

    let ours = temp.path().join("ours");
    copy_dir(fixture, &ours);
    rewind(&ours, instant, true);
    std::fs::copy(fixture.join(&requested), ours.join(&requested)).unwrap();

    let mut table = Table::new(ours.to_str().unwrap()).await.unwrap();
    let result = table.run_compaction(instant).await.unwrap();
    assert_eq!(result.requested_time.as_deref(), Some(instant));
    assert_eq!((result.num_file_groups, result.num_log_files), (1, 2));

    assert_eq!(
        rows_without_file_name(&ours).await,
        rows_without_file_name(&spark).await
    );
    let instant_files = |dir: &Path| {
        let mut names: Vec<String> = std::fs::read_dir(dir.join(".hoodie/timeline"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with(instant))
            .map(|name| match name.split_once('_') {
                Some((_, completed)) => completed.split_once('.').unwrap().1.to_string(),
                None => name,
            })
            .collect();
        names.sort();
        names
    };
    assert_eq!(instant_files(&ours), instant_files(&spark));
    assert_eq!(
        std::fs::read(ours.join(&requested)).unwrap(),
        std::fs::read(fixture.join(&requested)).unwrap(),
        "the plan is kept as Spark wrote it"
    );
    assert_eq!(
        commit_summary(&ours.join(".hoodie/timeline"), instant),
        commit_summary(&spark.join(".hoodie/timeline"), instant)
    );
}

#[test]
fn test_data_file_instant_reads_base_and_log_names() {
    assert_eq!(
        data_file_instant("f1-0_0-16-19_20261107230645098.parquet"),
        Some("20261107230645098")
    );
    assert_eq!(
        data_file_instant(".f1-0_20261107230645098.log.1_0-31-42"),
        Some("20261107230645098")
    );
    assert_eq!(data_file_instant(".hoodie_partition_metadata"), None);
}
