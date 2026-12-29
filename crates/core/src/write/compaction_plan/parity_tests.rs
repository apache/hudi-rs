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

/// Planning lists the timeline once on both layouts, so the pending file
/// groups and the file slices come from one listing.
#[tokio::test]
async fn test_planning_lists_the_timeline_once() {
    for (fixture, timeline) in [
        (
            QuickstartTripsTable::MorPendingCompactionV6.path_to_mor_avro(),
            "/.hoodie",
        ),
        (
            QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro(),
            "/.hoodie/timeline",
        ),
    ] {
        let (store, requests) = crate::storage::counting::CountingObjectStore::new(
            std::sync::Arc::new(object_store::local::LocalFileSystem::new()),
        );
        let mut table = crate::table::builder::TableBuilder::from_base_uri(&fixture)
            .with_option("hoodie.metadata.enable", "false")
            .with_object_store(store)
            .build()
            .await
            .unwrap();
        let listed = format!("{}{timeline}", fixture.trim_matches('/'));
        let timeline_lists = || {
            requests
                .listed_prefixes()
                .iter()
                .filter(|prefix| prefix.ends_with(&listed))
                .count()
        };
        let before = timeline_lists();
        assert!(before > 0, "{fixture}: {:?}", requests.listed_prefixes());
        CompactionSnapshot::from_table(&mut table, "20990101000000000")
            .await
            .unwrap();
        assert_eq!(timeline_lists() - before, 1, "{fixture}");
    }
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
