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
//! Reads racing a writer, or other reads on the same handle. The `#[ignore]`d tests are probes
//! that print what the reader does: run them with `-- --ignored --nocapture`.

use hudi_core::table::{ReadOptions, Table};
use std::path::{Path, PathBuf};

fn rows(batches: &[arrow_array::RecordBatch]) -> usize {
    batches.iter().map(|b| b.num_rows()).sum()
}

/// Copy an existing base file under a NEW file id at `instant`, leaving no
/// commit for that instant — a writer that wrote its data file and then died.
fn plant_orphan_base_file(table_dir: &Path, instant: &str) -> PathBuf {
    let existing = std::fs::read_dir(table_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| p.extension().is_some_and(|x| x == "parquet"))
        .expect("fixture has a base file to copy");
    let orphan = table_dir.join(format!(
        "b179bdb3-731c-4894-b855-abfcd6921008-0_0-1-1_{instant}.parquet"
    ));
    std::fs::copy(&existing, &orphan).unwrap();
    orphan
}

fn fixture_zip(relative: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../test")
        .join(relative)
}

async fn probe(zip: &str, label: &str) {
    probe_with_reader_version(zip, label, "1").await;
    probe_with_reader_version(zip, label, "2").await;
}

async fn probe_with_reader_version(zip: &str, label: &str, reader_version: &str) {
    use hudi_core::config::read::HudiReadConfig;
    let dir = hudi_test::extract_test_table_fresh(&fixture_zip(zip));
    let table_dir = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| p.is_dir() && p.join(".hoodie").exists())
        .expect("extracted fixture holds one table dir");

    let opts = ReadOptions::new().with_hudi_option(
        HudiReadConfig::FileGroupReaderVersion.as_ref(),
        reader_version,
    );
    let table = Table::new(table_dir.to_str().unwrap()).await.unwrap();
    let before = rows(&table.read(&opts).await.unwrap());

    // One tick below the latest commit: within the snapshot bound, and above the archival
    // boundary, so the instant counts as pending and not as archived.
    let latest_ts = table
        .get_timeline()
        .get_latest_commit_time()
        .unwrap()
        .to_string();
    let orphan_instant = format!(
        "{:0width$}",
        latest_ts.parse::<u64>().unwrap() - 1,
        width = latest_ts.len()
    );
    let orphan_instant = orphan_instant.as_str();
    plant_orphan_base_file(&table_dir, orphan_instant);

    let table = Table::new(table_dir.to_str().unwrap()).await.unwrap();
    let after = rows(&table.read(&opts).await.unwrap());
    assert_eq!(
        after, before,
        "{label} (reader version {reader_version}): a base file whose commit never \
         completed must not be readable; {before} rows became {after}"
    );
}

/// Timeline layout v1 records no completion times, so finding one cannot be the test for a
/// completed commit.
#[tokio::test]
async fn test_a_base_file_from_an_uncommitted_instant_is_not_readable() {
    // Instant sits between the fixture's two commits, so it is <= the snapshot
    // timestamp and therefore not excluded by the as-of bound.
    probe(
        "data/sample_table/cow/v6_nonpartitioned.zip",
        "v6 COW (layout v1)",
    )
    .await;
    probe(
        "data/sample_table/mor/parquet/v6_nonpartitioned.zip",
        "v6 MOR (layout v1)",
    )
    .await;
    probe(
        "data/sample_table/cow/v8_nonpartitioned.zip",
        "v8 COW (layout v2)",
    )
    .await;
}

/// The instants in the v9 fixture, as (requested, completion) pairs.
const V9_INSTANTS: &[(&str, &str)] = &[
    ("20260307162557587", "20260307162601961"),
    ("20260307162604102", "20260307162605084"),
    ("20260307162606034", "20260307162606865"),
    ("20260307162607806", "20260307162608609"),
    ("20260307162609526", "20260307162610303"),
    ("20260307162611195", "20260307162612005"),
    ("20260307162612542", "20260307162613746"),
    ("20260307162615591", "20260307162616433"),
    ("20260307162616932", "20260307162617668"),
    ("20260307162620509", "20260307162621330"),
];

/// The window holds one instant's completion time and no instant's requested time. The control
/// window holds only the requested time of the same commit.
#[tokio::test]
async fn incremental_admits_a_commit_by_completion_time_not_requested_time() {
    use hudi_core::config::read::HudiReadConfig;
    use hudi_core::table::QueryType;

    let dir = hudi_test::extract_test_table_fresh(&fixture_zip(
        "data/sample_table/mor/avro/v9_txns_simple_meta.zip",
    ));
    let table_dir = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| p.is_dir() && p.join(".hoodie").exists())
        .unwrap();
    let table = Table::new(table_dir.to_str().unwrap()).await.unwrap();

    // A window that contains instant #2's COMPLETION time but not its
    // REQUESTED time, and no other instant by either measure.
    let start = "20260307162604500";
    let end = "20260307162605500";

    let by_requested: Vec<&str> = V9_INSTANTS
        .iter()
        .filter(|(req, _)| *req > start && *req <= end)
        .map(|(req, _)| *req)
        .collect();
    let by_completion: Vec<&str> = V9_INSTANTS
        .iter()
        .filter(|(_, comp)| *comp > start && *comp <= end)
        .map(|(req, _)| *req)
        .collect();
    println!("window ({start}, {end}]");
    println!("  instants by REQUESTED time  : {by_requested:?}");
    println!("  instants by COMPLETION time : {by_completion:?}  <- what Hudi 1.x returns");

    // The window only distinguishes the two measures if exactly one instant
    // falls in it by completion time and none by requested time.
    assert!(
        by_requested.is_empty(),
        "the window must contain no instant's REQUESTED time, or it cannot tell \
         the two measures apart; got {by_requested:?}"
    );
    assert_eq!(
        by_completion.len(),
        1,
        "the window must contain exactly one instant's COMPLETION time; got {by_completion:?}"
    );

    for reader_version in ["1", "2"] {
        let options = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp(start)
            .with_end_timestamp(end)
            .with_hudi_option(
                HudiReadConfig::FileGroupReaderVersion.as_ref(),
                reader_version,
            );
        let got = rows(&table.read(&options).await.unwrap());

        // Control: a window around the same commit's REQUESTED time.
        let control_opts = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp("20260307162604000")
            .with_end_timestamp("20260307162604500")
            .with_hudi_option(
                HudiReadConfig::FileGroupReaderVersion.as_ref(),
                reader_version,
            );
        let control = rows(&table.read(&control_opts).await.unwrap());
        println!(
            "  reader version={reader_version} completion-time window -> {got} row(s); \
             requested-time control window -> {control} row(s)"
        );

        assert_eq!(
            got, 1,
            "reader version '{reader_version}': the commit whose COMPLETION time is in the window \
             must be returned, as Hudi returns it"
        );
        assert_eq!(
            control, 0,
            "reader version '{reader_version}': a window holding only the commit's REQUESTED time \
             must return nothing — returning rows there is ranging on requested time"
        );
    }
}

/// Prints whether a file of an archived commit stays visible, as it does in Java
/// (`BaseHoodieTimeline#containsOrBeforeTimelineStarts`).
#[ignore = "probe: archived-commit visibility"]
#[tokio::test]
async fn probe_archived_commit_file_visibility() {
    let dir = hudi_test::extract_test_table_fresh(&fixture_zip(
        "data/sample_table/cow/v8_nonpartitioned.zip",
    ));
    let table_dir = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| p.is_dir() && p.join(".hoodie").exists())
        .unwrap();

    let earliest = "20250713010535797";
    let as_of = ReadOptions::new().with_as_of_timestamp(earliest);

    let table = Table::new(table_dir.to_str().unwrap()).await.unwrap();
    let before = rows(&table.read(&as_of).await.unwrap());

    // Archive it: Hudi moves the completed instant out of the active timeline.
    let timeline = table_dir.join(".hoodie").join("timeline");
    let archived_dir = timeline.join("history");
    std::fs::create_dir_all(&archived_dir).unwrap();
    let mut moved = 0;
    for entry in std::fs::read_dir(&timeline).unwrap().filter_map(|e| e.ok()) {
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with(earliest) {
            std::fs::rename(entry.path(), archived_dir.join(&name)).unwrap();
            moved += 1;
        }
    }
    assert!(
        moved > 0,
        "expected to archive the earliest instant's files"
    );

    let table = Table::new(table_dir.to_str().unwrap()).await.unwrap();
    let after = rows(&table.read(&as_of).await.unwrap());
    println!(
        "v8 time-travel as-of the earliest commit: rows before archival={before} after={after}  {}",
        if after == before {
            "OK (archived commit still visible)"
        } else {
            "*** COMMITTED ROWS LOST AFTER ARCHIVAL ***"
        }
    );
}

#[ignore = "probe: what commit times does the window's slice carry?"]
#[tokio::test]
async fn probe_commit_times_in_window_slice() {
    use hudi_core::config::read::HudiReadConfig;
    let dir = hudi_test::extract_test_table_fresh(&fixture_zip(
        "data/sample_table/mor/avro/v9_txns_simple_meta.zip",
    ));
    let table_dir = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| p.is_dir() && p.join(".hoodie").exists())
        .unwrap();
    let table = Table::new(table_dir.to_str().unwrap()).await.unwrap();

    // Snapshot as of the window end: these are the rows the incremental read
    // then masks.
    let opts = ReadOptions::new()
        .with_as_of_timestamp("20260307162605500")
        .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2");
    let batches = table.read(&opts).await.unwrap();
    for b in &batches {
        let col = b.column_by_name("_hoodie_commit_time").unwrap();
        let s = col
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        let mut times: Vec<&str> = (0..b.num_rows()).map(|i| s.value(i)).collect();
        times.sort_unstable();
        times.dedup();
        println!(
            "slice rows={} distinct _hoodie_commit_time={:?}",
            b.num_rows(),
            times
        );
    }
}

/// A read whose filter prunes most file groups must not shrink what an unfiltered read returns on
/// the same handle or a clone of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_concurrent_reads_on_one_handle_plan_independently() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    const ROWS: i64 = 400;
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().to_str().unwrap();
    let mut writer = Table::create(base)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["p"])
        .create()
        .await
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("p", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(0..ROWS)),
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|i| format!("p{:02}", i % 40)),
            )),
        ],
    )
    .unwrap();
    writer.append([batch]).await.unwrap();

    let table = Table::new(base).await.unwrap();
    let all = ReadOptions::new()
        .with_filters([("id", ">=", "0")])
        .unwrap();
    let one = ReadOptions::new().with_filters([("id", "=", "7")]).unwrap();
    assert_eq!(rows(&table.read(&all).await.unwrap()), ROWS as usize);
    assert_eq!(rows(&table.read(&one).await.unwrap()), 1);

    for _ in 0..30 {
        let full = {
            let (table, all) = (table.clone(), all.clone());
            tokio::spawn(async move { rows(&table.read(&all).await.unwrap()) })
        };
        let filtered: Vec<_> = (0..3)
            .map(|_| {
                let (table, one) = (table.clone(), one.clone());
                tokio::spawn(async move { rows(&table.read(&one).await.unwrap()) })
            })
            .collect();
        assert_eq!(full.await.unwrap(), ROWS as usize);
        for f in filtered {
            assert_eq!(f.await.unwrap(), 1);
        }
    }
}
