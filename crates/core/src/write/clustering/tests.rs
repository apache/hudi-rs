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
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;

use super::*;
use crate::file_group::base_file::BaseFile;
use crate::file_group::log_file::LogFile;
use crate::metadata::replace_commit::HoodieRequestedReplaceMetadata;
use crate::storage::file_metadata::FileMetadata;

// ---------------------------------------------------------------------------
// Parity with plans Java wrote for the same tables
// ---------------------------------------------------------------------------

/// The group size, target file size and group count `generate.py` passes Java
/// for the `*_limits` and `*_incremental` fixtures.
const LIMITS: Option<(i64, u64, usize)> = Some((11500, 5000, 4));

fn fixture_zip(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../test/data/clustering_plan")
        .join(format!("{name}.zip"))
}

/// `path` from the table directory down, so plans written under different
/// base paths compare.
fn relative(path: &str, table_dir: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    let marker = format!("/{table_dir}/");
    match path.find(&marker) {
        Some(index) => path[index + marker.len()..].to_string(),
        None => panic!("{path} is not under a '{table_dir}' directory"),
    }
}

fn normalized(mut plan: ClusteringPlan, table_dir: &str) -> ClusteringPlan {
    for group in plan.input_groups.iter_mut().flatten() {
        for slice in group.slices.iter_mut().flatten() {
            if let Some(path) = slice.data_file_path.as_mut() {
                *path = relative(path, table_dir);
            }
            for path in slice.delta_file_paths.iter_mut().flatten() {
                *path = relative(path, table_dir);
            }
        }
    }
    // Java collects these in a hash set.
    if let Some(missing) = plan.missing_schedule_partitions.as_mut() {
        missing.sort();
    }
    plan
}

/// The fixture's pending Java clustering plans, oldest first, with their
/// requested file paths.
fn java_plans(table_path: &Path) -> Vec<(String, PathBuf, ClusteringPlan)> {
    let layout_two = table_path.join(".hoodie/timeline").is_dir();
    let dir = if layout_two {
        table_path.join(".hoodie/timeline")
    } else {
        table_path.join(".hoodie")
    };
    let suffix = if layout_two {
        ".clustering.requested"
    } else {
        ".replacecommit.requested"
    };
    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    let completed = |timestamp: &str| {
        names.iter().any(|name| {
            name == &format!("{timestamp}.replacecommit")
                || (name.starts_with(&format!("{timestamp}_")) && name.ends_with(".replacecommit"))
        })
    };
    let mut plans: Vec<(String, PathBuf, ClusteringPlan)> = names
        .iter()
        .filter_map(|name| {
            let timestamp = name.strip_suffix(suffix)?.to_string();
            if completed(&timestamp) {
                return None;
            }
            let path = dir.join(name);
            let plan = ClusteringPlan::from_requested_avro_bytes(&std::fs::read(&path).unwrap())
                .unwrap()?;
            Some((timestamp, path, plan))
        })
        .collect();
    plans.sort_by(|a, b| a.0.cmp(&b.0));
    assert!(!plans.is_empty(), "no Java clustering plan in {dir:?}");
    plans
}

/// Layout 1 completion times are the completed instant files' modification
/// times in local time, which extraction loses: give each file the wall-clock
/// time it had where the fixture was written, as this host's local time.
/// Zips keep whole seconds where Java saw milliseconds, so a regenerated
/// fixture whose commit completes in the same second as a window bound may
/// not compare.
fn restore_modification_times(name: &str, root: &Path) {
    for (path, [year, month, day, hour, minute, second]) in
        hudi_test::zip_modification_wall_clock_times(&fixture_zip(name))
    {
        let local = chrono::NaiveDate::from_ymd_opt(year as i32, month, day)
            .and_then(|date| date.and_hms_opt(hour, minute, second))
            .and_then(|time| time.and_local_timezone(chrono::Local).earliest())
            .unwrap_or_else(|| panic!("{path:?} has no local time"));
        let file = root.join(&path);
        std::fs::File::options()
            .write(true)
            .open(&file)
            .and_then(|f| f.set_modified(local.into()))
            .unwrap_or_else(|e| panic!("set modification time of {file:?}: {e}"));
    }
}

/// For each Java plan of the fixture, newest first: remove it (and any
/// later one) from the timeline, plan with this crate at the same instant,
/// and compare. Earlier plans stay pending, so their file groups must be
/// excluded as Java excluded them.
///
/// Java's cap on the number of groups has no option here, so it is applied to
/// the plan.
async fn assert_plans_match_java(name: &str, limits: Option<(i64, u64, usize)>) {
    let fresh = hudi_test::extract_test_table_fresh(&fixture_zip(name));
    let root = fresh.as_path();
    restore_modification_times(name, root);
    let table_path = root.join(name);
    let plans = java_plans(&table_path);
    for (timestamp, path, java_plan) in plans.into_iter().rev() {
        std::fs::remove_file(&path).unwrap();
        let mut table = Table::new(table_path.to_str().unwrap()).await.unwrap();
        let snapshot = ClusteringSnapshot::from_table(&mut table, &timestamp)
            .await
            .unwrap();
        let mut options = ClusteringOptions::default();
        let mut max_group_bytes = MAX_GROUP_BYTES;
        let mut max_num_groups = usize::MAX;
        if let Some((group_bytes, target_file_bytes, max_groups)) = limits {
            max_num_groups = max_groups;
            options.target_file_bytes = target_file_bytes;
            max_group_bytes = group_bytes;
        }
        let mut ours = build_clustering_plan(&snapshot, &options, max_group_bytes)
            .unwrap()
            .unwrap_or_else(|| panic!("{name}: no plan where Java scheduled {timestamp}"));
        // Java's cap on the number of groups, which has no option here: the
        // groups past it are left out and their partitions recorded.
        let groups = ours.input_groups.as_mut().unwrap();
        let left_out = groups.split_off(groups.len().min(max_num_groups));
        let missing = ours.missing_schedule_partitions.as_mut().unwrap();
        missing.extend(left_out.iter().map(|group| {
            let slices = group.slices.as_ref().unwrap();
            slices[0].partition_path.clone().unwrap()
        }));
        missing.sort();
        missing.dedup();

        let base_path = snapshot.base_path.trim_end_matches('/');
        for (_, slice) in ours
            .input_groups
            .iter()
            .flatten()
            .flat_map(|group| group.slices.iter().flatten().map(move |s| (group, s)))
        {
            let data = slice.data_file_path.as_deref().unwrap_or_default();
            assert!(data.is_empty() || data.starts_with(base_path), "{data}");
        }
        // The plan survives the Java schema.
        let bytes = ours.to_requested_avro_bytes().unwrap();
        assert_eq!(
            ClusteringPlan::from_requested_avro_bytes(&bytes)
                .unwrap()
                .as_ref(),
            Some(&ours)
        );
        assert_eq!(
            normalized(ours, name),
            normalized(java_plan, name),
            "{name}: plan at {timestamp} differs from Java's"
        );
    }
}

macro_rules! java_parity_tests {
    ($($test:ident => $fixture:literal, $options:expr;)*) => {
        $(
            #[tokio::test]
            async fn $test() {
                assert_plans_match_java($fixture, $options).await;
            }
        )*
    };
}

java_parity_tests! {
    test_build_clustering_plan_v6_cow_matches_java => "v6_cow", None;
    test_build_clustering_plan_v8_cow_matches_java => "v8_cow", None;
    test_build_clustering_plan_v9_cow_matches_java => "v9_cow", None;
    test_build_clustering_plan_v6_cow_nonpart_matches_java => "v6_cow_nonpart", None;
    test_build_clustering_plan_v8_cow_nonpart_matches_java => "v8_cow_nonpart", None;
    test_build_clustering_plan_v9_cow_nonpart_matches_java => "v9_cow_nonpart", None;
    test_build_clustering_plan_v6_cow_limits_matches_java => "v6_cow_limits", LIMITS;
    test_build_clustering_plan_v8_cow_limits_matches_java => "v8_cow_limits", LIMITS;
    test_build_clustering_plan_v9_cow_limits_matches_java => "v9_cow_limits", LIMITS;
    test_build_clustering_plan_v6_mor_matches_java => "v6_mor", None;
    test_build_clustering_plan_v8_mor_matches_java => "v8_mor", None;
    test_build_clustering_plan_v9_mor_matches_java => "v9_mor", None;
    test_build_clustering_plan_v6_mor_pending_compaction_matches_java => "v6_mor_pending_compaction", None;
    test_build_clustering_plan_v8_mor_pending_compaction_matches_java => "v8_mor_pending_compaction", None;
    test_build_clustering_plan_v9_mor_pending_compaction_matches_java => "v9_mor_pending_compaction", None;
    test_build_clustering_plan_v6_cow_incremental_matches_java => "v6_cow_incremental", LIMITS;
    test_build_clustering_plan_v8_cow_incremental_matches_java => "v8_cow_incremental", LIMITS;
    test_build_clustering_plan_v9_cow_incremental_matches_java => "v9_cow_incremental", LIMITS;
}

/// `Table::schedule_clustering` stores what Java's `ClusteringPlanActionExecutor`
/// stores for the fixture's newest plan: the same plan, in a
/// `.clustering.requested` file whose requested metadata says `CLUSTER`, with
/// empty extra metadata, and nothing else on the timeline.
async fn assert_scheduled_plan_matches_java(name: &str) {
    let fresh = hudi_test::extract_test_table_fresh(&fixture_zip(name));
    let table_path = fresh.as_path().join(name);
    let (_, path, java_plan) = java_plans(&table_path).pop().unwrap();
    let java_bytes = std::fs::read(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let timeline = table_path.join(".hoodie/timeline");
    let before: HashSet<_> = std::fs::read_dir(&timeline)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    let mut table = Table::new(table_path.to_str().unwrap()).await.unwrap();
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let added: Vec<_> = std::fs::read_dir(&timeline)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|file| !before.contains(std::ffi::OsStr::new(file)))
        .collect();
    assert_eq!(added, [format!("{instant}.clustering.requested")], "{name}");
    let ours = HoodieRequestedReplaceMetadata::from_avro_bytes(
        &std::fs::read(timeline.join(&added[0])).unwrap(),
    )
    .unwrap();
    let java = HoodieRequestedReplaceMetadata::from_avro_bytes(&java_bytes).unwrap();
    assert_eq!(ours.operation_type, java.operation_type, "{name}");
    assert_eq!(ours.extra_metadata, java.extra_metadata, "{name}");
    assert_eq!(ours.version, java.version, "{name}");
    assert_eq!(
        normalized(ours.clustering_plan.unwrap(), name),
        normalized(java_plan, name),
        "{name}"
    );
    assert!(
        !table_path
            .join(crate::write::heartbeat::heartbeat_path(&instant))
            .exists(),
        "{name}: a requested clustering keeps no heartbeat"
    );
}

#[tokio::test]
async fn test_schedule_clustering_matches_java_v8_cow() {
    assert_scheduled_plan_matches_java("v8_cow").await;
}

#[tokio::test]
async fn test_schedule_clustering_matches_java_v9_mor() {
    assert_scheduled_plan_matches_java("v9_mor").await;
}

/// Table version 6 is refused before anything is written.
#[tokio::test]
async fn test_schedule_clustering_refuses_table_version_6() {
    let fresh = hudi_test::extract_test_table_fresh(&fixture_zip("v6_cow"));
    let table_path = fresh.as_path().join("v6_cow");
    let names = |dir: &Path| -> HashSet<_> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect()
    };
    let before = names(&table_path.join(".hoodie"));
    let mut table = Table::new(table_path.to_str().unwrap()).await.unwrap();
    let error = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(error, CoreError::Unsupported(_)), "{error}");
    assert_eq!(names(&table_path.join(".hoodie")), before);
}

// ---------------------------------------------------------------------------
// The strategy's rules on hand-built snapshots
// ---------------------------------------------------------------------------

fn slice(
    partition: &str,
    file_id: &str,
    base_size: Option<u64>,
    logs: &[(&str, u64)],
) -> FileSlice {
    let mut slice = match base_size {
        Some(size) => {
            let name = format!("{file_id}_0-1-1_20260101000000000.parquet");
            let mut base = BaseFile::from_str(&name).unwrap();
            base.file_metadata = Some(FileMetadata::new(name, size));
            FileSlice::new(base, partition.to_string())
        }
        None => FileSlice::new_log_only(
            file_id.to_string(),
            "20260101000000000".to_string(),
            partition.to_string(),
        ),
    };
    for (instant, size) in logs {
        let name = format!(".{file_id}_{instant}.log.1_0-1-1");
        let mut log = LogFile::from_str(&name).unwrap();
        log.file_metadata = Some(FileMetadata::new(name, *size));
        slice.log_files.insert(log);
    }
    slice
}

fn snapshot(slices: Vec<FileSlice>, partitions: &[&str]) -> ClusteringSnapshot {
    ClusteringSnapshot {
        base_path: "file:///t/".to_string(),
        file_slices: slices,
        window_partitions: partitions.iter().map(|p| p.to_string()).collect(),
        excluded_file_groups: HashSet::new(),
    }
}

fn plan(
    snapshot: &ClusteringSnapshot,
    options: &ClusteringOptions,
    max_group_bytes: i64,
) -> Option<ClusteringPlan> {
    build_clustering_plan(snapshot, options, max_group_bytes).unwrap()
}

fn missing(plan: &ClusteringPlan) -> Vec<&str> {
    plan.missing_schedule_partitions
        .iter()
        .flatten()
        .map(String::as_str)
        .collect()
}

fn group_file_ids(plan: &ClusteringPlan) -> Vec<Vec<String>> {
    plan.input_groups
        .iter()
        .flatten()
        .map(|group| group.file_group_ids().map(|(_, id)| id).collect())
        .collect()
}

#[test]
fn test_build_clustering_plan_packs_by_size_descending_into_groups() {
    let options = ClusteringOptions {
        target_file_bytes: 40,
        ..Default::default()
    };
    let plan = plan(
        &snapshot(
            vec![
                slice("p", "a", Some(30), &[]),
                slice("p", "b", Some(60), &[]),
                slice("p", "c", Some(50), &[]),
                slice("p", "d", Some(10), &[]),
            ],
            &["p"],
        ),
        &options,
        100,
    )
    .unwrap();
    // 60 + 50 > 100 starts a second group; 50 + 30 + 10 fits.
    assert_eq!(group_file_ids(&plan), vec![vec!["b"], vec!["c", "a", "d"]]);
    let outputs: Vec<_> = plan
        .input_groups
        .iter()
        .flatten()
        .map(|group| group.num_output_file_groups)
        .collect();
    assert_eq!(outputs, vec![Some(2), Some(3)]);
    assert_eq!(plan.missing_schedule_partitions, Some(vec![]));
    let slice_info = &plan.input_groups.as_ref().unwrap()[0]
        .slices
        .as_ref()
        .unwrap()[0];
    assert_eq!(
        slice_info.data_file_path.as_deref(),
        Some("file:///t/p/b_0-1-1_20260101000000000.parquet")
    );
}

#[test]
fn test_build_clustering_plan_skips_large_and_excluded_file_groups() {
    let options = ClusteringOptions {
        small_file_bytes: 100,
        ..Default::default()
    };
    let mut snap = snapshot(
        vec![
            slice("p", "big", Some(100), &[]),
            slice("p", "pending", Some(5), &[]),
            slice("p", "small", Some(5), &[]),
            slice("q", "other", Some(5), &[]),
        ],
        &["p", "q"],
    );
    snap.excluded_file_groups
        .insert(("p".to_string(), "pending".to_string()));
    let planned = plan(&snap, &options, MAX_GROUP_BYTES).unwrap();
    assert_eq!(group_file_ids(&planned), vec![vec!["small"], vec!["other"]]);

    snap.window_partitions = vec!["q".to_string()];
    let planned = plan(&snap, &options, MAX_GROUP_BYTES).unwrap();
    assert_eq!(group_file_ids(&planned), vec![vec!["other"]]);

    snap.window_partitions.clear();
    assert_eq!(plan(&snap, &options, MAX_GROUP_BYTES), None);
}

/// A slice without a base file counts as a full parquet file when packing
/// and as a full write in the metrics, and lists its logs newest first.
#[test]
fn test_build_clustering_plan_counts_a_log_only_slice_as_a_full_file() {
    let plan = plan(
        &snapshot(
            vec![
                slice(
                    "",
                    "base",
                    Some(2 * MIB as u64),
                    &[("20260101000000001", 100)],
                ),
                slice(
                    "",
                    "logs",
                    None,
                    &[("20260101000000002", MIB as u64), ("20260101000000003", 7)],
                ),
            ],
            &[""],
        ),
        &ClusteringOptions::default(),
        121 * MIB,
    )
    .unwrap();
    // The log-only slice sorts first at 120 MiB; 120 + 2 > 121 splits them.
    assert_eq!(group_file_ids(&plan), vec![vec!["logs"], vec!["base"]]);
    let first = &plan.input_groups.as_ref().unwrap()[0];
    let info = &first.slices.as_ref().unwrap()[0];
    assert_eq!(info.data_file_path.as_deref(), Some(""));
    assert_eq!(
        info.delta_file_paths.clone().unwrap(),
        vec![
            "file:///t/.logs_20260101000000003.log.1_0-1-1".to_string(),
            "file:///t/.logs_20260101000000002.log.1_0-1-1".to_string(),
        ]
    );
    let metrics = first.metrics.as_ref().unwrap();
    assert_eq!(metrics["TOTAL_LOG_FILES"], 2.0);
    assert_eq!(metrics["TOTAL_LOG_FILES_SIZE"], (MIB + 7) as f64);
    assert_eq!(metrics["TOTAL_IO_READ_MB"], 1.0);
    assert_eq!(metrics["TOTAL_IO_WRITE_MB"], 120.0);
    assert_eq!(metrics["TOTAL_IO_MB"], 121.0);
}

/// The size limit takes the groups that fit, and leaves the partitions of the
/// others for the next clustering.
#[test]
fn test_build_clustering_plan_takes_the_groups_that_fit_the_size_limit() {
    let snap = snapshot(
        vec![
            slice("a", "a1", Some(4), &[]),
            slice("a", "a2", Some(2), &[]),
            // Its logs count: this group reads 24 bytes.
            slice("b", "b1", Some(3), &[("20260101000000001", 20)]),
            slice("b", "b2", Some(1), &[]),
            slice("c", "c1", Some(5), &[]),
            slice("c", "c2", Some(3), &[]),
        ],
        &["c", "b", "a"],
    );
    let limited = |limit: Option<u64>| {
        let options = ClusteringOptions {
            max_input_bytes: limit,
            ..Default::default()
        };
        build_clustering_plan(&snap, &options, MAX_GROUP_BYTES)
    };
    let (a, b, c) = (vec!["a1", "a2"], vec!["b1", "b2"], vec!["c1", "c2"]);
    for limit in [None, Some(38)] {
        let all = limited(limit).unwrap().unwrap();
        assert_eq!(group_file_ids(&all), [a.clone(), b.clone(), c.clone()]);
        assert_eq!(missing(&all), [""; 0]);
    }
    let some = limited(Some(37)).unwrap().unwrap();
    assert_eq!(group_file_ids(&some), [a.clone(), b]);
    assert_eq!(missing(&some), ["c"]);
    // A group over the limit does not hold back the ones after it.
    let small = limited(Some(14)).unwrap().unwrap();
    assert_eq!(group_file_ids(&small), [a, c]);
    assert_eq!(missing(&small), ["b"]);
    let error = limited(Some(2)).unwrap_err();
    assert!(
        matches!(&error, CoreError::InvalidValue(m) if m.contains("max_input_bytes 2,")),
        "{error}"
    );
}

/// Under a limit that leaves groups out, a group whose rewrite would not leave
/// fewer files is left out too, so calling again gets to the rest. Sorting it
/// is a gain, and so is merging its logs.
#[test]
fn test_build_clustering_plan_under_a_limit_skips_groups_that_keep_their_files() {
    let snap = snapshot(
        vec![
            slice("a", "alone", Some(5), &[]),
            slice("b", "b1", Some(4), &[]),
            slice("b", "b2", Some(2), &[]),
        ],
        &["a", "b"],
    );
    let mut options = ClusteringOptions {
        max_input_bytes: Some(10),
        ..Default::default()
    };
    let planned = plan(&snap, &options, MAX_GROUP_BYTES).unwrap();
    assert_eq!(group_file_ids(&planned), [["b1", "b2"]]);
    assert_eq!(missing(&planned), ["a"]);

    options.sort_columns = vec!["ts".to_string()];
    let planned = plan(&snap, &options, MAX_GROUP_BYTES).unwrap();
    assert_eq!(group_file_ids(&planned), [["alone"]]);
    assert_eq!(missing(&planned), ["b"]);

    // Everything fits: planned as Java plans it.
    options.sort_columns.clear();
    options.max_input_bytes = Some(11);
    let planned = plan(&snap, &options, MAX_GROUP_BYTES).unwrap();
    assert_eq!(group_file_ids(&planned), [vec!["alone"], vec!["b1", "b2"]]);

    let reduces = |slices: &[FileSlice], num_outputs: i32| {
        PackedGroup {
            partition: "p",
            slices: slices.iter().collect(),
            num_outputs,
        }
        .reduces_files()
    };
    let plain = |id: &str| slice("p", id, Some(5), &[]);
    let logged = slice("p", "f", Some(5), &[("20260101000000001", 1)]);
    assert!(!reduces(&[plain("a")], 1));
    assert!(!reduces(&[plain("a"), plain("b")], 2));
    assert!(reduces(&[plain("a"), plain("b")], 1));
    assert!(reduces(&[logged], 1));
}

/// With one plain small file in every partition there is nothing to merge, so
/// a limit they exceed plans nothing rather than failing.
#[test]
fn test_build_clustering_plan_over_the_limit_with_nothing_to_merge_is_none() {
    let snap = snapshot(
        vec![
            slice("a", "a1", Some(5), &[]),
            slice("b", "b1", Some(5), &[]),
        ],
        &["a", "b"],
    );
    let mut options = ClusteringOptions {
        max_input_bytes: Some(9),
        ..Default::default()
    };
    assert_eq!(plan(&snap, &options, MAX_GROUP_BYTES), None);

    // Sorting is a gain, and one of the two fits.
    options.sort_columns = vec!["ts".to_string()];
    let planned = plan(&snap, &options, MAX_GROUP_BYTES).unwrap();
    assert_eq!(group_file_ids(&planned), [["a1"]]);
    assert_eq!(missing(&planned), ["b"]);
}

/// Rewriting what each plan takes and planning again, as calls repeated until
/// there is no plan do, comes to an end: also when the new files are small
/// files themselves, and when logs are most of what is read.
#[test]
fn test_repeated_limited_clusterings_come_to_an_end() {
    const LOG: &str = "20260101000000001";
    let plain = |size: u64| (0..40).map(move |i| slice("p", &format!("f{i}"), Some(size), &[]));
    let logged = (0..10).map(|i| slice("p", &format!("f{i}"), Some(150), &[(LOG, 100)]));
    for (name, slices, target, limit) in [
        (
            "target below small",
            plain(200).collect::<Vec<_>>(),
            128,
            2000,
        ),
        ("target at small", plain(200).collect(), 300, 2000),
        ("small limit", plain(100).collect(), 1000, 250),
        ("logs", logged.collect(), 1000, 1100),
    ] {
        let options = ClusteringOptions {
            small_file_bytes: 300,
            target_file_bytes: target,
            max_input_bytes: Some(limit),
            ..Default::default()
        };
        let mut slices = slices;
        let mut window = vec!["p".to_string()];
        let mut rounds = 0;
        loop {
            let refs: Vec<&str> = window.iter().map(String::as_str).collect();
            let snap = snapshot(slices.clone(), &refs);
            // An error ends the calls too: what is left does not fit.
            let Ok(Some(planned)) = build_clustering_plan(&snap, &options, 2000) else {
                break;
            };
            for group in planned.input_groups.as_deref().unwrap() {
                let ids: HashSet<_> = group.slices.iter().flatten().map(|s| &s.file_id).collect();
                let read = |s: &&FileSlice| ids.contains(&Some(s.file_id().to_string()));
                let bytes: u64 = slices
                    .iter()
                    .filter(read)
                    .filter_map(base_file_size)
                    .sum::<i64>() as u64;
                let outputs = group.num_output_file_groups.unwrap() as u64;
                slices.retain(|s| !read(&s));
                let left = slices.len();
                slices.extend((0..outputs).map(|i| {
                    let id = format!("r{rounds}-{i}-{left}");
                    slice("p", &id, Some(bytes / outputs), &[])
                }));
            }
            window = planned.missing_schedule_partitions.unwrap();
            rounds += 1;
            assert!(rounds < 40, "{name} does not end");
        }
        assert!(slices.iter().all(|slice| !slice.has_log_file()), "{name}");
        // Files that can be merged into fewer have been.
        assert_eq!(rounds > 0, target > 128, "{name}: {rounds} rounds");
    }
}

/// A group is closed before its base and log files pass the size limit, so
/// slices with large logs are taken as far as they fit.
#[test]
fn test_build_clustering_plan_counts_logs_when_packing_under_a_limit() {
    const LOG: &str = "20260101000000001";
    let slices = ["a", "b", "c", "d"].map(|id| slice("p", id, Some(5), &[(LOG, 5)]));
    let mut options = ClusteringOptions {
        max_input_bytes: Some(30),
        ..Default::default()
    };
    let snap = snapshot(slices.to_vec(), &["p"]);
    let planned = plan(&snap, &options, MAX_GROUP_BYTES).unwrap();
    assert_eq!(
        group_file_ids(&planned)
            .iter()
            .map(Vec::len)
            .collect::<Vec<_>>(),
        [3]
    );
    assert_eq!(missing(&planned), ["p"]);
    // Everything fits: one group, as Java packs it.
    options.max_input_bytes = Some(40);
    let planned = plan(&snap, &options, MAX_GROUP_BYTES).unwrap();
    assert_eq!(
        group_file_ids(&planned)
            .iter()
            .map(Vec::len)
            .collect::<Vec<_>>(),
        [4]
    );
}

/// Groups are packed no larger than the size limit, so a limit below the
/// group size still clusters.
#[test]
fn test_build_clustering_plan_packs_groups_within_the_size_limit() {
    let slices = ["a", "b", "c", "d"].map(|id| slice("p", id, Some(5), &[]));
    let options = ClusteringOptions {
        max_input_bytes: Some(10),
        ..Default::default()
    };
    let planned = plan(&snapshot(slices.to_vec(), &["p"]), &options, 100).unwrap();
    let groups = group_file_ids(&planned);
    assert_eq!(groups.iter().map(Vec::len).collect::<Vec<_>>(), [2]);
    assert_eq!(missing(&planned), ["p"]);
}

#[test]
fn test_build_clustering_plan_selected_partitions_leave_the_rest_of_the_window() {
    let mut options = ClusteringOptions {
        partitions: Some(vec!["b".to_string(), "b".to_string()]),
        sort_columns: vec!["rider".to_string(), "ts".to_string()],
        ..Default::default()
    };
    let snap = snapshot(
        vec![
            slice("a", "a1", Some(5), &[]),
            slice("b", "b1", Some(5), &[]),
        ],
        &["a", "b"],
    );
    let planned = plan(&snap, &options, MAX_GROUP_BYTES).unwrap();
    assert_eq!(group_file_ids(&planned), vec![vec!["b1"]]);
    assert_eq!(missing(&planned), ["a"]);
    let strategy = planned.strategy.unwrap();
    assert_eq!(
        strategy.strategy_class_name.as_deref(),
        Some(EXECUTION_STRATEGY)
    );
    assert_eq!(
        strategy.strategy_params,
        Some(BTreeMap::from([(
            SORT_COLUMNS.to_string(),
            "rider,ts".to_string()
        )]))
    );
    options.partitions = Some(Vec::new());
    assert_eq!(plan(&snap, &options, MAX_GROUP_BYTES), None);
}

#[test]
fn test_build_clustering_plan_refuses_options_no_plan_can_carry() {
    let snap = snapshot(vec![slice("p", "a", Some(5), &[])], &["p"]);
    let sorted_by = |column: &str| ClusteringOptions {
        sort_columns: vec!["ts".to_string(), column.to_string()],
        ..Default::default()
    };
    let no_target = ClusteringOptions {
        target_file_bytes: 0,
        ..Default::default()
    };
    for options in [sorted_by("a,b"), sorted_by(" "), sorted_by(""), no_target] {
        let refused = build_clustering_plan(&snap, &options, MAX_GROUP_BYTES);
        assert!(
            matches!(refused, Err(CoreError::InvalidValue(_))),
            "{options:?}"
        );
    }
    // Sizes past what the plan counts in are as good as unbounded.
    let huge = ClusteringOptions {
        small_file_bytes: u64::MAX,
        target_file_bytes: u64::MAX,
        max_input_bytes: Some(u64::MAX),
        ..Default::default()
    };
    assert!(plan(&snap, &huge, MAX_GROUP_BYTES).is_some());
}

#[test]
fn test_unread_configs_names_the_clustering_configs_of_other_engines() {
    let keys = [
        "hoodie.table.name",
        "hoodie.table.services.incremental.enabled",
        "hoodie.layout.optimize.strategy",
        "hoodie.datasource.clustering.inline.enable",
        "hoodie.compact.inline",
        "hoodie.clustering.plan.strategy.sort.columns",
    ];
    assert_eq!(
        unread_configs(keys.into_iter()),
        [keys[5], keys[3], keys[2], keys[1]]
    );
}

/// Refused whatever else is set, and nothing else about the index is.
#[tokio::test]
async fn test_plan_clustering_refuses_a_consistent_hashing_index() {
    let fresh = hudi_test::extract_test_table_fresh(&fixture_zip("v9_cow"));
    let path = fresh.as_path().join("v9_cow");
    for (engine, refused) in [("consistent_hashing", true), ("SIMPLE", false)] {
        let options = [
            ("hoodie.index.type", "bucket"),
            ("hoodie.index.bucket.engine", engine),
        ];
        let mut table = Table::new_with_options(path.to_str().unwrap(), options)
            .await
            .unwrap();
        let planned = table.plan_clustering(&ClusteringOptions::default()).await;
        assert_eq!(
            matches!(planned, Err(CoreError::Unsupported(_))),
            refused,
            "{planned:?}"
        );
    }
}

/// Java 17's `HashSet` order for these ids, printed by running
/// `buildFileGroups`' collection steps on them.
#[test]
fn test_java_file_group_order_matches_java_hash_set_order() {
    let base_ids = [
        "00000000-0000-4000-8000-000000000000-0",
        "9e3779b1-0007-4001-8000-00000000001f-0",
        "3c6ef362-000e-4002-8000-00000000003e-0",
        "daa66d13-0015-4003-8000-00000000005d-0",
        "78dde6c4-001c-4004-8000-00000000007c-0",
        "17156075-0023-4005-8000-00000000009b-0",
        "b54cda26-002a-4006-8000-0000000000ba-0",
        "538453d7-0031-4007-8000-0000000000d9-0",
        "f1bbcd88-0038-4008-8000-0000000000f8-0",
        "8ff34739-003f-4009-8000-000000000117-0",
        "2e2ac0ea-0046-400a-8000-000000000136-0",
        "cc623a9b-004d-400b-8000-000000000155-0",
        "6a99b44c-0054-400c-8000-000000000174-0",
        "08d12dfd-005b-400d-8000-000000000193-0",
        "a708a7ae-0062-400e-8000-0000000001b2-0",
        "4540215f-0069-400f-8000-0000000001d1-0",
        "e3779b10-0070-4010-8000-0000000001f0-0",
        "81af14c1-0077-4011-8000-00000000020f-0",
        "1fe68e72-007e-4012-8000-00000000022e-0",
        "be1e0823-0085-4013-8000-00000000024d-0",
        "5c5581d4-008c-4014-8000-00000000026c-0",
        "fa8cfb85-0093-4015-8000-00000000028b-0",
        "98c47536-009a-4016-8000-0000000002aa-0",
        "36fbeee7-00a1-4017-8000-0000000002c9-0",
        "d5336898-00a8-4018-8000-0000000002e8-0",
        "736ae249-00af-4019-8000-000000000307-0",
        "11a25bfa-00b6-401a-8000-000000000326-0",
        "afd9d5ab-00bd-401b-8000-000000000345-0",
        "4e114f5c-00c4-401c-8000-000000000364-0",
        "ec48c90d-00cb-401d-8000-000000000383-0",
    ];
    let log_ids = [
        "00000000-0000-4000-9000-000000000000-0",
        "00009e37-000d-4001-9000-000000000011-0",
        "00013c6e-001a-4002-9000-000000000022-0",
        "0001daa5-0027-4003-9000-000000000033-0",
        "000278dc-0034-4004-9000-000000000044-0",
        "00031713-0041-4005-9000-000000000055-0",
        "0003b54a-004e-4006-9000-000000000066-0",
        "00045381-005b-4007-9000-000000000077-0",
        "0004f1b8-0068-4008-9000-000000000088-0",
        "00058fef-0075-4009-9000-000000000099-0",
        "00000000-0000-4000-8000-000000000000-0",
        "9e3779b1-0007-4001-8000-00000000001f-0",
        "3c6ef362-000e-4002-8000-00000000003e-0",
        "daa66d13-0015-4003-8000-00000000005d-0",
        "78dde6c4-001c-4004-8000-00000000007c-0",
    ];
    let java = [
        "2e2ac0ea-0046-400a-8000-000000000136-0",
        "4540215f-0069-400f-8000-0000000001d1-0",
        "0001daa5-0027-4003-9000-000000000033-0",
        "ec48c90d-00cb-401d-8000-000000000383-0",
        "cc623a9b-004d-400b-8000-000000000155-0",
        "00058fef-0075-4009-9000-000000000099-0",
        "736ae249-00af-4019-8000-000000000307-0",
        "e3779b10-0070-4010-8000-0000000001f0-0",
        "00031713-0041-4005-9000-000000000055-0",
        "1fe68e72-007e-4012-8000-00000000022e-0",
        "78dde6c4-001c-4004-8000-00000000007c-0",
        "17156075-0023-4005-8000-00000000009b-0",
        "00009e37-000d-4001-9000-000000000011-0",
        "00000000-0000-4000-8000-000000000000-0",
        "6a99b44c-0054-400c-8000-000000000174-0",
        "98c47536-009a-4016-8000-0000000002aa-0",
        "000278dc-0034-4004-9000-000000000044-0",
        "11a25bfa-00b6-401a-8000-000000000326-0",
        "08d12dfd-005b-400d-8000-000000000193-0",
        "0003b54a-004e-4006-9000-000000000066-0",
        "b54cda26-002a-4006-8000-0000000000ba-0",
        "36fbeee7-00a1-4017-8000-0000000002c9-0",
        "81af14c1-0077-4011-8000-00000000020f-0",
        "8ff34739-003f-4009-8000-000000000117-0",
        "00013c6e-001a-4002-9000-000000000022-0",
        "4e114f5c-00c4-401c-8000-000000000364-0",
        "0004f1b8-0068-4008-9000-000000000088-0",
        "f1bbcd88-0038-4008-8000-0000000000f8-0",
        "afd9d5ab-00bd-401b-8000-000000000345-0",
        "fa8cfb85-0093-4015-8000-00000000028b-0",
        "9e3779b1-0007-4001-8000-00000000001f-0",
        "d5336898-00a8-4018-8000-0000000002e8-0",
        "00000000-0000-4000-9000-000000000000-0",
        "daa66d13-0015-4003-8000-00000000005d-0",
        "538453d7-0031-4007-8000-0000000000d9-0",
        "00045381-005b-4007-9000-000000000077-0",
        "a708a7ae-0062-400e-8000-0000000001b2-0",
        "3c6ef362-000e-4002-8000-00000000003e-0",
        "5c5581d4-008c-4014-8000-00000000026c-0",
        "be1e0823-0085-4013-8000-00000000024d-0",
    ];
    assert_eq!(java_file_group_order(&base_ids, &log_ids), java);
}

/// The same at 13 base files: `groupingBy`'s `computeIfAbsent` leaves its
/// table at 16 where `put` would have grown it.
#[test]
fn test_java_file_group_order_matches_java_at_the_resize_threshold() {
    let base_ids = [
        "00000000-0000-4000-8000-000000000000-0",
        "9e3779b1-0007-4001-8000-00000000001f-0",
        "3c6ef362-000e-4002-8000-00000000003e-0",
        "daa66d13-0015-4003-8000-00000000005d-0",
        "78dde6c4-001c-4004-8000-00000000007c-0",
        "17156075-0023-4005-8000-00000000009b-0",
        "b54cda26-002a-4006-8000-0000000000ba-0",
        "538453d7-0031-4007-8000-0000000000d9-0",
        "f1bbcd88-0038-4008-8000-0000000000f8-0",
        "8ff34739-003f-4009-8000-000000000117-0",
        "2e2ac0ea-0046-400a-8000-000000000136-0",
        "cc623a9b-004d-400b-8000-000000000155-0",
        "6a99b44c-0054-400c-8000-000000000174-0",
    ];
    let log_ids = [
        "00000000-0000-4000-9000-000000000000-0",
        "00009e37-000d-4001-9000-000000000011-0",
        "00013c6e-001a-4002-9000-000000000022-0",
        "00000000-0000-4000-8000-000000000000-0",
        "9e3779b1-0007-4001-8000-00000000001f-0",
        "3c6ef362-000e-4002-8000-00000000003e-0",
        "daa66d13-0015-4003-8000-00000000005d-0",
        "78dde6c4-001c-4004-8000-00000000007c-0",
    ];
    let java = [
        "2e2ac0ea-0046-400a-8000-000000000136-0",
        "b54cda26-002a-4006-8000-0000000000ba-0",
        "8ff34739-003f-4009-8000-000000000117-0",
        "00013c6e-001a-4002-9000-000000000022-0",
        "f1bbcd88-0038-4008-8000-0000000000f8-0",
        "cc623a9b-004d-400b-8000-000000000155-0",
        "9e3779b1-0007-4001-8000-00000000001f-0",
        "78dde6c4-001c-4004-8000-00000000007c-0",
        "17156075-0023-4005-8000-00000000009b-0",
        "00009e37-000d-4001-9000-000000000011-0",
        "00000000-0000-4000-9000-000000000000-0",
        "00000000-0000-4000-8000-000000000000-0",
        "daa66d13-0015-4003-8000-00000000005d-0",
        "6a99b44c-0054-400c-8000-000000000174-0",
        "538453d7-0031-4007-8000-0000000000d9-0",
        "3c6ef362-000e-4002-8000-00000000003e-0",
    ];
    assert_eq!(java_file_group_order(&base_ids, &log_ids), java);
}

#[test]
fn test_build_clustering_plan_keeps_java_order_for_equal_keys() {
    let ids = ["fg-a-0", "fg-b-0", "fg-c-0", "fg-d-0", "fg-e-0"];
    let slices = ids.iter().map(|id| slice("p", id, Some(5), &[])).collect();
    let options = ClusteringOptions::default();
    let plan = plan(&snapshot(slices, &["p"]), &options, MAX_GROUP_BYTES).unwrap();
    let java: Vec<String> = java_file_group_order(&ids, &[])
        .into_iter()
        .map(str::to_string)
        .collect();
    let sorted: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
    assert_ne!(java, sorted, "the ids should hash out of file id order");
    assert_eq!(group_file_ids(&plan), vec![java]);
}

/// A handle opened before another writer replaced a base file plans the files
/// that are there now, and names them by their literal path when it was opened
/// by a percent-encoded URL.
#[tokio::test]
async fn test_plan_clustering_reads_the_table_as_it_is_now() {
    use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    let row = |ts: i64| {
        RecordBatch::try_from_iter([
            ("id", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
            ("ts", Arc::new(Int64Array::from(vec![ts])) as ArrayRef),
        ])
        .unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("my lake/t");
    std::fs::create_dir_all(&path).unwrap();
    let url = url::Url::from_directory_path(&path).unwrap();
    assert!(url.as_str().contains("my%20lake"));
    let mut table = Table::create(url.as_str())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    table.upsert([row(1)]).await.unwrap();
    let mut stale = Table::new(url.as_str()).await.unwrap();
    table.upsert([row(2)]).await.unwrap();

    let options = ClusteringOptions {
        sort_columns: vec!["ts".to_string()],
        ..Default::default()
    };
    let plan = stale.plan_clustering(&options).await.unwrap().unwrap();
    let groups = plan.input_groups.unwrap();
    let planned = groups[0].slices.as_ref().unwrap()[0]
        .data_file_path
        .clone()
        .unwrap();
    let file = Path::new(planned.strip_prefix("file://").unwrap());
    assert_eq!(file.parent().unwrap(), path);
    let latest = table.get_file_slices(&ReadOptions::new()).await.unwrap();
    assert_eq!(
        file.file_name().unwrap().to_str().unwrap(),
        latest[0].base_file.as_ref().unwrap().file_name()
    );
    assert!(file.exists());
}
