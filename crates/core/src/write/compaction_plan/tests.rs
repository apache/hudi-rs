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

use std::str::FromStr;

use super::*;
use crate::file_group::base_file::BaseFile;
use crate::storage::file_metadata::FileMetadata;

const MB: u64 = 1024 * 1024;

/// `20260101000000` plus `seconds`, as a 17-digit instant time.
fn t(seconds: u32) -> String {
    let base = NaiveDateTime::parse_from_str("20260101000000", "%Y%m%d%H%M%S").unwrap();
    (base + chrono::Duration::seconds(seconds.into()))
        .format("%Y%m%d%H%M%S000")
        .to_string()
}

fn completed(requested: u32, completed: u32, action: &str) -> SnapshotInstant {
    SnapshotInstant {
        requested_time: t(requested),
        action: action.to_string(),
        completed: true,
        completion_time: Some(t(completed)),
    }
}

fn pending(requested: u32, action: &str) -> SnapshotInstant {
    SnapshotInstant {
        requested_time: t(requested),
        action: action.to_string(),
        completed: false,
        completion_time: None,
    }
}

/// Completed delta commits requested ten seconds apart, each completing a
/// second later.
fn delta_commits(range: std::ops::Range<u32>) -> Vec<SnapshotInstant> {
    range
        .map(|i| completed(i * 10, i * 10 + 1, "deltacommit"))
        .collect()
}

fn log(file_id: &str, instant: &str, version: u32, size: u64) -> LogFile {
    let mut log = LogFile::from_str(&format!(".{file_id}_{instant}.log.{version}_0-1-1")).unwrap();
    log.file_metadata = Some(FileMetadata::new(log.file_name(), size));
    log.completion_time = Some(instant.to_string());
    log
}

/// A slice with a base file of `base_size` bytes written at `t(0)`, or no
/// base file when `None`, and logs of the given sizes written at `t(1)`,
/// `t(2)`, ...
fn slice(partition: &str, file_id: &str, base_size: Option<u64>, logs: &[u64]) -> FileSlice {
    let mut slice = match base_size {
        Some(size) => {
            let mut base =
                BaseFile::from_str(&format!("{file_id}_0-1-1_{}.parquet", t(0))).unwrap();
            base.file_metadata = Some(FileMetadata::new(base.file_name(), size));
            FileSlice::new(base, partition.to_string())
        }
        None => FileSlice::new_log_only(file_id.to_string(), t(1), partition.to_string()),
    };
    for (i, size) in logs.iter().enumerate() {
        slice
            .log_files
            .insert(log(file_id, &t(i as u32 + 1), 1, *size));
    }
    slice
}

fn snapshot(instants: Vec<SnapshotInstant>, file_slices: Vec<FileSlice>) -> CompactionSnapshot {
    CompactionSnapshot {
        table_version: 9,
        instants,
        file_slices,
        pending_file_groups: HashSet::new(),
        incremental: Some(IncrementalInputs::default()),
    }
}

fn config(options: &[(&str, &str)]) -> CompactionScheduleConfig {
    let options = options
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    CompactionScheduleConfig::from_options(&options).unwrap()
}

fn plan(
    snapshot: &CompactionSnapshot,
    instant: &str,
    config: &CompactionScheduleConfig,
) -> Option<CompactionPlan> {
    plan_compaction(snapshot, instant, config, None).unwrap()
}

fn file_ids(plan: &CompactionPlan) -> Vec<String> {
    plan.operations
        .iter()
        .flatten()
        .map(|op| op.file_id.clone().unwrap())
        .collect()
}

fn two_groups() -> Vec<FileSlice> {
    vec![
        slice("p1", "f1", Some(10), &[100]),
        slice("p2", "f2", Some(10), &[300, 200]),
    ]
}

#[test]
fn test_plan_compaction_waits_for_the_delta_commit_threshold() {
    let config = CompactionScheduleConfig::default();
    let four = snapshot(delta_commits(1..5), two_groups());
    assert_eq!(plan(&four, &t(1000), &config), None);
    let five = snapshot(delta_commits(1..6), two_groups());
    let plan = plan(&five, &t(1000), &config).unwrap();
    // Largest log total first.
    assert_eq!(file_ids(&plan), ["f2", "f1"]);
    assert_eq!(plan.version, Some(2));
    assert_eq!(plan.strategy, None);
    assert_eq!(plan.preserve_hoodie_metadata, Some(false));
    assert_eq!(plan.extra_metadata, Some(HashMap::new()));
    assert_eq!(plan.missing_schedule_partitions, Some(Vec::new()));
}

#[test]
fn test_plan_compaction_counts_delta_commits_completed_after_the_last_compaction_was_requested() {
    let config = config(&[("hoodie.compact.inline.max.delta.commits", "2")]);
    // Compaction requested at 100, completed at 110. The delta commit
    // requested at 95 completed at 105, after the compaction was requested,
    // so it counts with the one requested at 120.
    let mut instants = vec![
        completed(10, 11, "deltacommit"),
        completed(95, 105, "deltacommit"),
        completed(100, 110, "commit"),
        completed(120, 121, "deltacommit"),
    ];
    instants.sort_by(|a, b| a.requested_time.cmp(&b.requested_time));
    let mut snap = snapshot(instants, two_groups());
    snap.incremental = None;
    assert!(plan(&snap, &t(1000), &config).is_some());
    // A delta commit that completed before the compaction was requested does not count.
    snap.instants.remove(1);
    assert_eq!(plan(&snap, &t(1000), &config), None);
}

#[test]
fn test_plan_compaction_counts_requests_after_a_pending_compaction() {
    let config = config(&[
        (
            "hoodie.compact.inline.trigger.strategy",
            "NUM_COMMITS_AFTER_LAST_REQUEST",
        ),
        ("hoodie.compact.inline.max.delta.commits", "2"),
    ]);
    let instants = vec![
        completed(10, 11, "deltacommit"),
        completed(20, 21, "deltacommit"),
        pending(30, "compaction"),
        completed(40, 41, "deltacommit"),
    ];
    let snap = snapshot(instants.clone(), two_groups());
    assert_eq!(plan(&snap, &t(1000), &config), None);
    // A pending delta commit counts under this trigger.
    let mut more = instants;
    more.push(pending(50, "deltacommit"));
    assert!(plan(&snapshot(more, two_groups()), &t(1000), &config).is_some());
}

#[test]
fn test_plan_compaction_time_triggers() {
    let instants = delta_commits(1..3);
    let snap = snapshot(instants, two_groups());
    let elapsed = |trigger: &str, seconds: &str, commits: &str| {
        config(&[
            ("hoodie.compact.inline.trigger.strategy", trigger),
            ("hoodie.compact.inline.max.delta.seconds", seconds),
            ("hoodie.compact.inline.max.delta.commits", commits),
        ])
    };
    // Measured from the first delta commit, requested at t(10).
    assert!(plan(&snap, &t(110), &elapsed("TIME_ELAPSED", "100", "5")).is_some());
    assert_eq!(
        plan(&snap, &t(109), &elapsed("TIME_ELAPSED", "100", "5")),
        None
    );
    assert!(plan(&snap, &t(109), &elapsed("NUM_OR_TIME", "100", "2")).is_some());
    assert_eq!(
        plan(&snap, &t(109), &elapsed("NUM_AND_TIME", "100", "2")),
        None
    );
    assert!(plan(&snap, &t(110), &elapsed("NUM_AND_TIME", "100", "2")).is_some());
}

#[test]
fn test_plan_compaction_below_version_8_skips_behind_a_pending_write() {
    let mut instants = delta_commits(1..6);
    instants.push(pending(500, "deltacommit"));
    let mut snap = snapshot(instants, two_groups());
    snap.table_version = 6;
    let single_writer = CompactionScheduleConfig::default();
    assert_eq!(plan(&snap, &t(1000), &single_writer), None);
    // A write requested after the compaction instant does not block it.
    assert!(plan(&snap, &t(400), &single_writer).is_some());
    let multi_writer = config(&[(
        "hoodie.write.concurrency.mode",
        "optimistic_concurrency_control",
    )]);
    assert!(plan(&snap, &t(1000), &multi_writer).is_some());
    snap.table_version = 8;
    assert!(plan(&snap, &t(1000), &single_writer).is_some());
}

#[test]
fn test_plan_compaction_leaves_out_pending_file_groups_and_late_logs() {
    let mut slices = two_groups();
    slices.push(slice("p3", "f3", Some(10), &[50]));
    // A log whose delta commit completed after the compaction instant.
    let mut late = slice("p4", "f4", Some(10), &[]);
    let mut late_log = log("f4", &t(5), 1, 70);
    late_log.completion_time = Some(t(2000));
    late.log_files.insert(late_log);
    slices.push(late);
    let mut snap = snapshot(delta_commits(1..6), slices);
    snap.pending_file_groups
        .insert(("p2".to_string(), "f2".to_string()));
    let plan = plan(&snap, &t(1000), &CompactionScheduleConfig::default()).unwrap();
    assert_eq!(file_ids(&plan), ["f1", "f3"]);
}

#[test]
fn test_plan_compaction_metrics_follow_java() {
    let slices = vec![
        slice("p1", "f1", Some(3 * MB + 5), &[MB, MB / 2]),
        slice("p2", "f2", None, &[2 * MB]),
    ];
    let snap = snapshot(delta_commits(1..6), slices);
    let plan = plan(&snap, &t(1000), &CompactionScheduleConfig::default()).unwrap();
    let ops = plan.operations.unwrap();
    let metrics = |op: &CompactionOperation| {
        let m = op.metrics.as_ref().unwrap();
        [
            m[TOTAL_IO_READ_MB],
            m[TOTAL_IO_WRITE_MB],
            m[TOTAL_IO_MB],
            m[TOTAL_LOG_FILES_SIZE],
            m[TOTAL_LOG_FILES],
        ]
    };
    // f2: a log-only group writes a base file of `hoodie.parquet.max.file.size`.
    assert_eq!(ops[0].file_id.as_deref(), Some("f2"));
    assert_eq!(metrics(&ops[0]), [2.0, 120.0, 122.0, (2 * MB) as f64, 1.0]);
    assert_eq!(ops[0].base_instant_time, Some(t(1)));
    assert_eq!(ops[0].data_file_path, None);
    // f1: whole megabytes, truncated.
    assert_eq!(metrics(&ops[1]), [4.0, 3.0, 7.0, (MB + MB / 2) as f64, 2.0]);
    assert_eq!(ops[1].base_instant_time, Some(t(0)));
    assert_eq!(
        ops[1].delta_file_paths.as_ref().unwrap(),
        &[
            format!(".f1_{}.log.1_0-1-1", t(1)),
            format!(".f1_{}.log.1_0-1-1", t(2))
        ]
    );
}

#[test]
fn test_plan_compaction_log_size_threshold_records_missing_partitions() {
    let options = [("hoodie.compaction.logfile.size.threshold", "250")];
    let snap = snapshot(delta_commits(1..6), two_groups());
    let plan = plan(&snap, &t(1000), &config(&options)).unwrap();
    assert_eq!(file_ids(&plan), ["f2"]);
    assert_eq!(
        plan.missing_schedule_partitions,
        Some(vec!["p1".to_string()])
    );
    let off = [
        options[0],
        ("hoodie.table.services.incremental.enabled", "false"),
    ];
    let plan = super::plan_compaction(&snap, &t(1000), &config(&off), None)
        .unwrap()
        .unwrap();
    assert_eq!(plan.missing_schedule_partitions, None);
    // Nothing passes the threshold: nothing is scheduled.
    let none = [("hoodie.compaction.logfile.size.threshold", "10000")];
    assert_eq!(
        super::plan_compaction(&snap, &t(1000), &config(&none), None).unwrap(),
        None
    );
}

#[test]
fn test_plan_compaction_bounds_io() {
    // Each group reads 50 MB and writes 25 MB: 75 MB of IO.
    let slices = vec![
        slice("p1", "f1", Some(25 * MB), &[25 * MB]),
        slice("p2", "f2", Some(25 * MB), &[25 * MB + 1]),
        slice("p3", "f3", Some(25 * MB), &[25 * MB + 2]),
    ];
    let snap = snapshot(delta_commits(1..6), slices);
    // Java takes groups while IO remains, so the group that crosses the
    // bound is in.
    let bounded = config(&[("hoodie.compaction.target.io", "100")]);
    let plan = super::plan_compaction(&snap, &t(1000), &bounded, None)
        .unwrap()
        .unwrap();
    assert_eq!(file_ids(&plan), ["f3", "f2"]);
    assert_eq!(
        plan.missing_schedule_partitions,
        Some(vec!["p1".to_string()])
    );
    let not_incremental = config(&[
        ("hoodie.compaction.target.io", "100"),
        ("hoodie.table.services.incremental.enabled", "false"),
    ]);
    let plan = super::plan_compaction(&snap, &t(1000), &not_incremental, None)
        .unwrap()
        .unwrap();
    assert_eq!(file_ids(&plan), ["f3", "f2"]);
    assert_eq!(plan.missing_schedule_partitions, None);
    // Bounded IO keeps scan order; unbounded ignores the bound.
    let bounded_io = config(&[
        ("hoodie.compaction.target.io", "100"),
        (
            "hoodie.compaction.strategy",
            "org.apache.hudi.table.action.compact.strategy.BoundedIOCompactionStrategy",
        ),
    ]);
    let plan = super::plan_compaction(&snap, &t(1000), &bounded_io, None)
        .unwrap()
        .unwrap();
    assert_eq!(file_ids(&plan), ["f1", "f2"]);
    let unbounded = config(&[
        ("hoodie.compaction.target.io", "100"),
        ("hoodie.compaction.strategy", "UnBoundedCompactionStrategy"),
    ]);
    let plan = super::plan_compaction(&snap, &t(1000), &unbounded, None)
        .unwrap()
        .unwrap();
    assert_eq!(file_ids(&plan), ["f1", "f2", "f3"]);
}

#[test]
fn test_plan_compaction_log_file_num_strategy() {
    let slices = vec![
        slice("p1", "f1", Some(10), &[1, 1, 1]),
        slice("p2", "f2", Some(10), &[500]),
        slice("p3", "f3", Some(10), &[1, 1]),
    ];
    let snap = snapshot(delta_commits(1..6), slices);
    let options = [
        (
            "hoodie.compaction.strategy",
            "LogFileNumBasedCompactionStrategy",
        ),
        ("hoodie.compaction.logfile.num.threshold", "2"),
    ];
    let plan = super::plan_compaction(&snap, &t(1000), &config(&options), None)
        .unwrap()
        .unwrap();
    assert_eq!(file_ids(&plan), ["f1", "f3"]);
    assert_eq!(
        plan.missing_schedule_partitions,
        Some(vec!["p2".to_string()])
    );
}

#[test]
fn test_plan_compaction_scans_only_partitions_written_since_the_last_compaction() {
    let mut instants = delta_commits(1..3);
    instants.push(completed(100, 110, "commit"));
    instants.extend((11..16).map(|i| completed(i * 10, i * 10 + 1, "deltacommit")));
    instants.push(completed(200, 201, "replacecommit"));
    let slices = vec![
        slice("p1", "f1", Some(10), &[100]),
        slice("p2", "f2", Some(10), &[100]),
        slice("p3", "f3", Some(10), &[100]),
        slice("p4", "f4", Some(10), &[100]),
    ];
    let mut snap = snapshot(instants, slices);
    let inputs = snap.incremental.as_mut().unwrap();
    // A delta commit completed before the compaction was requested is not read.
    inputs
        .partitions_written
        .insert(t(10), vec!["p4".to_string()]);
    inputs
        .partitions_written
        .insert(t(110), vec!["p1".to_string()]);
    inputs
        .partitions_written
        .insert(t(200), vec!["p2".to_string()]);
    inputs.last_compaction_missing_partitions = vec!["p3".to_string()];
    let config = CompactionScheduleConfig::default();
    let planned = plan(&snap, &t(1000), &config).unwrap();
    assert_eq!(file_ids(&planned), ["f1", "f2", "f3"]);
    // Written partitions are not read when their inputs are missing: Java
    // falls back to every partition.
    snap.incremental = None;
    assert_eq!(
        file_ids(&plan(&snap, &t(1000), &config).unwrap()),
        ["f1", "f2", "f3", "f4"]
    );
    // Nothing written since the last compaction: nothing is scheduled.
    snap.incremental = Some(IncrementalInputs::default());
    assert_eq!(plan(&snap, &t(1000), &config), None);
}

#[test]
fn test_plan_compaction_passes_extra_metadata_and_refuses_unsized_files() {
    let snap = snapshot(delta_commits(1..6), two_groups());
    let extra = HashMap::from([("k".to_string(), "v".to_string())]);
    let plan = plan_compaction(
        &snap,
        &t(1000),
        &CompactionScheduleConfig::default(),
        Some(&extra),
    )
    .unwrap()
    .unwrap();
    assert_eq!(plan.extra_metadata, Some(extra));

    let mut no_size = slice("p1", "f1", Some(10), &[]);
    let mut log = log("f1", &t(1), 1, 0);
    log.file_metadata = None;
    no_size.log_files.insert(log);
    let snap = snapshot(delta_commits(1..6), vec![no_size]);
    assert!(matches!(
        plan_compaction(&snap, &t(1000), &CompactionScheduleConfig::default(), None),
        Err(CoreError::FileGroup(_))
    ));
}

#[test]
fn test_compaction_schedule_config_from_options() {
    assert_eq!(config(&[]), CompactionScheduleConfig::default());
    let parsed = config(&[
        ("hoodie.compact.inline.trigger.strategy", "num_or_time"),
        (
            "hoodie.compaction.strategy",
            "LogFileNumBasedCompactionStrategy",
        ),
        ("hoodie.clean.failed.writes.policy", "LAZY"),
    ]);
    assert_eq!(parsed.trigger, CompactionTriggerStrategy::NumOrTime);
    assert_eq!(parsed.strategy, CompactionStrategyKind::LogFileNum);
    assert!(!parsed.skip_behind_pending_writes);
    let options = |k: &str, v: &str| HashMap::from([(k.to_string(), v.to_string())]);
    assert!(matches!(
        CompactionScheduleConfig::from_options(&options("hoodie.compaction.target.io", "lots")),
        Err(CoreError::InvalidValue(_))
    ));
    assert!(matches!(
        CompactionScheduleConfig::from_options(&options(
            "hoodie.compaction.strategy",
            "org.apache.hudi.table.action.compact.strategy.DayBasedCompactionStrategy"
        )),
        Err(CoreError::Unsupported(_))
    ));
    assert!(matches!(
        CompactionScheduleConfig::from_options(&options(
            "hoodie.compact.inline.trigger.strategy",
            "SOMETIMES"
        )),
        Err(CoreError::Unsupported(_))
    ));
}

#[test]
fn test_plan_compaction_time_trigger_reads_the_bootstrap_instant() {
    // A bootstrapped table's first delta commit, which Java reads as the epoch.
    let mut instants = vec![SnapshotInstant {
        requested_time: "00000000000002".to_string(),
        action: "deltacommit".to_string(),
        completed: true,
        completion_time: Some(t(1)),
    }];
    instants.extend(delta_commits(1..2));
    let snap = snapshot(instants, two_groups());
    let elapsed = config(&[("hoodie.compact.inline.trigger.strategy", "TIME_ELAPSED")]);
    assert!(plan(&snap, &t(1000), &elapsed).is_some());
    assert!(instant_seconds("20261301000000000").is_err());
}

#[test]
fn test_compaction_schedule_config_parses_like_java() {
    // `Boolean.parseBoolean` ignores case; a negative threshold always fires.
    let parsed = config(&[
        ("hoodie.table.services.incremental.enabled", "FALSE"),
        ("hoodie.compact.inline.max.delta.commits", "-1"),
    ]);
    assert!(!parsed.incremental);
    assert!(config(&[("hoodie.table.services.incremental.enabled", "True")]).incremental);
    let snap = snapshot(delta_commits(1..2), two_groups());
    assert!(plan(&snap, &t(1000), &parsed).is_some());
    // A strategy class of another package is a custom one.
    let custom = HashMap::from([(
        "hoodie.compaction.strategy".to_string(),
        "com.example.LogFileSizeBasedCompactionStrategy".to_string(),
    )]);
    assert!(matches!(
        CompactionScheduleConfig::from_options(&custom),
        Err(CoreError::Unsupported(_))
    ));
}
