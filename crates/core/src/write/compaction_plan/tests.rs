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

use chrono::NaiveDateTime;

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

fn completed(requested: u32, action: &str) -> SnapshotInstant {
    SnapshotInstant {
        requested_time: t(requested),
        action: action.to_string(),
        completed: true,
    }
}

fn pending(requested: u32, action: &str) -> SnapshotInstant {
    SnapshotInstant {
        requested_time: t(requested),
        action: action.to_string(),
        completed: false,
    }
}

/// Completed delta commits requested ten seconds apart.
fn delta_commits(range: std::ops::Range<u32>) -> Vec<SnapshotInstant> {
    range.map(|i| completed(i * 10, "deltacommit")).collect()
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
    }
}

fn plan(snapshot: &CompactionSnapshot, options: &CompactionOptions) -> Option<CompactionPlan> {
    plan_compaction(snapshot, &t(1000), options).unwrap()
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
fn test_plan_compaction_below_version_8_skips_behind_a_pending_write() {
    let mut instants = delta_commits(1..6);
    instants.push(pending(500, "deltacommit"));
    let mut snap = snapshot(instants, two_groups());
    snap.table_version = 6;
    let options = CompactionOptions::default();
    assert_eq!(plan(&snap, &options), None);
    // A write requested after the compaction instant does not block it.
    assert!(plan_compaction(&snap, &t(400), &options).unwrap().is_some());
    // Nor does another compaction, or a pending write from version 8 on.
    snap.instants.last_mut().unwrap().action = "compaction".to_string();
    assert!(plan(&snap, &options).is_some());
    snap.instants.last_mut().unwrap().action = "deltacommit".to_string();
    snap.table_version = 8;
    assert!(plan(&snap, &options).is_some());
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
    let plan = plan(&snap, &CompactionOptions::default()).unwrap();
    assert_eq!(file_ids(&plan), ["f1", "f3"]);
}

#[test]
fn test_plan_compaction_metrics_follow_java() {
    let slices = vec![
        slice("p1", "f1", Some(3 * MB + 5), &[MB, MB / 2]),
        slice("p2", "f2", None, &[2 * MB]),
    ];
    let snap = snapshot(delta_commits(1..6), slices);
    let plan = plan(&snap, &CompactionOptions::default()).unwrap();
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
    // f2: a log-only group counts a base file of Java's default maximum size.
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

fn missing(plan: &CompactionPlan) -> Vec<&str> {
    plan.missing_schedule_partitions
        .iter()
        .flatten()
        .map(String::as_str)
        .collect()
}

#[test]
fn test_plan_compaction_takes_every_group_with_logs_whatever_ran_before() {
    let mut instants = delta_commits(1..3);
    instants.push(completed(100, "commit"));
    let mut slices = two_groups();
    slices.push(slice("p3", "f3", Some(10), &[]));
    let default = CompactionOptions::default();
    let planned = plan(&snapshot(instants, slices), &default).unwrap();
    assert_eq!(file_ids(&planned), ["f2", "f1"]);
    assert_eq!(missing(&planned), [""; 0]);

    // One delta commit is enough, and no log file is not.
    let one = snapshot(delta_commits(1..2), two_groups());
    assert!(plan(&one, &default).is_some());
    let none = vec![slice("p1", "f1", Some(10), &[])];
    assert_eq!(plan(&snapshot(delta_commits(1..6), none), &default), None);
}

#[test]
fn test_plan_compaction_filters_record_the_partitions_they_leave_out() {
    let slices = vec![
        slice("p1", "f1", Some(10), &[1, 1, 1]),
        slice("p2", "f2", Some(10), &[500]),
        slice("p3", "f3", Some(10), &[1, 1]),
        // Left out by every filter, but it has nothing to compact.
        slice("p4", "f4", Some(10), &[]),
    ];
    let snap = snapshot(delta_commits(1..6), slices);
    let planned = |options: CompactionOptions| {
        plan(&snap, &options).map(|plan| {
            let missing = missing(&plan).into_iter().map(str::to_string).collect();
            (file_ids(&plan), missing)
        })
    };
    let expected = |files: &[&str], missing: &[&str]| {
        let owned = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        Some((owned(files), owned(missing)))
    };
    let by_logs = CompactionOptions {
        min_log_files: Some(2),
        ..Default::default()
    };
    assert_eq!(planned(by_logs.clone()), expected(&["f1", "f3"], &["p2"]));
    let by_bytes = CompactionOptions {
        min_log_bytes: Some(3),
        ..Default::default()
    };
    assert_eq!(planned(by_bytes), expected(&["f2", "f1"], &["p3"]));
    let by_partition = CompactionOptions {
        partitions: Some(vec!["p3".to_string(), "p4".to_string()]),
        ..Default::default()
    };
    assert_eq!(planned(by_partition), expected(&["f3"], &["p1", "p2"]));
    // Filters combine, and one that leaves nothing plans nothing.
    let nothing = CompactionOptions {
        partitions: Some(vec!["p2".to_string()]),
        ..by_logs
    };
    assert_eq!(planned(nothing), None);
    let no_partitions = CompactionOptions {
        partitions: Some(Vec::new()),
        ..Default::default()
    };
    assert_eq!(planned(no_partitions), None);
}

#[test]
fn test_plan_compaction_takes_the_groups_that_fit_the_size_limit() {
    let slices = vec![
        slice("p1", "f1", Some(10), &[5]),
        slice("p2", "f2", Some(80), &[40]),
        slice("p3", "f3", Some(10), &[20]),
    ];
    let snap = snapshot(delta_commits(1..6), slices);
    let limited = |bytes: u64| {
        plan_compaction(
            &snap,
            &t(1000),
            &CompactionOptions {
                max_input_bytes: Some(bytes),
                ..Default::default()
            },
        )
    };
    // Reads 120, 30 and 15 bytes, in the order they are taken.
    let all = limited(165).unwrap().unwrap();
    assert_eq!(file_ids(&all), ["f2", "f3", "f1"]);
    assert_eq!(missing(&all), [""; 0]);
    let some = limited(164).unwrap().unwrap();
    assert_eq!(file_ids(&some), ["f2", "f3"]);
    assert_eq!(missing(&some), ["p1"]);
    // One file group over the limit does not hold back the others.
    let small = limited(119).unwrap().unwrap();
    assert_eq!(file_ids(&small), ["f3", "f1"]);
    assert_eq!(missing(&small), ["p2"]);
    let error = limited(14).unwrap_err();
    assert!(
        matches!(&error, CoreError::InvalidValue(m) if m.contains("max_input_bytes 14") && m.contains("15 bytes")),
        "{error}"
    );
}

#[test]
fn test_plan_compaction_refuses_unsized_files() {
    let mut no_size = slice("p1", "f1", Some(10), &[]);
    let mut log = log("f1", &t(1), 1, 0);
    log.file_metadata = None;
    no_size.log_files.insert(log);
    let snap = snapshot(delta_commits(1..6), vec![no_size]);
    assert!(matches!(
        plan_compaction(&snap, &t(1000), &CompactionOptions::default()),
        Err(CoreError::FileGroup(_))
    ));
}
