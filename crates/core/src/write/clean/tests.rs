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

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};

use super::*;
use crate::config::HudiConfigs;
use crate::error::CoreError;
use crate::metadata::clean::{CleanFileInfo, CleanerPlan};
use crate::metadata::commit::{HoodieCommitMetadata, HoodieWriteStat};
use crate::table::Table;
use crate::write::metadata::instant_to_epoch_millis_in;

const BASE: &str = "file:///t";

fn instant(ts: &str, action: &str, completed: bool) -> TimelineInstant {
    TimelineInstant {
        requested_time: ts.to_string(),
        action: action.to_string(),
        completed,
    }
}

fn commits(times: &[&str]) -> Vec<TimelineInstant> {
    times.iter().map(|ts| instant(ts, "commit", true)).collect()
}

fn slice(base: &str) -> SliceSnapshot {
    SliceSnapshot {
        base_instant_time: base.to_string(),
        base_file: Some(format!("f1_0-0-0_{base}.parquet")),
        log_files: Vec::new(),
    }
}

fn group(file_id: &str, bases: &[&str]) -> FileGroupSnapshot {
    FileGroupSnapshot {
        file_id: file_id.to_string(),
        slices: bases
            .iter()
            .map(|base| SliceSnapshot {
                base_file: Some(format!("{file_id}_0-0-0_{base}.parquet")),
                ..slice(base)
            })
            .collect(),
        replaced_at: None,
    }
}

fn input(
    config: CleanConfig,
    timeline: Vec<TimelineInstant>,
    groups: Vec<FileGroupSnapshot>,
) -> CleanPlanInput {
    CleanPlanInput {
        base_path: BASE.to_string(),
        copy_on_write: true,
        is_partitioned: true,
        config,
        timeline,
        previous_clean: None,
        all_partitions: vec!["p".to_string()],
        partitions_written: BTreeMap::new(),
        partitions: BTreeMap::from([(
            "p".to_string(),
            PartitionSnapshot {
                file_groups: groups,
                has_pending_files: false,
            },
        )]),
        pending_compactions: HashMap::new(),
        savepoints: Savepoints::default(),
        now_millis: 0,
        timezone: "UTC".to_string(),
    }
}

fn commits_config(retained: usize) -> CleanConfig {
    CleanConfig {
        commits_retained: retained,
        ..CleanConfig::default()
    }
}

/// Base instant times of the files `plan` deletes in partition `p`.
fn deleted(plan: &CleanerPlan) -> Vec<String> {
    let mut deleted: Vec<String> = plan
        .file_paths_to_be_deleted_per_partition
        .iter()
        .flat_map(|files| files.get("p").into_iter().flatten())
        .map(|info| {
            let path = info.file_path.clone().unwrap();
            let name = path.rsplit('/').next().unwrap();
            let stem = name.rsplit_once('.').unwrap().0;
            format!("{}@{}", &name[..2], stem.rsplit('_').next().unwrap())
        })
        .collect();
    deleted.sort();
    deleted
}

#[test]
fn test_keep_latest_commits_keeps_latest_and_last_version_before_retained() {
    let timeline = commits(&["001", "002", "003", "004", "005"]);
    let plan = plan_clean(&input(
        commits_config(2),
        timeline,
        vec![group("g1", &["001", "002", "003", "005"])],
    ))
    .unwrap();
    // Earliest retained is 004: 005 is the latest and 003 the last version
    // before 004, so only 001 and 002 go.
    assert_eq!(deleted(&plan), vec!["g1@001", "g1@002"]);
    assert_eq!(plan.earliest_instant_to_retain.unwrap().timestamp, "004");
    assert_eq!(plan.last_completed_commit_timestamp, "005");
}

#[test]
fn test_keep_latest_commits_with_too_few_commits_plans_nothing() {
    let plan = plan_clean(&input(
        commits_config(3),
        commits(&["001", "002", "003"]),
        vec![group("g1", &["001", "002", "003"])],
    ))
    .unwrap();
    assert!(plan.earliest_instant_to_retain.is_none());
    assert!(!plan.has_work());
    // Java's empty plan leaves these unset.
    assert_eq!(plan.last_completed_commit_timestamp, "");
    assert!(plan.partitions_to_be_deleted.is_none());
}

#[test]
fn test_earliest_commit_to_retain_stops_at_earliest_pending_instant() {
    let mut timeline = commits(&["001", "002", "004", "005"]);
    timeline.push(instant("003", "compaction", false));
    let earliest = earliest_commit_to_retain(&input(commits_config(1), timeline, vec![])).unwrap();
    // 005 by count, but no later than the completed commit before 003.
    assert_eq!(earliest.requested_time, "002");
}

#[test]
fn test_keep_latest_commits_spares_slices_a_pending_compaction_needs() {
    let mut timeline = commits(&["001", "002", "003", "004", "005", "006"]);
    timeline.push(instant("007", "compaction", false));
    let mut snapshot = input(
        commits_config(1),
        timeline,
        vec![group("g1", &["001", "002", "003", "006"])],
    );
    // The pending compaction reads the slice at 002 onwards.
    snapshot
        .pending_compactions
        .insert(("p".to_string(), "g1".to_string()), "002".to_string());
    assert_eq!(deleted(&plan_clean(&snapshot).unwrap()), vec!["g1@001"]);
}

#[test]
fn test_replaced_group_is_cleaned_whole_before_earliest_retained() {
    let mut replaced = group("g2", &["001", "002"]);
    replaced.replaced_at = Some("003".to_string());
    let mut later = group("g3", &["001"]);
    later.replaced_at = Some("005".to_string());
    let plan = plan_clean(&input(
        commits_config(2),
        commits(&["001", "002", "003", "004", "005"]),
        vec![replaced, later, group("g1", &["004"])],
    ))
    .unwrap();
    // g2 was replaced before the earliest retained commit (004), g3 after.
    assert_eq!(deleted(&plan), vec!["g2@001", "g2@002"]);
    assert_eq!(plan.partitions_to_be_deleted, Some(vec![]));
}

#[test]
fn test_partition_left_with_only_replaced_groups_is_deleted() {
    let mut replaced = group("g2", &["001"]);
    replaced.replaced_at = Some("002".to_string());
    let timeline = commits(&["001", "002", "003"]);
    let mut snapshot = input(commits_config(1), timeline, vec![replaced]);
    assert_eq!(
        plan_clean(&snapshot).unwrap().partitions_to_be_deleted,
        Some(vec!["p".to_string()])
    );
    // Not while an uncommitted file of another group sits there.
    snapshot.partitions.get_mut("p").unwrap().has_pending_files = true;
    assert_eq!(
        plan_clean(&snapshot).unwrap().partitions_to_be_deleted,
        Some(vec![])
    );
}

#[test]
fn test_keep_latest_file_versions_keeps_newest_versions() {
    let config = CleanConfig {
        policy: CleaningPolicy::KeepLatestFileVersions,
        file_versions_retained: 2,
        ..CleanConfig::default()
    };
    let mut snapshot = input(
        config,
        commits(&["001", "002", "003", "004"]),
        vec![
            group("g1", &["001", "002", "003", "004"]),
            group("g2", &["002", "003", "004"]),
        ],
    );
    let plan = plan_clean(&snapshot).unwrap();
    assert!(plan.earliest_instant_to_retain.is_none());
    assert_eq!(deleted(&plan), vec!["g1@001", "g1@002", "g2@002"]);
    // A pending compaction on g2 based at 003 needs 003 and 004 and counts as
    // one of the two versions retained, so 002 is kept as the other.
    snapshot
        .pending_compactions
        .insert(("p".to_string(), "g2".to_string()), "003".to_string());
    assert_eq!(
        deleted(&plan_clean(&snapshot).unwrap()),
        vec!["g1@001", "g1@002"]
    );
}

#[test]
fn test_savepointed_slices_are_never_cleaned() {
    let mut snapshot = input(
        commits_config(1),
        commits(&["001", "002", "003", "004"]),
        vec![group("g1", &["001", "002", "004"])],
    );
    snapshot.savepoints = Savepoints {
        timestamps: vec!["001".to_string()],
        file_names: HashSet::from(["g1_0-0-0_001.parquet".to_string()]),
    };
    let plan = plan_clean(&snapshot).unwrap();
    assert_eq!(deleted(&plan), Vec::<String>::new());
    assert_eq!(
        plan.extra_metadata
            .unwrap()
            .get("savepointed_timestamps")
            .map(String::as_str),
        Some("001")
    );
}

#[test]
fn test_keep_latest_by_hours_retains_from_first_commit_after_cutoff() {
    let config = CleanConfig {
        policy: CleaningPolicy::KeepLatestByHours,
        hours_retained: 2,
        ..CleanConfig::default()
    };
    let timeline = commits(&[
        "20240101000000000",
        "20240101010000000",
        "20240101020000000",
        "20240101030000000",
    ]);
    let mut snapshot = input(
        config,
        timeline,
        vec![group(
            "g1",
            &[
                "20240101000000000",
                "20240101010000000",
                "20240101030000000",
            ],
        )],
    );
    snapshot.now_millis = instant_to_epoch_millis_in("20240101033000000", "UTC").unwrap();
    let plan = plan_clean(&snapshot).unwrap();
    // Cutoff 01:30: 02:00 is retained, 01:00 is the version before it.
    assert_eq!(
        plan.earliest_instant_to_retain.as_ref().unwrap().timestamp,
        "20240101020000000"
    );
    assert_eq!(deleted(&plan), vec!["g1@20240101000000000"]);
}

#[test]
fn test_max_commits_to_clean_caps_from_previous_earliest_retained() {
    let mut snapshot = input(
        CleanConfig {
            max_commits_to_clean: Some(1),
            ..commits_config(1)
        },
        commits(&["001", "002", "003", "004"]),
        vec![],
    );
    snapshot.previous_clean = Some(PreviousClean {
        earliest_commit_to_retain: Some("002".to_string()),
        savepointed_timestamps: vec![],
    });
    // 004 by count; 002 and 003 are eligible, so the cap of 1 retains 003.
    assert_eq!(
        earliest_commit_to_retain(&snapshot).unwrap().requested_time,
        "003"
    );
}

#[test]
fn test_partitions_to_clean_incremental_reads_instants_since_previous_clean() {
    let mut snapshot = input(
        commits_config(1),
        commits(&["001", "002", "003", "004"]),
        vec![],
    );
    snapshot.all_partitions = vec!["p".into(), "q".into(), "r".into()];
    snapshot.previous_clean = Some(PreviousClean {
        earliest_commit_to_retain: Some("002".to_string()),
        savepointed_timestamps: vec!["001".to_string()],
    });
    snapshot.partitions_written = BTreeMap::from([
        ("002".to_string(), vec!["q".to_string()]),
        ("003".to_string(), vec!["r".to_string()]),
    ]);
    snapshot.savepoints.timestamps = vec!["001".to_string()];
    let earliest = earliest_commit_to_retain(&snapshot);
    assert_eq!(
        partitions_to_clean(&snapshot, earliest.as_ref()).unwrap(),
        vec!["q", "r"]
    );
    // A savepoint removed since the previous clean forces a full scan.
    snapshot.savepoints.timestamps.clear();
    assert_eq!(
        partitions_to_clean(&snapshot, earliest.as_ref()).unwrap(),
        vec!["p", "q", "r"]
    );
    // As does a previous earliest retained commit that has been archived.
    snapshot.savepoints.timestamps = vec!["001".to_string()];
    snapshot
        .previous_clean
        .as_mut()
        .unwrap()
        .earliest_commit_to_retain = Some("000".to_string());
    assert_eq!(
        partitions_to_clean(&snapshot, earliest.as_ref()).unwrap(),
        vec!["p", "q", "r"]
    );
}

#[test]
fn test_partitions_written_by_cow_upsert_counts_only_rewritten_groups() {
    let stat = |prev: &str| HoodieWriteStat {
        prev_commit: Some(prev.to_string()),
        ..Default::default()
    };
    let metadata = HoodieCommitMetadata {
        operation_type: Some("UPSERT".to_string()),
        partition_to_write_stats: Some(HashMap::from([
            ("a".to_string(), vec![stat("null")]),
            ("b".to_string(), vec![stat("null"), stat("001")]),
        ])),
        ..Default::default()
    };
    assert_eq!(partitions_written_by("commit", true, &metadata), vec!["b"]);
    let mut on_mor = partitions_written_by("deltacommit", false, &metadata);
    on_mor.sort();
    assert_eq!(on_mor, vec!["a", "b"]);
}

#[test]
fn test_clean_config_reads_java_keys_and_alternatives() {
    let configs = HudiConfigs::new([
        ("hoodie.cleaner.policy", "KEEP_LATEST_FILE_VERSIONS"),
        ("hoodie.clean.fileversions.retained", "1"),
        ("hoodie.cleaner.incremental.mode", "false"),
    ]);
    let config = CleanConfig::from_configs(&configs).unwrap();
    assert_eq!(config.policy, CleaningPolicy::KeepLatestFileVersions);
    assert_eq!(config.file_versions_retained, 1);
    assert!(!config.incremental);
    assert_eq!(config.commits_retained, 10);

    for (key, value) in [
        ("hoodie.clean.policy", "KEEP_SOME"),
        ("hoodie.clean.commits.retained", "-1"),
        ("hoodie.clean.max.commits.to.clean", "0"),
    ] {
        let result = CleanConfig::from_configs(&HudiConfigs::new([(key, value)]));
        assert!(
            matches!(result, Err(CoreError::InvalidValue(_))),
            "{key}: {result:?}"
        );
    }
    // Java's `valueOf` is case-sensitive.
    let result = CleanConfig::from_configs(&HudiConfigs::new([(
        "hoodie.clean.policy",
        "keep_latest_commits",
    )]));
    assert!(
        matches!(result, Err(CoreError::InvalidValue(_))),
        "{result:?}"
    );
    for (key, value) in [
        ("hoodie.clean.partition.filter.regex", "a.*"),
        ("hoodie.cleaner.delete.bootstrap.base.file", "true"),
    ] {
        let result = CleanConfig::from_configs(&HudiConfigs::new([(key, value)]));
        assert!(
            matches!(result, Err(CoreError::Unsupported(_))),
            "{key}: {result:?}"
        );
    }
    let config = CleanConfig::from_configs(&HudiConfigs::new([(
        "hoodie.clean.delete.bootstrap.base.file",
        "false",
    )]));
    assert!(config.is_ok(), "{config:?}");
}

/// Without `hoodie.clean.policy`, the policy is the one Java's
/// `CLEANER_POLICY` infers from the one retention setting that is set, and
/// archival reads the same resolved policy.
#[test]
fn test_clean_policy_is_inferred_from_the_one_retention_setting_set() {
    use CleaningPolicy::*;
    for (options, expected) in [
        (vec![], KeepLatestCommits),
        (
            vec![("hoodie.clean.commits.retained", "3")],
            KeepLatestCommits,
        ),
        (
            vec![("hoodie.clean.hours.retained", "3")],
            KeepLatestByHours,
        ),
        (
            vec![("hoodie.cleaner.hours.retained", "3")],
            KeepLatestByHours,
        ),
        (
            vec![("hoodie.clean.fileversions.retained", "2")],
            KeepLatestFileVersions,
        ),
        (
            vec![("hoodie.cleaner.fileversions.retained", "2")],
            KeepLatestFileVersions,
        ),
        (
            vec![
                ("hoodie.clean.hours.retained", "3"),
                ("hoodie.clean.fileversions.retained", "2"),
            ],
            KeepLatestCommits,
        ),
        (
            vec![
                ("hoodie.clean.fileversions.retained", "2"),
                ("hoodie.clean.policy", "KEEP_LATEST_BY_HOURS"),
            ],
            KeepLatestByHours,
        ),
    ] {
        let configs = HudiConfigs::new(options.clone());
        let config = CleanConfig::from_configs(&configs).unwrap();
        assert_eq!(config.policy, expected, "{options:?}");
        assert_eq!(
            crate::write::archival::keeps_latest_file_versions(&configs),
            expected == KeepLatestFileVersions,
            "{options:?}"
        );
    }
}

#[test]
fn test_data_file_id_counts_an_unparsed_log_name_as_a_data_file() {
    use super::snapshot::{DataFileId, data_file_id};
    assert_eq!(
        data_file_id(".abc-0_20240101000000000.log.1_0-1-2"),
        DataFileId::Parsed("abc-0".to_string())
    );
    assert_eq!(
        data_file_id("abc-0_0-1-2_20240101000000000.parquet"),
        DataFileId::Parsed("abc-0".to_string())
    );
    assert_eq!(data_file_id("not-a-log-name.log"), DataFileId::Unparsed);
    // Java counts any name with a Hudi file format's extension.
    assert_eq!(data_file_id("x.parquet"), DataFileId::Unparsed);
    assert_eq!(data_file_id("foo.orc"), DataFileId::Unparsed);
    assert_eq!(data_file_id("notes.txt"), DataFileId::NotData);
    assert_eq!(
        data_file_id(".hoodie_partition_metadata"),
        DataFileId::NotData
    );
}

#[test]
fn test_cleaner_plan_avro_round_trip() {
    let plan = plan_clean(&input(
        commits_config(1),
        commits(&["001", "002", "003"]),
        vec![group("g1", &["001", "002", "003"])],
    ))
    .unwrap();
    assert!(plan.has_work());
    assert_eq!(
        CleanerPlan::from_avro_bytes(&plan.to_avro_bytes().unwrap()).unwrap(),
        plan
    );
}

/// A fixture written by Java: a table before the clean, and for each policy
/// the plan Java scheduled on a copy of it and the instant it scheduled at.
/// See `tests/data/clean_plan/README.md`.
pub(super) fn fixture(case: &str) -> PathBuf {
    let zip = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/clean_plan")
        .join(format!("{case}.zip"));
    hudi_test::extract_test_table(&zip)
}

/// The files a plan deletes, by partition and file name: Java planned on a
/// copy of the table at another path. Checks that each path ends with its
/// partition and file name.
fn relative_files(plan: &CleanerPlan) -> BTreeMap<String, BTreeSet<(String, Option<bool>)>> {
    plan.file_paths_to_be_deleted_per_partition
        .iter()
        .flatten()
        .map(|(partition, files)| {
            let files = files
                .iter()
                .map(
                    |CleanFileInfo {
                         file_path,
                         is_bootstrap_base_file,
                     }| {
                        let path = file_path.as_deref().unwrap();
                        let name = path.rsplit('/').next().unwrap();
                        assert!(path.ends_with(&format!("/{partition}/{name}")), "{path}");
                        (name.to_string(), *is_bootstrap_base_file)
                    },
                )
                .collect();
            (partition.clone(), files)
        })
        .collect()
}

async fn assert_matches_java(case: &str, policy: &str, options: &[(&str, &str)]) {
    let dir = fixture(case);
    let java = CleanerPlan::from_avro_bytes(
        &std::fs::read(dir.join(format!("{policy}.clean.requested"))).unwrap(),
    )
    .unwrap();
    let java_instant = std::fs::read_to_string(dir.join(format!("{policy}.instant"))).unwrap();
    let table_dir = dir.join("table");
    let mut all_options = vec![("hoodie.clean.policy", policy)];
    all_options.extend_from_slice(options);
    let table = Table::new_with_options(table_dir.to_str().unwrap(), all_options)
        .await
        .unwrap();
    // Java planned in a JVM whose zone was UTC, a moment after minting the
    // clean's instant time (in UTC, the table's timeline zone).
    let mut snapshot = clean_plan_input(
        &table,
        instant_to_epoch_millis_in(java_instant.trim(), "UTC").unwrap(),
    )
    .await
    .unwrap();
    snapshot.timezone = "UTC".to_string();
    // What the fixture is there to cover. Only an incremental scan reads
    // the previous clean.
    assert!(
        policy == "KEEP_LATEST_FILE_VERSIONS"
            || snapshot
                .previous_clean
                .as_ref()
                .is_some_and(|clean| clean.earliest_commit_to_retain.is_some()),
        "{case}: the fixture should have a completed clean to scan incrementally from"
    );
    assert_eq!(
        !snapshot.pending_compactions.is_empty(),
        table.is_mor(),
        "{case}: a merge-on-read fixture should have a pending compaction"
    );
    let plan = plan_clean(&snapshot).unwrap();

    let context = format!("{case} {policy}");
    assert!(
        java.has_work(),
        "{context}: Java's plan should delete something"
    );
    assert_eq!(
        plan.earliest_instant_to_retain, java.earliest_instant_to_retain,
        "{context}"
    );
    assert_eq!(
        plan.last_completed_commit_timestamp, java.last_completed_commit_timestamp,
        "{context}"
    );
    assert_eq!(plan.policy, java.policy, "{context}");
    assert_eq!(plan.version, java.version, "{context}");
    assert_eq!(plan.extra_metadata, java.extra_metadata, "{context}");
    assert_eq!(
        plan.files_to_be_deleted_per_partition, java.files_to_be_deleted_per_partition,
        "{context}"
    );
    let sorted = |partitions: &Option<Vec<String>>| {
        partitions.clone().map(|mut p| {
            p.sort();
            p
        })
    };
    assert_eq!(
        sorted(&plan.partitions_to_be_deleted),
        sorted(&java.partitions_to_be_deleted),
        "{context}"
    );
    assert_eq!(relative_files(&plan), relative_files(&java), "{context}");
    assert!(
        plan.file_paths_to_be_deleted_per_partition
            .iter()
            .flatten()
            .flat_map(|(_, f)| f)
            .all(|f| f
                .file_path
                .as_deref()
                .is_some_and(|p| p.starts_with(table.base_url().as_str()))),
        "{context}: plan paths should be under the table's base path"
    );
    // What this crate encodes, Java's schema decodes to the same plan.
    assert_eq!(
        CleanerPlan::from_avro_bytes(&plan.to_avro_bytes().unwrap()).unwrap(),
        plan,
        "{context}"
    );
}

async fn assert_case_matches_java(case: &str) {
    assert_matches_java(
        case,
        "KEEP_LATEST_COMMITS",
        &[("hoodie.clean.commits.retained", "2")],
    )
    .await;
    assert_matches_java(
        case,
        "KEEP_LATEST_FILE_VERSIONS",
        &[("hoodie.clean.fileversions.retained", "1")],
    )
    .await;
    assert_matches_java(
        case,
        "KEEP_LATEST_BY_HOURS",
        &[("hoodie.clean.hours.retained", "4")],
    )
    .await;
}

#[tokio::test]
async fn test_plan_clean_matches_java_v6_cow() {
    assert_case_matches_java("v6_cow").await;
}

#[tokio::test]
async fn test_plan_clean_matches_java_v6_mor() {
    assert_case_matches_java("v6_mor").await;
}

#[tokio::test]
async fn test_plan_clean_matches_java_v8_cow() {
    assert_case_matches_java("v8_cow").await;
}

#[tokio::test]
async fn test_plan_clean_matches_java_v8_mor() {
    assert_case_matches_java("v8_mor").await;
}

#[tokio::test]
async fn test_plan_clean_matches_java_v9_cow() {
    assert_case_matches_java("v9_cow").await;
}

#[tokio::test]
async fn test_plan_clean_matches_java_v9_mor() {
    assert_case_matches_java("v9_mor").await;
}

#[tokio::test]
async fn test_table_plan_clean_refuses_a_table_with_a_savepoint() {
    let dir = tempfile::tempdir().unwrap();
    let source = fixture("v9_cow").join("table");
    copy_dir(&source, dir.path());
    let timeline = dir.path().join(".hoodie/timeline");
    let first = std::fs::read_dir(&timeline)
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|name| name.ends_with(".commit") && name.contains('_'))
        .min()
        .unwrap();
    let (stem, _) = first.rsplit_once('.').unwrap();
    std::fs::write(timeline.join(format!("{stem}.savepoint")), b"").unwrap();
    let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let result = table.plan_clean().await;
    assert!(
        matches!(result, Err(CoreError::Unsupported(ref m)) if m.contains("savepoint")),
        "{result:?}"
    );
}

/// A copy of a fixture's table, and the path of its one completed clean.
fn copy_of_v9_cow() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    copy_dir(&fixture("v9_cow").join("table"), dir.path());
    let timeline = dir.path().join(".hoodie/timeline");
    let clean = std::fs::read_dir(&timeline)
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .find(|name| name.ends_with(".clean") && name.contains('_'))
        .unwrap();
    (dir, timeline.join(clean))
}

async fn plan_with(dir: &Path, options: &[(&str, &str)]) -> crate::Result<Option<CleanerPlan>> {
    Table::new_with_options(dir.to_str().unwrap(), options.iter().copied())
        .await
        .unwrap()
        .plan_clean()
        .await
}

#[tokio::test]
async fn test_table_plan_clean_reads_an_empty_previous_clean_as_none() {
    let (dir, clean) = copy_of_v9_cow();
    std::fs::write(&clean, b"").unwrap();
    let retained = ("hoodie.clean.commits.retained", "2");
    let incremental = plan_with(dir.path(), &[retained]).await.unwrap();
    let full = plan_with(
        dir.path(),
        &[retained, ("hoodie.clean.incremental.enabled", "false")],
    )
    .await
    .unwrap();
    assert!(incremental.as_ref().is_some_and(CleanerPlan::has_work));
    assert_eq!(incremental, full);
}

#[tokio::test]
async fn test_table_plan_clean_reads_a_corrupt_previous_clean_only_when_needed() {
    let (dir, clean) = copy_of_v9_cow();
    std::fs::write(&clean, b"not avro").unwrap();
    let retained = ("hoodie.clean.commits.retained", "2");
    // Neither file versions nor a full scan reads the previous clean.
    for options in [
        vec![("hoodie.clean.policy", "KEEP_LATEST_FILE_VERSIONS")],
        vec![retained, ("hoodie.clean.incremental.enabled", "false")],
    ] {
        let plan = plan_with(dir.path(), &options).await;
        assert!(plan.is_ok(), "{options:?}: {plan:?}");
    }
    // The commit cap reads it leniently, as Java does.
    let plan = plan_with(
        dir.path(),
        &[
            ("hoodie.clean.policy", "KEEP_LATEST_COMMITS"),
            ("hoodie.clean.incremental.enabled", "false"),
            ("hoodie.clean.max.commits.to.clean", "1"),
            retained,
        ],
    )
    .await;
    assert!(plan.is_ok(), "{plan:?}");
    // An incremental scan cannot plan without it.
    assert!(plan_with(dir.path(), &[retained]).await.is_err());
}

#[tokio::test]
async fn test_table_plan_clean_refuses_a_commit_completed_after_loading() {
    let (dir, _) = copy_of_v9_cow();
    let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let timeline = dir.path().join(".hoodie/timeline");
    let latest = std::fs::read_dir(&timeline)
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|name| name.ends_with(".commit") && name.contains('_'))
        .max()
        .unwrap();
    std::fs::copy(
        timeline.join(&latest),
        timeline.join("29991231000000000_29991231000000001.commit"),
    )
    .unwrap();
    let result = table.plan_clean().await;
    assert!(
        matches!(result, Err(CoreError::InvalidValue(ref m)) if m.contains("29991231000000000")),
        "{result:?}"
    );
}

#[tokio::test]
async fn test_table_plan_clean_refuses_a_commit_removed_after_loading() {
    let (dir, _) = copy_of_v9_cow();
    let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let timeline = dir.path().join(".hoodie/timeline");
    let mut commits: Vec<String> = std::fs::read_dir(&timeline)
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|name| name.ends_with(".commit") && name.contains('_'))
        .collect();
    commits.sort();
    // The latest commit, as a rollback removes it; the oldest stays listed,
    // so this cannot read as archival.
    let latest = commits.last().unwrap();
    std::fs::remove_file(timeline.join(latest)).unwrap();
    let (requested, _) = latest.split_once('_').unwrap();
    let result = table.plan_clean().await;
    assert!(
        matches!(result, Err(CoreError::InvalidValue(ref m)) if m.contains(requested) && m.contains("removed")),
        "{result:?}"
    );
}

/// The completed commit, deltacommit and replacecommit files of a layout 2
/// timeline, oldest first.
fn completed_commit_files(dir: &Path) -> Vec<String> {
    let mut commits: Vec<String> = std::fs::read_dir(dir.join(".hoodie/timeline"))
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|name| {
            name.contains('_')
                && [".commit", ".deltacommit", ".replacecommit"]
                    .iter()
                    .any(|action| name.ends_with(action))
        })
        .collect();
    commits.sort();
    commits
}

#[tokio::test]
async fn test_table_plan_clean_allows_commits_archived_after_loading() {
    let (dir, _) = copy_of_v9_cow();
    let table = Table::new_with_options(
        dir.path().to_str().unwrap(),
        [("hoodie.clean.commits.retained", "2")],
    )
    .await
    .unwrap();
    // Archival removes every file of the oldest instants; their slices are
    // superseded either way, so the plan still runs.
    let timeline = dir.path().join(".hoodie/timeline");
    let archived: Vec<String> = completed_commit_files(dir.path())
        .iter()
        .take(2)
        .map(|name| name.split('_').next().unwrap().to_string())
        .collect();
    for entry in std::fs::read_dir(&timeline).unwrap() {
        let name = entry.unwrap().file_name().into_string().unwrap();
        if archived.iter().any(|ts| name.starts_with(ts.as_str())) {
            std::fs::remove_file(timeline.join(name)).unwrap();
        }
    }
    let plan = table.plan_clean().await.unwrap();
    assert!(plan.is_some_and(|plan| plan.has_work()));
}

#[tokio::test]
async fn test_table_plan_clean_refuses_when_every_loaded_commit_is_gone() {
    let (dir, _) = copy_of_v9_cow();
    let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let timeline = dir.path().join(".hoodie/timeline");
    for name in completed_commit_files(dir.path()) {
        std::fs::remove_file(timeline.join(name)).unwrap();
    }
    assert!(completed_commit_files(dir.path()).is_empty());
    let result = table.plan_clean().await;
    assert!(
        matches!(result, Err(CoreError::InvalidValue(ref m)) if m.contains("removed")),
        "{result:?}"
    );
}

/// Java plans a clean with another pending, which runs first.
#[tokio::test]
async fn test_table_plan_clean_plans_with_a_pending_clean() {
    let (dir, _) = copy_of_v9_cow();
    let retained = ("hoodie.clean.commits.retained", "2");
    let alone = plan_with(dir.path(), &[retained]).await.unwrap();
    std::fs::write(
        dir.path()
            .join(".hoodie/timeline/29991231000000000.clean.requested"),
        b"",
    )
    .unwrap();
    let with_pending = plan_with(dir.path(), &[retained]).await.unwrap();
    assert!(alone.as_ref().is_some_and(CleanerPlan::has_work));
    assert_eq!(with_pending, alone);
}

#[tokio::test]
async fn test_table_plan_clean_on_table_without_commits_returns_none() {
    let table = Table::new(&hudi_test::SampleTable::V6Empty.path_to_cow())
        .await
        .unwrap();
    assert!(table.plan_clean().await.unwrap().is_none());
}

pub(super) fn copy_dir(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            std::fs::create_dir_all(&target).unwrap();
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}
