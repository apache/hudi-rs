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

//! Runners of one clustering that overtake each other, and reverts a crash
//! interrupts: what each may remove and what it must leave.

use super::*;
use crate::metadata::commit::HoodieCommitMetadata;
use crate::write::append::generate_instant_time;

/// A metadata table with only its files partition, so a clustering
/// writes one metadata log.
const FILES_ONLY: [(&str, &str); 2] = [
    ("hoodie.metadata.enable", "true"),
    ("hoodie.metadata.index.column.stats.enable", "false"),
];

/// A table whose clustering is scheduled, its rows, the instant, and the
/// path of that clustering's files partition log.
async fn scheduled_with_files_only(
    dir: &Path,
) -> (
    Vec<(String, String, i64, String)>,
    String,
    std::path::PathBuf,
) {
    let mut table = clusterable(dir, TableTypeValue::CopyOnWrite, &FILES_ONLY).await;
    let before = without_files(&snapshot(&table).await);
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let log = dir.join(format!(
        ".hoodie/metadata/files/.files-0000-0_{instant}.log.1_0-0-0"
    ));
    (before, instant, log)
}

/// A runner overtaken after its check before the metadata table writes,
/// as when it stalls there past its heartbeat's expiry, cannot replace the
/// log the runner that completed the instant stored under it.
#[tokio::test]
async fn test_run_clustering_overtaken_after_its_check_keeps_the_winners_metadata_log() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let (before, instant, log) = scheduled_with_files_only(dir.path()).await;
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
                let path = Path::new(&uri).join(crate::write::heartbeat::heartbeat_path(&instant));
                std::fs::remove_file(path).unwrap();
                let mut other = Table::new(&uri).await.unwrap();
                other.run_clustering(&instant, None).await.unwrap();
                *winner_log.lock().unwrap() = Some(std::fs::read(&log).unwrap());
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
    assert!(error.to_string().contains("already exists"), "{error}");
    let winner_log = winner_log.lock().unwrap().clone().unwrap();
    assert_eq!(std::fs::read(&log).unwrap(), winner_log);

    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
    assert_eq!(data_files_of(dir.path(), &instant).len(), 2);
    assert!(pending_timestamps(&dir.path().join(".hoodie/timeline")).is_empty());
}

/// A runner whose heartbeat expired while another claimed the instant
/// again, refused when that runner's metadata log is already stored,
/// leaves that runner's heartbeat file, so a third cannot claim the
/// instant while it runs.
#[tokio::test]
async fn test_run_clustering_expired_leaves_the_heartbeat_of_the_runner_holding_it() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let (_, instant, log) = scheduled_with_files_only(dir.path()).await;
    let heartbeat = dir
        .path()
        .join(crate::write::heartbeat::heartbeat_path(&instant));
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let holder = Arc::new(tokio::sync::Mutex::new(None));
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
            let (instant, heartbeats, heartbeat, uri, log, holder) = (
                instant.clone(),
                heartbeats.clone(),
                heartbeat.clone(),
                uri.clone(),
                log.clone(),
                holder.clone(),
            );
            async move {
                // This runner stalls past its expiry, and another claims
                // the instant and stores its log under it.
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.expire_for_test(&instant);
                std::fs::remove_file(&heartbeat).unwrap();
                let other = Table::new(&uri).await.unwrap();
                crate::write::rollback::claim_pending_clustering(&other, &instant)
                    .await
                    .unwrap();
                std::fs::write(&log, b"theirs").unwrap();
                *holder.lock().await = Some(other);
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
    assert!(error.to_string().contains("already exists"), "{error}");
    assert!(heartbeat.exists(), "the other runner's heartbeat stays");
    assert_eq!(std::fs::read(&log).unwrap(), b"theirs");

    let mut third = Table::new(&uri).await.unwrap();
    let refused = third.run_clustering(&instant, None).await.unwrap_err();
    assert!(
        matches!(refused, CoreError::WriteConflict { .. }),
        "{refused}"
    );
    assert!(holder.lock().await.is_some());
}

/// A run dropped after its heartbeat expired and another runner claimed
/// the instant leaves that runner's heartbeat file, and its handle then
/// judges the instant by that file, so its next run is refused rather
/// than rolling back the other runner's work.
#[tokio::test]
async fn test_run_clustering_dropped_after_expiry_reads_the_new_claim_as_live() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let (_, instant, _) = scheduled_with_files_only(dir.path()).await;
    let heartbeat = dir
        .path()
        .join(crate::write::heartbeat::heartbeat_path(&instant));
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let holder = Arc::new(tokio::sync::Mutex::new(None));
    let (claimed_tx, claimed_rx) = tokio::sync::oneshot::channel::<()>();
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| location.as_ref().ends_with(&format!("_{instant}.parquet"))
        },
        Box::pin({
            let (instant, heartbeats, heartbeat, uri, holder) = (
                instant.clone(),
                heartbeats.clone(),
                heartbeat.clone(),
                uri.clone(),
                holder.clone(),
            );
            async move {
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.expire_for_test(&instant);
                std::fs::remove_file(&heartbeat).unwrap();
                let other = Table::new(&uri).await.unwrap();
                crate::write::rollback::claim_pending_clustering(&other, &instant)
                    .await
                    .unwrap();
                *holder.lock().await = Some(other);
                claimed_tx.send(()).unwrap();
                std::future::pending::<()>().await;
            }
        }),
    );
    let mut stalled = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    *heartbeats.lock().unwrap() = Some(stalled.heartbeats.clone());
    tokio::select! {
        result = stalled.run_clustering(&instant, None) => panic!("the run ended: {result:?}"),
        claimed = claimed_rx => claimed.unwrap(),
    }
    assert!(!store.is_armed());
    assert!(heartbeat.exists(), "the other runner's heartbeat stays");

    let refused = stalled.run_clustering(&instant, None).await.unwrap_err();
    assert!(
        matches!(refused, CoreError::WriteConflict { .. }),
        "{refused}"
    );
    assert!(heartbeat.exists());
    assert!(holder.lock().await.is_some());
}

/// A claim waits for this handle's stop of a dropped run of the instant
/// before it takes the table lock, so a slow stop holds up no other
/// writer. Tokio's clock is paused, so time moves only as the test waits.
#[tokio::test(start_paused = true)]
async fn test_claim_waits_for_a_pending_stop_outside_the_table_lock() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let instant = instant.as_str();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let store = crate::storage::fault::BeforeRequestStore::before_delete(
        Arc::new(object_store::local::LocalFileSystem::new()),
        |location| location.as_ref().contains("/.hoodie/.heartbeat/"),
        Box::pin(async move {
            let _ = release_rx.await;
        }),
    );
    let storage = table.file_system_view.storage.clone();
    let gated = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store.clone(),
        storage.hudi_configs.clone(),
    );
    let settings =
        crate::write::heartbeat::HeartbeatSettings::from_configs(&table.hudi_configs).unwrap();
    table
        .heartbeats
        .start(gated, instant, settings, None)
        .await
        .unwrap();
    // Dropped: its stop waits on the gated delete.
    table.heartbeats.abandon(instant);

    let claim = crate::write::rollback::claim_pending_clustering(&table, instant);
    let other_writer = async {
        let lease = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            crate::write::lock::lock_provider_for(&table).lock(),
        )
        .await
        .expect("the table lock is free while the claim waits")
        .unwrap();
        drop(lease);
        release_tx.send(()).unwrap();
    };
    let (claimed, ()) = tokio::join!(claim, other_writer);
    assert!(!store.is_armed());
    // The stop deleted the dropped run's heartbeat, so the claim takes it.
    claimed.unwrap();
}

/// A runner refused for one metadata log, after it stored others the
/// runner holding the instant does not write, removes those, so that
/// runner's delta commit does not take them in.
#[tokio::test]
async fn test_run_clustering_refused_for_a_metadata_log_removes_the_others_it_stored() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        &[("hoodie.metadata.enable", "true")],
    )
    .await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let metadata = dir.path().join(".hoodie/metadata");
    let log = metadata.join(format!("files/.files-0000-0_{instant}.log.1_0-0-0"));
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
            let log = log.clone();
            async move {
                std::fs::write(&log, b"theirs").unwrap();
            }
        }),
    );
    let mut runner = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    let error = runner.run_clustering(&instant, None).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(error.to_string().contains("already exists"), "{error}");
    assert_eq!(std::fs::read(&log).unwrap(), b"theirs");
    let suffix = format!("_{instant}.log.1_0-0-0");
    let logs: Vec<_> = walkdir_logs(&metadata)
        .into_iter()
        .filter(|path| path.to_string_lossy().ends_with(&suffix))
        .collect();
    assert_eq!(logs, vec![log]);
}

/// Every log the completed metadata delta commit of `instant` names in its
/// write stats is on storage: a refused runner removed none of them.
fn assert_metadata_commit_logs_exist(dir: &Path, instant: &str) {
    let metadata = dir.join(".hoodie/metadata");
    let timeline = metadata.join(".hoodie/timeline");
    let completed = std::fs::read_dir(&timeline)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .find(|name| name.starts_with(&format!("{instant}_")) && name.ends_with(".deltacommit"))
        .unwrap_or_else(|| panic!("no completed metadata delta commit of {instant}"));
    let commit =
        HoodieCommitMetadata::from_avro_bytes(&std::fs::read(timeline.join(completed)).unwrap())
            .unwrap();
    let paths: Vec<String> = commit
        .partition_to_write_stats
        .unwrap_or_default()
        .into_values()
        .flatten()
        .filter_map(|stat| stat.path)
        .collect();
    assert!(!paths.is_empty());
    for path in paths {
        assert!(
            metadata.join(&path).exists(),
            "the metadata commit names missing {path}"
        );
    }
}

/// A runner refused for one metadata log after it stored the others, where
/// the runner that overtook it meanwhile rolled those back and stored its
/// own at the same paths, leaves that runner's logs. With `same_bytes`,
/// the winner's partition stats log holds exactly the bytes the refused
/// runner stored there, as it does whenever the file name bounds of the
/// two attempts agree, since partition stats records carry no file name.
async fn refused_runner_keeps_the_winners_logs(same_bytes: bool) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        &[("hoodie.metadata.enable", "true")],
    )
    .await;
    let before = without_files(&snapshot(&table).await);
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let metadata = dir.path().join(".hoodie/metadata");
    let suffix = format!("_{instant}.log.1_0-0-0");
    // The stalled runner's logs other than the files partition's, which it
    // is held up at: two column stats shards and one partition stats log.
    let other_logs = {
        let (metadata, suffix) = (metadata.clone(), suffix.clone());
        move || -> Vec<std::path::PathBuf> {
            let mut logs: Vec<_> = walkdir_logs(&metadata)
                .into_iter()
                .filter(|path| {
                    let path = path.to_string_lossy();
                    !path.contains("/files/") && path.ends_with(&suffix)
                })
                .collect();
            logs.sort();
            logs
        }
    };
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let winner_logs = Arc::new(std::sync::Mutex::new(None));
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
            let (instant, heartbeats, uri, winner_logs, other_logs) = (
                instant.clone(),
                heartbeats.clone(),
                uri.clone(),
                winner_logs.clone(),
                other_logs.clone(),
            );
            async move {
                // Every other log of the stalled runner is stored first,
                // so the winner rolls each back and stores its own there.
                let mut waited = 0;
                let stored = || {
                    let logs = other_logs();
                    let stats = |name: &str| {
                        logs.iter()
                            .filter(|log| log.to_string_lossy().contains(name))
                            .count()
                    };
                    stats("/column_stats/") == 2 && stats("/partition_stats/") == 1
                };
                while !stored() {
                    assert!(waited < 1000, "stored only {:?}", other_logs());
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    waited += 1;
                }
                let partition_stats = other_logs()
                    .into_iter()
                    .find(|log| log.to_string_lossy().contains("/partition_stats/"))
                    .unwrap();
                let refused_bytes = std::fs::read(&partition_stats).unwrap();
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.release(&instant);
                let path = Path::new(&uri).join(crate::write::heartbeat::heartbeat_path(&instant));
                std::fs::remove_file(path).unwrap();
                let mut other = Table::new(&uri).await.unwrap();
                other.run_clustering(&instant, None).await.unwrap();
                if same_bytes {
                    std::fs::write(&partition_stats, &refused_bytes).unwrap();
                }
                let logs: Vec<_> = other_logs()
                    .into_iter()
                    .map(|log| {
                        let bytes = std::fs::read(&log).unwrap();
                        (log, bytes)
                    })
                    .collect();
                *winner_logs.lock().unwrap() = Some(logs);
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
    assert!(error.to_string().contains("already exists"), "{error}");
    let winner_logs = winner_logs.lock().unwrap().clone().unwrap();
    assert!(
        winner_logs
            .iter()
            .any(|(log, _)| log.to_string_lossy().contains("/partition_stats/")),
        "{winner_logs:?}"
    );
    assert_metadata_commit_logs_exist(dir.path(), &instant);
    for (log, bytes) in &winner_logs {
        assert_eq!(&std::fs::read(log).unwrap(), bytes, "{log:?}");
    }

    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
    assert_eq!(data_files_of(dir.path(), &instant).len(), 2);
    assert!(pending_timestamps(&dir.path().join(".hoodie/timeline")).is_empty());
}

#[tokio::test]
async fn test_run_clustering_refused_for_a_metadata_log_keeps_the_winners_logs_at_their_paths() {
    refused_runner_keeps_the_winners_logs(false).await;
}

#[tokio::test]
async fn test_run_clustering_refused_for_a_metadata_log_keeps_a_winners_log_with_its_own_bytes() {
    refused_runner_keeps_the_winners_logs(true).await;
}

/// A runner refused for a metadata log while another runner holds the
/// instant, before that runner completes it, removes none of the logs at
/// its paths: that runner rolled this one's back when it claimed the
/// instant, so even a log with the very bytes this runner stored is that
/// runner's.
#[tokio::test]
async fn test_run_clustering_refused_while_another_runner_holds_it_keeps_the_logs() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        &[("hoodie.metadata.enable", "true")],
    )
    .await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let metadata = dir.path().join(".hoodie/metadata");
    let files_log = metadata.join(format!("files/.files-0000-0_{instant}.log.1_0-0-0"));
    let partition_stats_log = metadata.join(format!(
        "partition_stats/.partition-stats-0000-0_{instant}.log.1_0-0-0"
    ));
    let heartbeat = dir
        .path()
        .join(crate::write::heartbeat::heartbeat_path(&instant));
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let held_bytes = Arc::new(std::sync::Mutex::new(None));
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
            let (instant, heartbeats, held_bytes) =
                (instant.clone(), heartbeats.clone(), held_bytes.clone());
            let (files_log, partition_stats_log, heartbeat) = (
                files_log.clone(),
                partition_stats_log.clone(),
                heartbeat.clone(),
            );
            async move {
                let mut waited = 0;
                while !partition_stats_log.exists() {
                    assert!(waited < 1000, "the partition stats log was not stored");
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    waited += 1;
                }
                // Another runner claims the instant after the stalled
                // runner's heartbeat expired, rolls its partition stats
                // log back and stores the same bytes there, and its files
                // log, and is still running.
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.release(&instant);
                std::fs::write(&heartbeat, b"").unwrap();
                let bytes = std::fs::read(&partition_stats_log).unwrap();
                std::fs::remove_file(&partition_stats_log).unwrap();
                std::fs::write(&partition_stats_log, &bytes).unwrap();
                std::fs::write(&files_log, b"theirs").unwrap();
                *held_bytes.lock().unwrap() = Some(bytes);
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
    assert!(error.to_string().contains("already exists"), "{error}");
    let bytes = held_bytes.lock().unwrap().clone().unwrap();
    assert_eq!(std::fs::read(&partition_stats_log).unwrap(), bytes);
    assert_eq!(std::fs::read(&files_log).unwrap(), b"theirs");
    assert!(heartbeat.exists(), "the holder's heartbeat is left");
}

/// A clusterable copy-on-write table with the metadata table on, and the
/// instant of a clustering scheduled on it.
async fn scheduled_clustering(dir: &Path) -> (Table, String) {
    let mut table = clusterable(
        dir,
        TableTypeValue::CopyOnWrite,
        &[("hoodie.metadata.enable", "true")],
    )
    .await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    (table, instant)
}

/// A log of `instant` that a runner the completing one overtook stored
/// while that runner ran, under a name the completing runner never writes
/// (a shard beyond the table's would break routing for every reader, so
/// another log version of a shard stands in): its completion removes it
/// rather than committing it.
#[tokio::test]
async fn test_run_clustering_removes_a_stale_runners_log_its_commit_does_not_name() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let (table, instant) = scheduled_clustering(dir.path()).await;
    let before = without_files(&snapshot(&table).await);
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
    let mut running = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    running.run_clustering(&instant, None).await.unwrap();
    assert!(!store.is_armed());
    assert!(!stray.exists(), "the stale log was committed");
    assert_metadata_commit_logs_exist(dir.path(), &instant);
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
}

/// A runner whose heartbeat expired stores a column stats log after the
/// runner that took the instant over completed it, in a file group that
/// runner never wrote, and is then refused for its files log: it removes
/// that log, which the completed instant would otherwise hand to readers,
/// and leaves every log the completed delta commit names.
#[tokio::test]
async fn test_run_clustering_refused_after_a_takeover_removes_its_uncommitted_log() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let (table, instant) = scheduled_clustering(dir.path()).await;
    let before = without_files(&snapshot(&table).await);
    let metadata = dir.path().join(".hoodie/metadata");
    let column_stats_logs = {
        let (metadata, suffix) = (metadata.clone(), format!("_{instant}.log.1_0-0-0"));
        move || -> Vec<std::path::PathBuf> {
            let mut logs: Vec<_> = walkdir_logs(&metadata.join("column_stats"))
                .into_iter()
                .filter(|path| path.to_string_lossy().ends_with(&suffix))
                .collect();
            logs.sort();
            logs
        }
    };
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
            let (instant, heartbeats, uri, uncommitted, metadata) = (
                instant.clone(),
                heartbeats.clone(),
                uri.clone(),
                uncommitted.clone(),
                metadata.clone(),
            );
            async move {
                let mut waited = 0;
                while column_stats_logs().len() < 2
                    || walkdir_logs(&metadata.join("partition_stats")).is_empty()
                {
                    assert!(waited < 1000, "stored only {:?}", column_stats_logs());
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    waited += 1;
                }
                let log = column_stats_logs().remove(0);
                let stalled_bytes = std::fs::read(&log).unwrap();
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.release(&instant);
                std::fs::remove_file(
                    Path::new(&uri).join(crate::write::heartbeat::heartbeat_path(&instant)),
                )
                .unwrap();
                let mut other = Table::new(&uri).await.unwrap();
                other.run_clustering(&instant, None).await.unwrap();
                // The other runner never wrote this file group: its log
                // and its write stat go, and the stalled runner's log
                // lands there after the instant completed.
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
                let mut commit =
                    HoodieCommitMetadata::from_avro_bytes(&std::fs::read(&completed).unwrap())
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
                *uncommitted.lock().unwrap() = Some(log);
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
    assert!(error.to_string().contains("already exists"), "{error}");
    let log = uncommitted.lock().unwrap().clone().unwrap();
    assert!(!log.exists(), "the uncommitted log {log:?} is left");
    assert_metadata_commit_logs_exist(dir.path(), &instant);
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
}

/// A completing runner that cannot remove a stray file of its instant fails
/// as a refusal does: the data files it wrote go and its heartbeat stops,
/// so the next run rolls the instant back at once.
#[tokio::test]
async fn test_run_clustering_failing_to_remove_a_stray_file_removes_what_it_wrote() {
    for data_file in [false, true] {
        fails_to_remove_a_stray_file(data_file).await;
    }
}

async fn fails_to_remove_a_stray_file(data_file: bool) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let (_table, instant) = scheduled_clustering(dir.path()).await;
    let stray = dir.path().join(if data_file {
        format!("city=sf/stray_{instant}.parquet")
    } else {
        format!(".hoodie/metadata/column_stats/.col-stats-0000-0_{instant}.log.2_1-0-1")
    });
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(crate::storage::fault::DeleteFails(
            Arc::new(object_store::local::LocalFileSystem::new()),
            |path| path.ends_with(".log.2_1-0-1") || path.contains("/stray_"),
        )),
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
                std::fs::write(&stray, b"stale runner's").unwrap();
            }
        }),
    );
    let mut running = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    running.run_clustering(&instant, None).await.unwrap_err();
    assert!(!store.is_armed());
    assert_eq!(
        data_files_of(dir.path(), &instant).len(),
        usize::from(data_file)
    );
    assert!(
        !dir.path()
            .join(crate::write::heartbeat::heartbeat_path(&instant))
            .exists()
    );
    assert!(
        pending_timestamps(&dir.path().join(".hoodie/timeline")).contains(&instant),
        "the instant stays pending for the next run"
    );
}

/// A runner whose heartbeat expired, whose files log landed before the
/// runner that took the instant over claimed it, stores a column stats log
/// after that runner completed, in a file group it never wrote, and is
/// refused under the completion lock: it removes that log and leaves
/// every log the completed delta commit names.
#[tokio::test]
async fn test_run_clustering_refused_at_completion_after_a_takeover_removes_its_uncommitted_log() {
    ends_after_a_takeover_at_its_column_stats_log(false).await;
}

/// The same runner, failing to store the index definitions before it takes the
/// completion lock.
#[tokio::test]
async fn test_run_clustering_failing_at_its_index_definitions_after_a_takeover_removes_its_log() {
    ends_after_a_takeover_at_its_column_stats_log(true).await;
}

/// See the two tests above; the index definitions put fails when
/// `definitions_fail`.
async fn ends_after_a_takeover_at_its_column_stats_log(definitions_fail: bool) {
    use crate::storage::fault::{FaultyPutStore, PutFault};
    use crate::write::metadata::DEFAULT_INDEX_DEFINITION_PATH;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let (table, instant) = scheduled_clustering(dir.path()).await;
    let before = without_files(&snapshot(&table).await);
    let metadata = dir.path().join(".hoodie/metadata");
    let suffix = format!("_{instant}.log.1_0-0-0");
    let held = Arc::new(std::sync::Mutex::new(None::<String>));
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let definitions = FaultyPutStore::new_for_any_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        PutFault::NotLanded,
        |location| location.as_ref().ends_with(DEFAULT_INDEX_DEFINITION_PATH),
    );
    if definitions_fail {
        // Gone, so the run stores it again.
        std::fs::remove_file(dir.path().join(DEFAULT_INDEX_DEFINITION_PATH)).unwrap();
    }
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        definitions.clone(),
        {
            let (held, suffix) = (held.clone(), suffix.clone());
            move |location| {
                let path = location.as_ref();
                let hit = path.contains("/column_stats/") && path.ends_with(&suffix);
                if hit {
                    held.lock().unwrap().get_or_insert_with(|| path.to_string());
                }
                hit
            }
        },
        Box::pin({
            let (instant, heartbeats, uri, held, metadata, suffix) = (
                instant.clone(),
                heartbeats.clone(),
                uri.clone(),
                held.clone(),
                metadata.clone(),
                suffix.clone(),
            );
            async move {
                let held_name = held
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap()
                    .rsplit('/')
                    .next()
                    .unwrap()
                    .to_string();
                // Every other log of the stalled runner lands first, its
                // files log included, so it is refused only at completion.
                let others = || {
                    walkdir_logs(&metadata)
                        .into_iter()
                        .filter(|log| {
                            let log = log.to_string_lossy();
                            log.ends_with(&suffix) && !log.ends_with(&held_name)
                        })
                        .collect::<Vec<_>>()
                };
                let landed = || {
                    let logs = others();
                    let count = |partition: &str| {
                        logs.iter()
                            .filter(|log| log.to_string_lossy().contains(partition))
                            .count()
                    };
                    count("/files/") == 1
                        && count("/partition_stats/") == 1
                        && count("/column_stats/") == 1
                };
                let mut waited = 0;
                while !landed() {
                    assert!(waited < 1000, "stored only {:?}", others());
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    waited += 1;
                }
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.release(&instant);
                std::fs::remove_file(
                    Path::new(&uri).join(crate::write::heartbeat::heartbeat_path(&instant)),
                )
                .unwrap();
                let mut other = Table::new(&uri).await.unwrap();
                other.run_clustering(&instant, None).await.unwrap();
                // The other runner never wrote the held file group: its log
                // and write stat go, so the stalled put lands there.
                let log = metadata.join("column_stats").join(&held_name);
                let _ = std::fs::remove_file(&log);
                let relative = format!("column_stats/{held_name}");
                let timeline = metadata.join(".hoodie/timeline");
                let completed = std::fs::read_dir(&timeline)
                    .unwrap()
                    .map(|entry| entry.unwrap().path())
                    .find(|path| {
                        let name = path.file_name().unwrap().to_string_lossy();
                        name.starts_with(&format!("{instant}_")) && name.ends_with(".deltacommit")
                    })
                    .unwrap();
                let mut commit =
                    HoodieCommitMetadata::from_avro_bytes(&std::fs::read(&completed).unwrap())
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
    assert_eq!(definitions.is_armed(), !definitions_fail);
    assert_eq!(
        error.to_string().contains("completed it already"),
        !definitions_fail,
        "{error}"
    );
    let held_name = held.lock().unwrap().clone().unwrap();
    let log = metadata
        .join("column_stats")
        .join(held_name.rsplit('/').next().unwrap());
    assert!(!log.exists(), "the uncommitted log {log:?} is left");
    assert_metadata_commit_logs_exist(dir.path(), &instant);
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
}

fn walkdir_logs(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else {
                found.push(path);
            }
        }
    }
    found
}

/// A runner whose heartbeat expired, refused while another runner that
/// claimed the instant again has written its metadata table logs and not
/// yet committed, leaves those logs and that runner's heartbeat, and the
/// other runner completes.
#[tokio::test]
async fn test_run_clustering_expired_keeps_the_metadata_logs_of_the_runner_holding_it() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let (before, instant, log) = scheduled_with_files_only(dir.path()).await;
    let heartbeat = dir
        .path()
        .join(crate::write::heartbeat::heartbeat_path(&instant));

    // The other runner pauses before its metadata delta commit completes.
    let (paused_tx, paused_rx) = tokio::sync::oneshot::channel::<()>();
    let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
    let other_store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| {
                let location = location.as_ref();
                let name = location.rsplit('/').next().unwrap_or_default();
                location.contains("/.hoodie/metadata/.hoodie/timeline/")
                    && name.starts_with(&format!("{instant}_"))
                    && name.ends_with(".deltacommit")
            }
        },
        Box::pin(async move {
            paused_tx.send(()).unwrap();
            go_rx.await.unwrap();
        }),
    );
    let mut other = crate::table::builder::TableBuilder::from_base_uri(&uri)
        .with_object_store(other_store)
        .build()
        .await
        .unwrap();
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let other_run = Arc::new(std::sync::Mutex::new(None));
    let other_log = Arc::new(std::sync::Mutex::new(None));
    // This runner stalls past its heartbeat's expiry before a data file.
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let instant = instant.clone();
            move |location| location.as_ref().ends_with(&format!("_{instant}.parquet"))
        },
        Box::pin({
            let (instant, heartbeats, heartbeat, other_run, log, other_log) = (
                instant.clone(),
                heartbeats.clone(),
                heartbeat.clone(),
                other_run.clone(),
                log.clone(),
                other_log.clone(),
            );
            async move {
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.expire_for_test(&instant);
                std::fs::remove_file(&heartbeat).unwrap();
                let run = tokio::spawn(async move { other.run_clustering(&instant, None).await });
                *other_run.lock().unwrap() = Some(run);
                paused_rx.await.unwrap();
                *other_log.lock().unwrap() = Some(std::fs::read(&log).unwrap());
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
    assert!(error.to_string().contains("heartbeat expired"), "{error}");
    let other_log = other_log.lock().unwrap().clone().unwrap();
    assert_eq!(std::fs::read(&log).unwrap(), other_log);
    assert!(heartbeat.exists(), "the other runner's heartbeat stays");

    go_tx.send(()).unwrap();
    let run = other_run.lock().unwrap().take().unwrap();
    let result = run.await.unwrap().unwrap();
    assert_eq!(result.requested_time.as_deref(), Some(instant.as_str()));
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
    assert_eq!(data_files_of(dir.path(), &instant).len(), 2);
    assert!(pending_timestamps(&dir.path().join(".hoodie/timeline")).is_empty());
}

/// A revert whose rollback crashed before it completed is resumed on the
/// same rollback instant, and the clustering then runs.
#[tokio::test]
async fn test_cluster_resumes_a_crashed_revert_of_a_clustering() {
    use crate::storage::fault::{FaultyPutStore, PutFault};
    let dir = tempfile::tempdir().unwrap();
    let (before, crashed) = crashed_clustering(dir.path(), CrashPoint::DataFile, &[]).await;
    let crashed_files = data_files_of(dir.path(), &crashed);
    let store = FaultyPutStore::new(
        Arc::new(object_store::local::LocalFileSystem::new()),
        PutFault::NotLanded,
        |location| {
            let name = location.as_ref().rsplit('/').next().unwrap_or_default();
            name.contains('_') && name.ends_with(".rollback")
        },
    );
    let mut reverting =
        crate::table::builder::TableBuilder::from_base_uri(dir.path().to_str().unwrap())
            .with_object_store(store.clone())
            .build()
            .await
            .unwrap();
    reverting
        .cluster(&ClusteringOptions::default())
        .await
        .unwrap_err();
    assert!(!store.is_armed());
    let pending_rollback = timeline_names(dir.path())
        .into_iter()
        .find_map(|f| f.strip_suffix(".rollback.inflight").map(str::to_string))
        .unwrap();

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let result = table.cluster(&ClusteringOptions::default()).await.unwrap();
    assert_eq!(result.requested_time.as_deref(), Some(crashed.as_str()));
    let rollbacks = completed_rollbacks_of(dir.path(), &crashed);
    assert_eq!(rollbacks, 1);
    assert!(timeline_names(dir.path()).iter().any(|name| {
        name.starts_with(&format!("{pending_rollback}_")) && name.ends_with(".rollback")
    }));
    assert_recovered(&table, dir.path(), &crashed, &before, &crashed_files).await;
}

/// A revert that crashed after its rollback completed and before it
/// deleted the inflight file leaves the clustering inflight: the next run
/// rolls it back again, as Java does, then runs it.
#[tokio::test]
async fn test_cluster_rolls_back_again_a_clustering_whose_revert_left_it_inflight() {
    use crate::storage::fault::{FaultyPutStore, PutFault};
    let dir = tempfile::tempdir().unwrap();
    let (before, crashed) = crashed_clustering(dir.path(), CrashPoint::DataFile, &[]).await;
    let crashed_files = data_files_of(dir.path(), &crashed);
    let markers = dir.path().join(format!(".hoodie/.temp/{crashed}"));
    let saved_markers: Vec<(std::path::PathBuf, Vec<u8>)> = std::fs::read_dir(&markers)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            let bytes = std::fs::read(&path).unwrap();
            (path, bytes)
        })
        .collect();
    // The run after the revert fails at once, leaving the state a crash
    // right after the rollback completed leaves, once the inflight file
    // and the markers are back.
    let store = FaultyPutStore::new(
        Arc::new(object_store::local::LocalFileSystem::new()),
        PutFault::NotLanded,
        |location| location.as_ref().ends_with(".clustering.inflight"),
    );
    let mut reverting =
        crate::table::builder::TableBuilder::from_base_uri(dir.path().to_str().unwrap())
            .with_object_store(store.clone())
            .build()
            .await
            .unwrap();
    reverting
        .cluster(&ClusteringOptions::default())
        .await
        .unwrap_err();
    assert!(!store.is_armed());
    assert_eq!(completed_rollbacks_of(dir.path(), &crashed), 1);
    let inflight = dir
        .path()
        .join(format!(".hoodie/timeline/{crashed}.clustering.inflight"));
    std::fs::write(&inflight, b"").unwrap();
    std::fs::create_dir_all(&markers).unwrap();
    for (path, bytes) in saved_markers {
        std::fs::write(path, bytes).unwrap();
    }

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let result = table.cluster(&ClusteringOptions::default()).await.unwrap();
    assert_eq!(result.requested_time.as_deref(), Some(crashed.as_str()));
    assert_eq!(completed_rollbacks_of(dir.path(), &crashed), 2);
    assert_recovered(&table, dir.path(), &crashed, &before, &crashed_files).await;
}

/// Store a rollback of the clustering `crashed` that never completed, as a
/// crash while it deleted `files` or the clustering's timeline files leaves it,
/// and return its instant.
async fn leave_pending_rollback(path: &Path, crashed: &str, files: &[String]) -> String {
    use crate::metadata::rollback::{HoodieInstantInfo, HoodieRollbackPlan, HoodieRollbackRequest};
    let base = url::Url::from_directory_path(path).unwrap();
    let requests = files
        .iter()
        .map(|file| {
            let (partition, name) = file.split_once('/').unwrap();
            HoodieRollbackRequest {
                partition_path: partition.to_string(),
                file_id: Some(name.split('_').next().unwrap().to_string()),
                latest_base_instant: Some(crashed.to_string()),
                files_to_be_deleted: vec![format!("{base}{file}")],
                log_blocks_to_be_deleted: Some(HashMap::new()),
            }
        })
        .collect();
    let plan = HoodieRollbackPlan {
        instant_to_rollback: Some(HoodieInstantInfo {
            commit_time: crashed.to_string(),
            action: "clustering".to_string(),
        }),
        rollback_requests: Some(requests),
        version: Some(1),
    };
    let timeline = path.join(".hoodie/timeline");
    let rollback = generate_instant_time("local").await;
    std::fs::write(
        timeline.join(format!("{rollback}.rollback.requested")),
        plan.to_avro_bytes().unwrap(),
    )
    .unwrap();
    std::fs::write(timeline.join(format!("{rollback}.rollback.inflight")), b"").unwrap();
    rollback
}

/// A rollback of a clustering that also deleted the clustering's plan,
/// and crashed before it completed, is finished by the next clustering:
/// nothing runs that clustering again to resume it otherwise.
#[tokio::test]
async fn test_cluster_finishes_the_rollback_of_a_clustering_whose_plan_is_gone() {
    finishes_the_rollback_without_a_plan(&["inflight", "requested"], None).await;
    // A clustering left inflight without its plan cannot run again either.
    finishes_the_rollback_without_a_plan(&["requested"], None).await;
}

/// The same, once the run finishing the rollback failed to delete the inflight
/// file, or deleted it and failed to store the completed rollback.
#[tokio::test]
async fn test_cluster_finishes_the_rollback_of_a_planless_clustering_interrupted_again() {
    use crate::storage::fault::{DeleteFails, FaultyPutStore, PutFault};
    let local = || Arc::new(object_store::local::LocalFileSystem::new());
    let delete_fails = Arc::new(DeleteFails(local(), |path| {
        path.ends_with(".clustering.inflight")
    }));
    finishes_the_rollback_without_a_plan(&["requested"], Some(delete_fails)).await;
    let put_fails = FaultyPutStore::new(local(), PutFault::NotLanded, |location| {
        location.as_ref().ends_with(".rollback")
    });
    finishes_the_rollback_without_a_plan(&["requested"], Some(put_fails)).await;
}

/// Two handles that both find such a rollback complete it once.
#[tokio::test]
async fn test_two_handles_finish_the_rollback_of_a_planless_clustering_once() {
    let dir = tempfile::tempdir().unwrap();
    let (_, crashed) = crashed_clustering(dir.path(), CrashPoint::DataFile, &[]).await;
    let files = data_files_of(dir.path(), &crashed);
    leave_pending_rollback(dir.path(), &crashed, &files).await;
    let timeline = dir.path().join(".hoodie/timeline");
    for state in ["inflight", "requested"] {
        std::fs::remove_file(timeline.join(format!("{crashed}.clustering.{state}"))).unwrap();
    }
    let uri = dir.path().to_str().unwrap();
    let (one, two) = (
        Table::new(uri).await.unwrap(),
        Table::new(uri).await.unwrap(),
    );
    let (one, two) = tokio::join!(
        crate::write::rollback::resume_orphaned_clustering_rollbacks(&one),
        crate::write::rollback::resume_orphaned_clustering_rollbacks(&two)
    );
    one.unwrap();
    two.unwrap();
    assert_eq!(completed_rollbacks_of(dir.path(), &crashed), 1);
    assert!(data_files_of(dir.path(), &crashed).is_empty());
}

async fn finishes_the_rollback_without_a_plan(
    deleted: &[&str],
    interrupting: Option<Arc<dyn object_store::ObjectStore>>,
) {
    let dir = tempfile::tempdir().unwrap();
    let (before, crashed) = crashed_clustering(dir.path(), CrashPoint::DataFile, &[]).await;
    let crashed_files = data_files_of(dir.path(), &crashed);
    let timeline = dir.path().join(".hoodie/timeline");
    let rollback = leave_pending_rollback(dir.path(), &crashed, &crashed_files).await;
    for state in deleted {
        std::fs::remove_file(timeline.join(format!("{crashed}.clustering.{state}"))).unwrap();
    }

    let uri = dir.path().to_str().unwrap();
    if let Some(store) = interrupting {
        open_over(uri, store)
            .await
            .cluster(&ClusteringOptions::default())
            .await
            .unwrap_err();
    }
    let mut table = Table::new(uri).await.unwrap();
    let result = table.cluster(&ClusteringOptions::default()).await.unwrap();
    let rollbacks = completed_rollbacks_of(dir.path(), &crashed);
    assert_eq!(rollbacks, 1);
    assert!(
        timeline_names(dir.path()).iter().any(|name| {
            name.starts_with(&format!("{rollback}_")) && name.ends_with(".rollback")
        })
    );
    assert!(data_files_of(dir.path(), &crashed).is_empty());
    // The plan is gone, so a clustering planned anew replaces the groups.
    let clustering = result.requested_time.unwrap();
    assert_ne!(clustering, crashed);
    assert_eq!(result.num_new_file_groups, 2);
    assert_eq!(without_files(&snapshot(&table).await), before);
    table.upsert([batch(&[("a", "sf", 9)])]).await.unwrap();
    let rows = |rows: Vec<(String, String, i64, String)>| -> Vec<_> {
        rows.into_iter().map(|row| (row.0, row.2)).collect()
    };
    let mut expected = rows(before);
    expected.iter_mut().find(|row| row.0 == "a").unwrap().1 = 9;
    assert_eq!(rows(without_files(&snapshot(&table).await)), expected);
    assert!(pending_timestamps(&timeline).is_empty());
}

/// A table at `uri` over `store` whose clusterings rewrite one group at a time.
async fn open_over(uri: &str, store: Arc<dyn object_store::ObjectStore>) -> Table {
    crate::table::builder::TableBuilder::from_base_uri(uri)
        .with_option("hoodie.write.task.parallelism", "1")
        .with_object_store(store)
        .build()
        .await
        .unwrap()
}

/// A runner stalls past its heartbeat's expiry between its claim and its
/// revert, while another claims the clustering, writes it and is about to store
/// its replacecommit: the stalled runner is refused and deletes nothing of the
/// other's.
#[tokio::test]
async fn test_run_clustering_expired_before_its_revert_keeps_the_winners_files() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let before = without_files(&snapshot(&table).await);
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let winner = Arc::new(std::sync::Mutex::new(None));
    let (committing_tx, committing_rx) = tokio::sync::oneshot::channel::<()>();
    let (commit_tx, commit_rx) = tokio::sync::oneshot::channel::<()>();
    let store = crate::storage::fault::BeforeRequestStore::before_get(
        Arc::new(object_store::local::LocalFileSystem::new()),
        {
            let plan = format!("{instant}.clustering.requested");
            move |location| location.as_ref().ends_with(&plan)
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
                stalled.expire_for_test(&instant);
                std::fs::remove_file(
                    Path::new(&uri).join(crate::write::heartbeat::heartbeat_path(&instant)),
                )
                .unwrap();
                let committing = crate::storage::fault::BeforeRequestStore::before_put(
                    Arc::new(object_store::local::LocalFileSystem::new()),
                    |location| location.as_ref().ends_with(".replacecommit"),
                    Box::pin(async move {
                        committing_tx.send(()).unwrap();
                        commit_rx.await.unwrap();
                    }),
                );
                *winner.lock().unwrap() = Some(tokio::spawn(async move {
                    let mut other = open_over(&uri, committing).await;
                    other.run_clustering(&instant, None).await
                }));
                committing_rx.await.unwrap();
            }
        }),
    );
    let mut stalled = open_over(&uri, store.clone()).await;
    *heartbeats.lock().unwrap() = Some(stalled.heartbeats.clone());
    let mut run = tokio::spawn({
        let instant = instant.clone();
        async move { stalled.run_clustering(&instant, None).await }
    });
    // The winner commits under the table lock, so the stalled runner either
    // waits for it or, taking no lock, ends first.
    let ended = tokio::time::timeout(std::time::Duration::from_secs(1), &mut run).await;
    commit_tx.send(()).unwrap();
    let winner = winner.lock().unwrap().take().unwrap();
    winner.await.unwrap().unwrap();
    let error = match ended {
        Ok(run) => run,
        Err(_) => run.await,
    }
    .unwrap()
    .unwrap_err();
    assert!(!store.is_armed());
    assert!(matches!(error, CoreError::WriteConflict { .. }), "{error}");
    assert_eq!(data_files_of(dir.path(), &instant).len(), 2);
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
}

/// A runner whose heartbeat expires while it reverts a crashed clustering,
/// after it planned the rollback, deletes nothing; the next run finishes that
/// rollback and runs the clustering.
#[tokio::test]
async fn test_run_clustering_expired_during_its_revert_deletes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let (before, crashed) = crashed_clustering(dir.path(), CrashPoint::DataFile, &[]).await;
    let crashed_files = data_files_of(dir.path(), &crashed);
    assert!(!crashed_files.is_empty());
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let store = crate::storage::fault::BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        |location| location.as_ref().ends_with(".rollback.inflight"),
        Box::pin({
            let (crashed, heartbeats) = (crashed.clone(), heartbeats.clone());
            let lock = crate::write::lock::lock_provider_for(&Table::new(&uri).await.unwrap());
            async move {
                let taken =
                    tokio::time::timeout(std::time::Duration::from_millis(100), lock.lock()).await;
                assert!(taken.is_err(), "the revert holds the table lock");
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.expire_for_test(&crashed);
            }
        }),
    );
    let mut stalled = open_over(&uri, store.clone()).await;
    *heartbeats.lock().unwrap() = Some(stalled.heartbeats.clone());
    let error = stalled.run_clustering(&crashed, None).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(matches!(error, CoreError::WriteConflict { .. }), "{error}");
    assert_eq!(data_files_of(dir.path(), &crashed), crashed_files);

    std::fs::remove_file(
        dir.path()
            .join(crate::write::heartbeat::heartbeat_path(&crashed)),
    )
    .unwrap();
    let mut table = Table::new(&uri).await.unwrap();
    table.run_clustering(&crashed, None).await.unwrap();
    assert_recovered(&table, dir.path(), &crashed, &before, &crashed_files).await;
}

/// A runner stalls past its heartbeat's expiry before it stores its markers;
/// another takes the clustering over, and fails with one data file stored. The
/// stalled runner's markers do not replace the other's, so the next run finds
/// that file and removes it.
#[tokio::test]
async fn test_run_clustering_overtaken_before_its_markers_keeps_the_others_markers() {
    use crate::storage::fault::{BeforeRequestStore, FaultyPutStore, PutFault};
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let before = without_files(&snapshot(&table).await);
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let data_puts = BeforeRequestStore::before_put(
        Arc::new(object_store::local::LocalFileSystem::new()),
        |location| location.as_ref().ends_with(".parquet"),
        Box::pin(async {}),
    );
    let store = BeforeRequestStore::before_put(
        data_puts.clone(),
        {
            let markers = format!("/.temp/{instant}/MARKERS");
            move |location| {
                location.as_ref().contains(&markers) && !location.as_ref().ends_with(".type")
            }
        },
        Box::pin({
            let (instant, heartbeats, uri) = (instant.clone(), heartbeats.clone(), uri.clone());
            async move {
                let stalled: Arc<crate::write::heartbeat::HeartbeatClient> =
                    heartbeats.lock().unwrap().clone().unwrap();
                stalled.expire_for_test(&instant);
                std::fs::remove_file(
                    Path::new(&uri).join(crate::write::heartbeat::heartbeat_path(&instant)),
                )
                .unwrap();
                let puts = std::sync::atomic::AtomicUsize::new(0);
                let suffix = format!("_{instant}.parquet");
                let failing = FaultyPutStore::new_for_any_put(
                    Arc::new(object_store::local::LocalFileSystem::new()),
                    PutFault::NotLanded,
                    move |location| {
                        location.as_ref().ends_with(&suffix)
                            && puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1
                    },
                );
                let mut other = open_over(&uri, failing.clone()).await;
                other.run_clustering(&instant, None).await.unwrap_err();
                assert!(!failing.is_armed());
                assert_eq!(data_files_of(Path::new(&uri), &instant).len(), 1);
            }
        }),
    );
    let mut stalled = open_over(&uri, store.clone()).await;
    *heartbeats.lock().unwrap() = Some(stalled.heartbeats.clone());
    let error = stalled.run_clustering(&instant, None).await.unwrap_err();
    assert!(!store.is_armed());
    assert!(matches!(error, CoreError::WriteConflict { .. }), "{error}");
    assert!(data_puts.is_armed(), "the overtaken runner put a data file");

    let mut table = Table::new(&uri).await.unwrap();
    table.run_clustering(&instant, None).await.unwrap();
    assert_eq!(data_files_of(dir.path(), &instant).len(), 2);
    // Listed from storage, where a file no commit names would show.
    let listed = Table::new_with_options(&uri, [("hoodie.metadata.enable", "false")])
        .await
        .unwrap();
    assert_eq!(without_files(&snapshot(&listed).await), before);
    let markers = dir.path().join(format!(".hoodie/.temp/{instant}"));
    let left = std::fs::read_dir(markers).map_or(0, |entries| entries.count());
    assert_eq!(left, 0, "markers left");
}

/// A clone of a handle claims a clustering its overtaken run is cleaning up
/// after: the run's end leaves the clone's heartbeat, so no third runner takes
/// the instant and reverts the clone's files. A run that lost its heartbeat
/// anyway neither reverts nor starts the clustering.
#[tokio::test]
async fn test_run_clustering_overtaken_by_a_clone_leaves_the_clones_heartbeat() {
    use crate::storage::fault::BeforeRequestStore;
    use crate::write::rollback::{claim_pending_clustering, revert_clustering_to_requested};
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &[]).await;
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let heartbeat = dir
        .path()
        .join(crate::write::heartbeat::heartbeat_path(&instant));
    let clone = Arc::new(std::sync::Mutex::new(None::<Table>));
    let is_data_file = {
        let suffix = format!("_{instant}.parquet");
        move |location: &object_store::path::Path| location.as_ref().ends_with(&suffix)
    };
    let claiming = BeforeRequestStore::before_delete(
        Arc::new(object_store::local::LocalFileSystem::new()),
        is_data_file.clone(),
        Box::pin({
            let (clone, instant) = (clone.clone(), instant.clone());
            async move {
                let runner = clone.lock().unwrap().clone().unwrap();
                claim_pending_clustering(&runner, &instant).await.unwrap();
            }
        }),
    );
    let store = BeforeRequestStore::before_put(
        claiming.clone(),
        is_data_file,
        Box::pin({
            let (clone, instant, heartbeat) = (clone.clone(), instant.clone(), heartbeat.clone());
            async move {
                let runner = clone.lock().unwrap().clone().unwrap();
                runner.heartbeats.expire_for_test(&instant);
                std::fs::remove_file(heartbeat).unwrap();
            }
        }),
    );
    let mut stalled = open_over(&uri, store).await;
    *clone.lock().unwrap() = Some(stalled.clone());
    let error = stalled.run_clustering(&instant, None).await.unwrap_err();
    assert!(!claiming.is_armed());
    assert!(matches!(error, CoreError::WriteConflict { .. }), "{error}");

    assert!(heartbeat.exists(), "the clone's heartbeat is left");
    let third = Table::new(&uri).await.unwrap();
    let refused = claim_pending_clustering(&third, &instant).await;
    assert!(
        matches!(refused, Err(CoreError::WriteConflict { .. })),
        "{refused:?}"
    );
    let runner = clone.lock().unwrap().take().unwrap();
    runner.heartbeats.stop(&instant).await;
    for lost in [
        revert_clustering_to_requested(&runner, &instant).await,
        crate::write::table_service::start(&runner, &instant, Action::Clustering).await,
    ] {
        assert!(
            matches!(lost, Err(CoreError::WriteConflict { .. })),
            "{lost:?}"
        );
    }
}

/// A put of an overtaken runner lands after the takeover rolled that runner
/// back and before the winner completes, and the runner is dropped before it
/// removes the file: the winner removes it, as a reader that lists storage
/// would otherwise return its rows twice.
#[tokio::test]
async fn test_run_clustering_removes_a_dropped_runners_file_before_it_completes() {
    use crate::storage::fault::BeforeRequestStore;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let options = [("hoodie.metadata.enable", "false")];
    let mut table = clusterable(dir.path(), TableTypeValue::CopyOnWrite, &options).await;
    let before = without_files(&snapshot(&table).await);
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let is_data_file =
        |location: &object_store::path::Path| location.as_ref().ends_with(".parquet");
    let local = || Arc::new(object_store::local::LocalFileSystem::new());
    let heartbeats = Arc::new(std::sync::Mutex::new(None));
    let winner = Arc::new(std::sync::Mutex::new(None));
    let (writing_tx, writing_rx) = tokio::sync::oneshot::channel::<()>();
    let (write_tx, write_rx) = tokio::sync::oneshot::channel::<()>();
    let (removing_tx, removing_rx) = tokio::sync::oneshot::channel::<()>();
    let removing = BeforeRequestStore::before_delete(
        local(),
        is_data_file,
        Box::pin(async move {
            removing_tx.send(()).unwrap();
            futures::future::pending::<()>().await
        }),
    );
    let gated = BeforeRequestStore::before_put(
        local(),
        is_data_file,
        Box::pin(async move {
            writing_tx.send(()).unwrap();
            write_rx.await.unwrap();
        }),
    );
    let store = BeforeRequestStore::before_put(
        removing,
        is_data_file,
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
                stalled.expire_for_test(&instant);
                std::fs::remove_file(
                    Path::new(&uri).join(crate::write::heartbeat::heartbeat_path(&instant)),
                )
                .unwrap();
                *winner.lock().unwrap() = Some(tokio::spawn(async move {
                    open_over(&uri, gated)
                        .await
                        .run_clustering(&instant, None)
                        .await
                }));
                writing_rx.await.unwrap();
            }
        }),
    );
    let mut stalled = open_over(&uri, store).await;
    *heartbeats.lock().unwrap() = Some(stalled.heartbeats.clone());
    let run = tokio::spawn({
        let instant = instant.clone();
        async move { stalled.run_clustering(&instant, None).await }
    });
    removing_rx.await.unwrap();
    run.abort();
    assert!(run.await.unwrap_err().is_cancelled());
    assert_eq!(data_files_of(dir.path(), &instant).len(), 1);

    write_tx.send(()).unwrap();
    let winner = winner.lock().unwrap().take().unwrap();
    winner.await.unwrap().unwrap();
    assert_eq!(data_files_of(dir.path(), &instant).len(), 2);
    let table = Table::new(&uri).await.unwrap();
    assert_eq!(without_files(&snapshot(&table).await), before);
}

/// A rollback that deleted its clustering's inflight file and crashed before it
/// completed leaves the clustering requested. The runner that claims it finishes
/// that rollback and keeps its own heartbeat, so no other runner takes the
/// clustering and rolls back a file the runner then commits.
#[tokio::test]
async fn test_run_clustering_finishing_a_rollback_of_a_requested_one_keeps_its_heartbeat() {
    use crate::write::rollback::{claim_pending_clustering, revert_clustering_to_requested};
    for (table_type, metadata) in [
        (TableTypeValue::CopyOnWrite, "true"),
        (TableTypeValue::CopyOnWrite, "false"),
        (TableTypeValue::MergeOnRead, "true"),
        (TableTypeValue::MergeOnRead, "false"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let options = [("hoodie.metadata.enable", metadata)];
        let mut table = clusterable(dir.path(), table_type.clone(), &options).await;
        let before = without_files(&snapshot(&table).await);
        let instant = table
            .schedule_clustering(&ClusteringOptions::default())
            .await
            .unwrap()
            .unwrap();
        leave_pending_rollback(dir.path(), &instant, &[]).await;

        let claimed = Arc::new(std::sync::Mutex::new(None));
        let puts = std::sync::atomic::AtomicUsize::new(0);
        let suffix = format!("_{instant}.parquet");
        let store = crate::storage::fault::BeforeRequestStore::before_put(
            Arc::new(object_store::local::LocalFileSystem::new()),
            move |location| {
                location.as_ref().ends_with(&suffix)
                    && puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1
            },
            Box::pin({
                let (instant, uri, claimed) = (instant.clone(), uri.clone(), claimed.clone());
                async move {
                    let other = Table::new(&uri).await.unwrap();
                    let claim = claim_pending_clustering(&other, &instant).await;
                    if claim.is_ok() {
                        revert_clustering_to_requested(&other, &instant)
                            .await
                            .unwrap();
                        crate::write::table_service::start(&other, &instant, Action::Clustering)
                            .await
                            .unwrap();
                    }
                    *claimed.lock().unwrap() = Some(claim);
                }
            }),
        );
        let mut running = open_over(&uri, store).await;
        running.run_clustering(&instant, None).await.unwrap();

        assert_eq!(completed_rollbacks_of(dir.path(), &instant), 1);
        assert_eq!(data_files_of(dir.path(), &instant).len(), 2);
        let table = Table::new(&uri).await.unwrap();
        assert_eq!(without_files(&snapshot(&table).await), before);
        let claimed = claimed.lock().unwrap().take().unwrap();
        assert!(
            matches!(claimed, Err(CoreError::WriteConflict { .. })),
            "{table_type:?} {metadata}: {claimed:?}"
        );
    }
}

/// A stray file in a planned partition whose rows are all deleted, so the
/// clustering writes none there, is removed like any other.
#[tokio::test]
async fn test_run_clustering_removes_a_stray_file_where_it_writes_no_rows() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = clusterable(dir.path(), TableTypeValue::MergeOnRead, &[]).await;
    table.delete("city = 'ny'").await.unwrap();
    let before = without_files(&snapshot(&table).await);
    let instant = table
        .schedule_clustering(&ClusteringOptions::default())
        .await
        .unwrap()
        .unwrap();
    let stray = dir.path().join(format!("city=ny/stray_{instant}.parquet"));
    std::fs::write(&stray, b"stale runner's").unwrap();
    let result = table.run_clustering(&instant, None).await.unwrap();
    assert_eq!(result.num_replaced_file_groups, 4);
    assert_eq!(result.num_new_file_groups, 1);
    assert!(!stray.exists());
    assert_eq!(without_files(&snapshot(&table).await), before);
}
