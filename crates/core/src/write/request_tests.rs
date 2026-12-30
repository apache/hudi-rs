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

//! The object store requests one commit makes, pinned per write verb.
//!
//! On an object store a commit's time is mostly its requests, and above all
//! the ones that wait for each other. Each test runs one commit on a small
//! table whose handle has already written, and asserts every request the
//! commit makes, by kind and by what it addresses, and how many of them form
//! the longest chain in which each starts after the one before it ended.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};

use crate::config::table::TableTypeValue;
use crate::index::{HoodieIndex, HoodieKey, RecordIndex};
use crate::storage::recording::{Request, RequestKind, record_all_storage_requests};
use crate::table::Table;
use crate::util::concurrency::fix_available_cores;

/// Long enough that two requests issued one after the other never overlap.
const DELAY: Duration = Duration::from_millis(10);

fn batch(ids: &[String], ts: i64) -> RecordBatch {
    batch_in(ids, ts, &vec!["sf"; ids.len()])
}

/// Rows of `ids` at `ts`, each in the city at its position in `cities`.
fn batch_in(ids: &[String], ts: i64, cities: &[&str]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("city", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(ids.to_vec())),
            Arc::new(Int64Array::from(vec![ts; ids.len()])),
            Arc::new(StringArray::from(cities.to_vec())),
        ],
    )
    .unwrap()
}

fn ids(range: std::ops::Range<usize>) -> Vec<String> {
    range.map(|i| format!("key-{i:04}")).collect()
}

/// The city of key `i` in a partitioned table: even keys in `sf`, odd in `nyc`.
fn city(i: usize) -> &'static str {
    if i.is_multiple_of(2) { "sf" } else { "nyc" }
}

/// Like [`batch`], with each key in its [`city`].
fn two_city_batch(range: std::ops::Range<usize>, ts: i64) -> RecordBatch {
    let cities: Vec<&str> = range.clone().map(city).collect();
    batch_in(&ids(range), ts, &cities)
}

/// What a request addresses, from its path.
fn target(path: &str) -> &'static str {
    let Some((_, in_hoodie)) = path.split_once("/.hoodie/") else {
        return if path.ends_with("/.hoodie") {
            "table .hoodie"
        } else {
            "data file"
        };
    };
    if let Some(in_metadata) = in_hoodie.strip_prefix("metadata/") {
        return match in_metadata.split('/').next().unwrap_or_default() {
            ".hoodie" if in_metadata.contains("/timeline") => "metadata timeline",
            ".hoodie" => "metadata .hoodie",
            "files" => "metadata files",
            "record_index" => "metadata record_index",
            "column_stats" => "metadata column_stats",
            "partition_stats" => "metadata partition_stats",
            _ => "metadata other",
        };
    }
    match in_hoodie.split('/').next().unwrap_or_default() {
        "metadata" => "metadata root",
        "timeline" if in_hoodie.contains("/history") => "timeline history",
        "timeline" => "timeline",
        ".temp" => "markers",
        ".heartbeat" => "heartbeat",
        "hoodie.properties" => "hoodie.properties",
        ".index_defs" => "index definitions",
        ".schema" => "schema history",
        _ => "table .hoodie",
    }
}

fn kind(request: &Request) -> &'static str {
    match request.kind {
        RequestKind::Get if request.head => "HEAD",
        RequestKind::Get => "GET",
        RequestKind::List => "LIST",
        RequestKind::Put => "PUT",
        RequestKind::Delete => "DELETE",
    }
}

/// Requests counted by kind and target, as `"KIND target" -> count`.
fn profile(requests: &[Request]) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for request in requests {
        *counts
            .entry(format!("{} {}", kind(request), target(&request.path)))
            .or_default() += 1;
    }
    counts
}

/// The longest chain of requests in which each starts after the one before
/// it ended: the round trips a commit waits for one after another.
fn serial_round_trips(requests: &[Request]) -> usize {
    let mut by_start: Vec<&Request> = requests.iter().collect();
    by_start.sort_by_key(|request| request.start);
    let mut depth = vec![0usize; by_start.len()];
    for i in 0..by_start.len() {
        let before = (0..i)
            .filter(|&j| by_start[j].end <= by_start[i].start)
            .map(|j| depth[j])
            .max()
            .unwrap_or(0);
        depth[i] = before + 1;
    }
    depth.into_iter().max().unwrap_or(0)
}

/// The most round trips the record index lookup waits for in one shard: its
/// base file and its log files.
fn record_index_shard_round_trips(requests: &[Request]) -> usize {
    let mut by_shard: BTreeMap<String, Vec<Request>> = BTreeMap::new();
    for request in requests {
        if request.kind != RequestKind::Get {
            continue;
        }
        let Some((_, file)) = request.path.split_once("/record_index/") else {
            continue;
        };
        let shard: String = file
            .trim_start_matches('.')
            .chars()
            .take("record-index-0000".len())
            .collect();
        by_shard.entry(shard).or_default().push(request.clone());
    }
    by_shard
        .values()
        .map(|shard| serial_round_trips(shard))
        .max()
        .unwrap_or(0)
}

/// The most requests in flight at once.
fn peak_in_flight(requests: &[Request]) -> usize {
    requests
        .iter()
        .map(|request| {
            requests
                .iter()
                .filter(|other| other.start <= request.start && request.start < other.end)
                .count()
        })
        .max()
        .unwrap_or(0)
}

fn expected(counts: &[(&str, usize)]) -> BTreeMap<String, usize> {
    counts
        .iter()
        .map(|(name, count)| (name.to_string(), *count))
        .collect()
}

/// An unpartitioned table with the default metadata table (files,
/// column_stats, record_index; partition_stats only comes with partitions)
/// that has taken a load and two commits, so the commit under test finds logs
/// in every metadata partition.
async fn written_table(dir: &std::path::Path, table_type: TableTypeValue) -> Table {
    written_table_with(dir, table_type, &[]).await
}

/// [`written_table`] created with `options`.
async fn written_table_with(
    dir: &std::path::Path,
    table_type: TableTypeValue,
    options: &[(&str, &str)],
) -> Table {
    let builder = Table::create(dir.to_str().unwrap());
    let mut table = options
        .iter()
        .fold(builder, |builder, (key, value)| {
            builder.with_option(*key, *value)
        })
        .with_table_name("t")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    // A table opens from one listing of its timeline only when that holds a
    // file the store stamped in a later second than `hoodie.properties`, as
    // any table but one just created does. The metadata table opens in every
    // write, so its timeline must be that much newer for the counts to hold.
    tokio::time::sleep(Duration::from_secs(1)).await;
    table.append([batch(&ids(0..100), 1)]).await.unwrap();
    table.upsert([batch(&ids(90..110), 2)]).await.unwrap();
    table
        .delete_keys(ids(0..5).into_iter().map(|record_key| HoodieKey {
            record_key,
            partition_path: String::new(),
        }))
        .await
        .unwrap();
    table
}

/// [`written_table`] partitioned by `city`, with its keys in both cities: the
/// metadata table then holds partition_stats too, and a write that updates
/// keys in both cities touches a file group in each partition.
async fn partitioned_written_table(dir: &std::path::Path, table_type: TableTypeValue) -> Table {
    let mut table = Table::create(dir.to_str().unwrap())
        .with_table_name("t")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    // See written_table.
    tokio::time::sleep(Duration::from_secs(1)).await;
    table.append([two_city_batch(0..100, 1)]).await.unwrap();
    table.upsert([two_city_batch(90..110, 2)]).await.unwrap();
    table
        .delete_keys((0..5).zip(ids(0..5)).map(|(i, record_key)| HoodieKey {
            record_key,
            partition_path: format!("city={}", city(i)),
        }))
        .await
        .unwrap();
    table
}

/// The requests of `commit`, run on a handle that has already written.
async fn requests_of<T>(
    table_type: TableTypeValue,
    commit: impl AsyncFnOnce(&mut Table) -> T,
) -> (T, Vec<Request>) {
    requests_on(async |dir| written_table(dir, table_type).await, commit).await
}

/// The requests of `commit`, run on the handle `setup` writes.
async fn requests_on<T>(
    setup: impl AsyncFnOnce(&std::path::Path) -> Table,
    commit: impl AsyncFnOnce(&mut Table) -> T,
) -> (T, Vec<Request>) {
    let recording = record_all_storage_requests(DELAY);
    // A write's concurrency follows the host's cores, and with it which of
    // its requests run together, so every test runs as on sixteen.
    let _cores = fix_available_cores(16);
    let dir = tempfile::tempdir().unwrap();
    let mut table = setup(dir.path()).await;
    // On the wall clock, two requests issued together stop overlapping when
    // the host stalls the second one for longer than the delay, as a loaded
    // CI runner does. Paused, the clock moves only while every task waits on a
    // timer, so each request takes exactly the delay and the work between
    // requests none: which requests overlap then follows from which wait for
    // which, whatever the host's speed.
    tokio::time::pause();
    let start = tokio::time::Instant::now().into_std();
    let out = commit(&mut table).await;
    tokio::time::resume();
    // Paused, the clock jumps to the heartbeat refresher's next tick whenever
    // the write waits on something other than a timer, such as a CPU permit
    // another test holds, so only the heartbeat's first put is counted.
    let mut heartbeats = std::collections::HashSet::new();
    let requests = recording
        .log
        .all_requests()
        .into_iter()
        .filter(|request| request.start >= start)
        .filter(|request| {
            request.kind != RequestKind::Put
                || target(&request.path) != "heartbeat"
                || heartbeats.insert(request.path.clone())
        })
        .collect();
    (out, requests)
}

/// The counts as [`expected`] takes them, for a failed assertion to show. With
/// `HUDI_REQUEST_TESTS_TRACE` set, every request follows in start order, with
/// its start and end in milliseconds.
fn report(name: &str, requests: &[Request]) -> String {
    let mut lines: Vec<String> = profile(requests)
        .into_iter()
        .map(|(target, count)| format!("            (\"{target}\", {count}),"))
        .collect();
    if std::env::var_os("HUDI_REQUEST_TESTS_TRACE").is_some() {
        let mut by_start: Vec<&Request> = requests.iter().collect();
        by_start.sort_by_key(|request| request.start);
        let origin = by_start.first().map(|request| request.start);
        for request in by_start {
            let since = |at: std::time::Instant| {
                origin.map_or(0, |origin| at.duration_since(origin).as_millis())
            };
            let path = request
                .path
                .split_once("/.hoodie/")
                .map_or(request.path.as_str(), |(_, in_hoodie)| in_hoodie);
            lines.push(format!(
                "{:>6} {:>6} {:<6} {path}",
                since(request.start),
                since(request.end),
                kind(request)
            ));
        }
    }
    format!(
        "{name}: {} requests, {} serial round trips\n{}",
        requests.len(),
        serial_round_trips(requests),
        lines.join("\n")
    )
}

async fn upsert(table: &mut Table) {
    // Ten updates and five inserts.
    let result = table.upsert([batch(&ids(100..115), 3)]).await.unwrap();
    assert_eq!((result.num_updates, result.num_inserts), (10, 5));
}

async fn delete(table: &mut Table) {
    let keys = ids(50..60).into_iter().map(|record_key| HoodieKey {
        record_key,
        partition_path: String::new(),
    });
    assert_eq!(table.delete_keys(keys).await.unwrap().num_deletes, 10);
}

#[tokio::test]
async fn test_merge_on_read_upsert_requests() {
    let ((), requests) = requests_of(TableTypeValue::MergeOnRead, upsert).await;
    let report = report("merge-on-read upsert", &requests);
    assert_eq!(
        profile(&requests),
        expected(&[
            ("DELETE markers", 2),
            ("GET index definitions", 1),
            ("GET metadata .hoodie", 1),
            ("GET metadata files", 4),
            ("GET metadata record_index", 35),
            ("LIST metadata column_stats", 1),
            ("LIST metadata files", 1),
            ("LIST metadata record_index", 1),
            ("LIST metadata timeline", 1),
            ("LIST schema history", 1),
            ("LIST timeline", 3),
            ("PUT data file", 2),
            ("PUT markers", 2),
            ("PUT metadata column_stats", 2),
            ("PUT metadata files", 1),
            ("PUT metadata record_index", 5),
            ("PUT metadata timeline", 3),
            ("PUT timeline", 3),
        ]),
        "{report}"
    );
    assert_eq!(serial_round_trips(&requests), 10, "{report}");
    // Each shard holds a base file and two or three logs. With a lookup
    // concurrency of one per core, every shard reads all its logs at once.
    assert_eq!(record_index_shard_round_trips(&requests), 2, "{report}");
}

/// Detecting other writers adds a heartbeat, stored and deleted, and a second
/// timeline listing: to a write verb, and, with the listing before its
/// heartbeat, to `start_commit`, which otherwise stores two files and lists the
/// timeline beside the second.
#[tokio::test]
async fn test_requests_of_detecting_other_writers() {
    use crate::write::heartbeat::DETECT_WRITERS;
    let of_detection = |requests: &[Request]| {
        let counts = profile(requests);
        [
            "LIST timeline",
            "PUT heartbeat",
            "DELETE heartbeat",
            "PUT timeline",
        ]
        .map(|kind| counts.get(kind).copied().unwrap_or(0))
    };
    for (options, upsert_counts, upsert_trips, start_counts, start_trips) in [
        (vec![], [3, 0, 0, 3], 10, [1, 0, 0, 2], 2),
        (vec![DETECT_WRITERS], [4, 1, 1, 3], 12, [2, 1, 0, 2], 5),
    ] {
        let open = async |dir: &std::path::Path| {
            written_table_with(dir, TableTypeValue::MergeOnRead, &options).await
        };
        let ((), upserted) = requests_on(open, upsert).await;
        let report_of = report("upsert", &upserted);
        assert_eq!(
            of_detection(&upserted),
            upsert_counts,
            "{options:?} {report_of}"
        );
        assert_eq!(
            serial_round_trips(&upserted),
            upsert_trips,
            "{options:?} {report_of}"
        );

        let ((), started) = requests_on(
            async |dir| {
                let table = Table::create(dir.to_str().unwrap())
                    .with_table_name("t")
                    .with_record_key_fields(["id"])
                    .with_metadata_table_enabled(false);
                let table = options
                    .iter()
                    .fold(table, |table, (key, value)| table.with_option(*key, *value));
                table.create().await.unwrap()
            },
            // The handle's own open instant does not count as another writer.
            async |table| {
                for _ in 0..2 {
                    table
                        .start_commit(crate::write::WriteOperationType::Insert)
                        .await
                        .unwrap();
                }
            },
        )
        .await;
        let report_of = report("start_commit", &started);
        assert_eq!(
            of_detection(&started),
            start_counts.map(|count| 2 * count),
            "{options:?} {report_of}"
        );
        assert_eq!(
            serial_round_trips(&started),
            2 * start_trips,
            "{options:?} {report_of}"
        );
        assert_eq!(
            started.len(),
            2 * start_counts.iter().sum::<usize>(),
            "{options:?} {report_of}"
        );
        if options.is_empty() {
            // A listing that starts before the requested file is stored can miss
            // another writer that misses this file in turn.
            let requests = |matches: fn(&Request) -> bool| {
                let mut found: Vec<&Request> =
                    started.iter().filter(|request| matches(request)).collect();
                found.sort_by_key(|request| request.start);
                found
            };
            let requested = requests(|request| request.path.ends_with(".requested"));
            let listings = requests(|request| request.kind == RequestKind::List);
            assert_eq!((requested.len(), listings.len()), (2, 2), "{report_of}");
            for (requested, listing) in requested.iter().zip(listings) {
                assert!(listing.start >= requested.end, "{report_of}");
            }
        }
    }
}

#[tokio::test]
async fn test_merge_on_read_delete_requests() {
    let ((), requests) = requests_of(TableTypeValue::MergeOnRead, delete).await;
    let report = report("merge-on-read delete", &requests);
    assert_eq!(
        profile(&requests),
        expected(&[
            ("DELETE markers", 2),
            ("GET metadata .hoodie", 1),
            ("GET metadata files", 4),
            ("GET metadata record_index", 35),
            ("LIST metadata column_stats", 1),
            ("LIST metadata files", 1),
            ("LIST metadata record_index", 1),
            ("LIST metadata timeline", 1),
            ("LIST schema history", 1),
            ("LIST timeline", 3),
            ("PUT data file", 1),
            ("PUT markers", 2),
            ("PUT metadata files", 1),
            ("PUT metadata record_index", 10),
            ("PUT metadata timeline", 3),
            ("PUT timeline", 3),
        ]),
        "{report}"
    );
    assert_eq!(serial_round_trips(&requests), 12, "{report}");
}

#[tokio::test]
async fn test_copy_on_write_upsert_requests() {
    let ((), requests) = requests_of(TableTypeValue::CopyOnWrite, upsert).await;
    let report = report("copy-on-write upsert", &requests);
    assert_eq!(
        profile(&requests),
        expected(&[
            ("DELETE markers", 2),
            ("GET data file", 3),
            ("GET index definitions", 1),
            ("GET metadata .hoodie", 1),
            ("GET metadata files", 4),
            ("GET metadata record_index", 35),
            ("LIST metadata column_stats", 1),
            ("LIST metadata files", 1),
            ("LIST metadata record_index", 1),
            ("LIST metadata timeline", 1),
            ("LIST schema history", 1),
            ("LIST timeline", 3),
            ("PUT data file", 1),
            ("PUT markers", 2),
            ("PUT metadata column_stats", 2),
            ("PUT metadata files", 1),
            ("PUT metadata record_index", 10),
            ("PUT metadata timeline", 3),
            ("PUT timeline", 3),
        ]),
        "{report}"
    );
    assert_eq!(serial_round_trips(&requests), 13, "{report}");
}

#[tokio::test]
async fn test_copy_on_write_delete_requests() {
    let ((), requests) = requests_of(TableTypeValue::CopyOnWrite, delete).await;
    let report = report("copy-on-write delete", &requests);
    assert_eq!(
        profile(&requests),
        expected(&[
            ("DELETE markers", 2),
            ("GET data file", 3),
            ("GET index definitions", 1),
            ("GET metadata .hoodie", 1),
            ("GET metadata files", 4),
            ("GET metadata record_index", 35),
            ("LIST metadata column_stats", 1),
            ("LIST metadata files", 1),
            ("LIST metadata record_index", 1),
            ("LIST metadata timeline", 1),
            ("LIST schema history", 1),
            ("LIST timeline", 3),
            ("PUT data file", 1),
            ("PUT markers", 2),
            ("PUT metadata column_stats", 2),
            ("PUT metadata files", 1),
            ("PUT metadata record_index", 10),
            ("PUT metadata timeline", 3),
            ("PUT timeline", 3),
        ]),
        "{report}"
    );
    assert_eq!(serial_round_trips(&requests), 13, "{report}");
}

/// A delete of no keys returns before it touches storage: it neither rolls
/// back failed writes nor requests an instant.
async fn assert_empty_delete_makes_no_requests(table_type: TableTypeValue) {
    let (result, requests) = requests_of(table_type, async |table| {
        table.delete_keys([]).await.unwrap().num_deletes
    })
    .await;
    assert_eq!(result, 0);
    assert_eq!(profile(&requests), expected(&[]), "{requests:?}");
}

#[tokio::test]
async fn test_merge_on_read_empty_delete_requests() {
    assert_empty_delete_makes_no_requests(TableTypeValue::MergeOnRead).await;
}

#[tokio::test]
async fn test_copy_on_write_empty_delete_requests() {
    assert_empty_delete_makes_no_requests(TableTypeValue::CopyOnWrite).await;
}

/// A delete that reaches two file groups puts their delete logs together.
#[tokio::test]
async fn test_merge_on_read_delete_puts_file_group_logs_together() {
    let ((), requests) = requests_of(TableTypeValue::MergeOnRead, async |table| {
        // Keys of the loaded file group and of the one the upsert added.
        let keys = [ids(50..55), ids(105..110)]
            .concat()
            .into_iter()
            .map(|record_key| HoodieKey {
                record_key,
                partition_path: String::new(),
            });
        assert_eq!(table.delete_keys(keys).await.unwrap().num_deletes, 10);
    })
    .await;
    let delete_logs: Vec<Request> = requests
        .into_iter()
        .filter(|r| r.kind == RequestKind::Put && target(&r.path) == "data file")
        .collect();
    assert_eq!(delete_logs.len(), 2, "{delete_logs:?}");
    assert_eq!(serial_round_trips(&delete_logs), 1, "{delete_logs:?}");
}

/// Creating a table puts each metadata partition's empty base files together,
/// after the partition's metadata file.
#[tokio::test]
async fn test_create_puts_metadata_partition_base_files_together() {
    let recording = record_all_storage_requests(DELAY);
    let _cores = fix_available_cores(16);
    let dir = tempfile::tempdir().unwrap();
    // See requests_on.
    tokio::time::pause();
    Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    tokio::time::resume();
    let requests = recording.log.all_requests();
    for (partition, shards) in [
        ("column_stats", 2),
        ("record_index", 10),
        ("partition_stats", 1),
    ] {
        let puts_in = |suffix: &str| -> Vec<Request> {
            requests
                .iter()
                .filter(|r| {
                    r.kind == RequestKind::Put
                        && target(&r.path) == format!("metadata {partition}")
                        && r.path.ends_with(suffix)
                })
                .cloned()
                .collect()
        };
        let base_files = puts_in(".hfile");
        assert_eq!(base_files.len(), shards, "{partition}: {base_files:?}");
        assert_eq!(
            serial_round_trips(&base_files),
            1,
            "{partition}: {base_files:?}"
        );
        let partition_metadata = puts_in(crate::table::partition::PARTITION_METAFIELD_PREFIX);
        assert_eq!(
            partition_metadata.len(),
            1,
            "{partition}: {partition_metadata:?}"
        );
        assert!(
            base_files
                .iter()
                .all(|file| file.start >= partition_metadata[0].end),
            "{partition}: {partition_metadata:?} then {base_files:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn test_rollback_batches_metadata_partition_listings_and_log_deletes() {
    let dir = tempfile::tempdir().unwrap();
    let recording = record_all_storage_requests(DELAY);
    let storage = crate::storage::Storage::new_with_base_url(
        url::Url::from_directory_path(dir.path()).unwrap(),
    )
    .unwrap();
    let partitions = ["files", "column_stats", "record_index", "partition_stats"];
    for partition in partitions {
        storage
            .put_file(
                &format!(".hoodie/metadata/{partition}/.id_123.log.1_0-0-0"),
                vec![1],
            )
            .await
            .unwrap();
    }
    let instant = ".hoodie/metadata/.hoodie/timeline/123.deltacommit.inflight";
    storage.put_file(instant, vec![1]).await.unwrap();

    // Count streams before the recorder splits them into individual deletes.
    let (store, counts) =
        crate::storage::counting::CountingObjectStore::new(storage.object_store.clone());
    let storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store,
        storage.hudi_configs.clone(),
    );
    super::rollback::rollback_orphan_mdt_writes(&storage, "123")
        .await
        .unwrap();
    assert_eq!(counts.delete_streams(), 2); // One log batch, then the instant.

    let lists: Vec<_> = partitions
        .iter()
        .map(|partition| {
            let mut lists = recording
                .log
                .matching(RequestKind::List, &format!("metadata/{partition}"));
            assert_eq!(lists.len(), 1, "{lists:?}");
            lists.pop().unwrap()
        })
        .collect();
    assert_eq!(serial_round_trips(&lists), 1, "{lists:?}");
    let deletes = recording.log.matching(RequestKind::Delete, "");
    assert_eq!(deletes.len(), partitions.len() + 1);
    let (instant_delete, logs) = deletes.split_last().unwrap();
    assert!(instant_delete.path.ends_with(instant));
    assert_eq!(serial_round_trips(logs), 1, "{logs:?}");
    let listings_done = lists.iter().map(|r| r.end).max().unwrap();
    assert!(logs.iter().all(|r| r.start >= listings_done), "{deletes:?}");
    let logs_done = logs.iter().map(|r| r.end).max().unwrap();
    assert!(instant_delete.start >= logs_done, "{deletes:?}");
}

#[tokio::test]
async fn test_rollback_metadata_log_delete_failure_preserves_instant_for_retry() {
    use crate::storage::{Storage, fault::DeleteFails};

    let dir = tempfile::tempdir().unwrap();
    let storage =
        Storage::new_with_base_url(url::Url::from_directory_path(dir.path()).unwrap()).unwrap();
    let a = ".hoodie/metadata/files/.a_123.log.1_0-0-0";
    let b = ".hoodie/metadata/files/.b_123.log.1_0-0-0";
    let inflight = ".hoodie/metadata/.hoodie/timeline/123.deltacommit.inflight";
    let requested = ".hoodie/metadata/.hoodie/timeline/123.deltacommit.requested";
    for path in [a, b, inflight, requested] {
        storage.put_file(path, vec![1]).await.unwrap();
    }
    // Listing order varies. Fail the first log so a fail-fast loop would leave both.
    static FAILED: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let failing = Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        Arc::new(DeleteFails(storage.object_store.clone(), |path| {
            path.contains("_123.log.") && FAILED.get_or_init(|| path.to_owned()) == path
        })),
        storage.hudi_configs.clone(),
    );
    assert!(
        super::rollback::rollback_orphan_mdt_writes(&failing, "123")
            .await
            .is_err()
    );
    let failed = FAILED.get().unwrap();
    for path in [a, b] {
        assert_eq!(
            storage.exists(path).await.unwrap(),
            failed.ends_with(path),
            "{path}"
        );
    }
    for path in [inflight, requested] {
        assert!(storage.exists(path).await.unwrap(), "{path}");
    }

    super::rollback::rollback_orphan_mdt_writes(&storage, "123")
        .await
        .unwrap();
    for path in [a, b, inflight, requested] {
        assert!(!storage.exists(path).await.unwrap(), "{path}");
    }
}

#[tokio::test]
async fn test_rollback_metadata_list_failure_preserves_instant() {
    use crate::storage::recording::record_storage_requests_failing_first_list_of;
    let dir = tempfile::tempdir().unwrap();
    let _recording = record_storage_requests_failing_first_list_of(DELAY, "metadata/files");
    let storage = crate::storage::Storage::new_with_base_url(
        url::Url::from_directory_path(dir.path()).unwrap(),
    )
    .unwrap();
    let instant = ".hoodie/metadata/.hoodie/timeline/123.deltacommit.inflight";
    let log = ".hoodie/metadata/column_stats/.id_123.log.1_0-0-0";
    storage
        .put_file(".hoodie/metadata/files/keep", vec![1])
        .await
        .unwrap();
    storage.put_file(instant, vec![1]).await.unwrap();
    storage.put_file(log, vec![1]).await.unwrap();
    assert!(
        super::rollback::rollback_orphan_mdt_writes(&storage, "123")
            .await
            .is_err()
    );
    assert!(storage.exists(instant).await.unwrap());
    assert!(storage.exists(log).await.unwrap());
    super::rollback::rollback_orphan_mdt_writes(&storage, "123")
        .await
        .unwrap();
    assert!(!storage.exists(log).await.unwrap());
    assert!(!storage.exists(instant).await.unwrap());
}

/// A write that finds a failed write lists the timeline again under the table
/// lock before rolling back, again after it reads the failed write's
/// heartbeat (since a write that completed meanwhile has deleted its heartbeat),
/// and again once it has rolled the failed write back (since the listing it
/// searched no longer holds).
#[tokio::test]
async fn test_write_after_failed_write_lists_the_timeline_again() {
    let timeline_lists = |requests: &[Request]| {
        requests
            .iter()
            .filter(|r| r.kind == RequestKind::List && target(&r.path) == "timeline")
            .count()
    };
    let ((), clean) = requests_of(TableTypeValue::MergeOnRead, upsert).await;

    let (failed, after_failure) = requests_of(TableTypeValue::MergeOnRead, async |table| {
        let failed = crate::write::append::generate_instant_time("local").await;
        let storage = table.file_system_view.storage.clone();
        for state in ["requested", "inflight"] {
            storage
                .put_file(
                    &format!(".hoodie/timeline/{failed}.deltacommit.{state}"),
                    Vec::<u8>::new(),
                )
                .await
                .unwrap();
        }
        upsert(table).await;
        assert!(!table.timeline.listed.pending.contains(&failed));
        assert_eq!(table.timeline.listed.rollbacks_and_restores.len(), 1);
        failed
    })
    .await;
    assert!(
        after_failure
            .iter()
            .any(|r| r.kind == RequestKind::Delete && r.path.contains(&failed)),
        "{after_failure:?}"
    );
    assert_eq!(timeline_lists(&after_failure), timeline_lists(&clean) + 3);
}

/// After its commit a write lists the data timeline once, to reload its
/// handle. It lists neither timeline to find that archival and metadata
/// compaction are not due, and still compacts the metadata table on the
/// write that reaches the threshold.
#[tokio::test]
async fn test_write_lists_for_metadata_compaction_only_when_due() {
    const MAX_DELTA_COMMITS: &str = "hoodie.metadata.compact.max.delta.commits";
    let recording = record_all_storage_requests(DELAY);
    let dir = tempfile::tempdir().unwrap();
    drop(written_table(dir.path(), TableTypeValue::MergeOnRead).await);
    let metadata_timeline = dir.path().join(".hoodie/metadata/.hoodie/timeline");
    let completed = |action: &str| {
        std::fs::read_dir(&metadata_timeline)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.contains('_') && name.ends_with(action))
            .count()
    };
    // Two more delta commits reach the threshold.
    let threshold = (completed(".deltacommit") + 2).to_string();
    let mut table = Table::new_with_options(
        dir.path().to_str().unwrap(),
        [(MAX_DELTA_COMMITS, threshold.as_str())],
    )
    .await
    .unwrap();

    let start = std::time::Instant::now();
    upsert(&mut table).await;
    assert_eq!(completed(".commit"), 0);
    let requests: Vec<Request> = recording
        .log
        .all_requests()
        .into_iter()
        .filter(|request| request.start >= start)
        .collect();
    let commit = requests
        .iter()
        .find(|r| {
            r.kind == RequestKind::Put
                && target(&r.path) == "timeline"
                && r.path.ends_with(".deltacommit")
        })
        .expect("the completed instant");
    let lists_after_commit: Vec<&'static str> = requests
        .iter()
        .filter(|r| r.kind == RequestKind::List && r.start >= commit.end)
        .map(|r| target(&r.path))
        .collect();
    assert_eq!(lists_after_commit, ["timeline"], "{requests:?}");

    delete(&mut table).await;
    assert_eq!(completed(".commit"), 1);
}

/// A due metadata compaction lists the metadata partitions together to plan
/// what it compacts, not one after another.
#[tokio::test]
async fn test_metadata_compaction_lists_partitions_together() {
    let (instant, requests) = requests_on(
        async |dir| {
            drop(written_table(dir, TableTypeValue::MergeOnRead).await);
            Table::new_with_options(
                dir.to_str().unwrap(),
                [("hoodie.metadata.compact.max.delta.commits", "1")],
            )
            .await
            .unwrap()
        },
        async |table| {
            crate::write::metadata_compaction::compact_metadata_table_if_needed(
                table,
                crate::write::metadata::DEFAULT_METADATA_HFILE_CODEC,
            )
            .await
            .unwrap()
            .expect("the compaction is due")
        },
    )
    .await;

    let report = report("metadata compaction", &requests);
    let plan = requests
        .iter()
        .find(|r| {
            r.kind == RequestKind::Put
                && r.path
                    .ends_with(&format!("/{instant}.compaction.requested"))
        })
        .expect("the compaction plan");
    let partitions = [
        "metadata column_stats",
        "metadata files",
        "metadata record_index",
    ];
    let lists: Vec<Request> = requests
        .iter()
        .filter(|r| r.kind == RequestKind::List && r.end <= plan.start)
        .filter(|r| partitions.contains(&target(&r.path)))
        .cloned()
        .collect();
    let mut listed: Vec<&str> = lists.iter().map(|r| target(&r.path)).collect();
    listed.sort_unstable();
    assert_eq!(listed, partitions, "{report}");
    assert_eq!(serial_round_trips(&lists), 1, "{report}");
}

/// With no write in progress nothing keeps a metadata partition's listing: a
/// handle that is not writing may be looking at a table others write.
#[tokio::test]
async fn test_metadata_partition_is_listed_each_time_outside_a_write() {
    let ((), requests) = requests_of(TableTypeValue::MergeOnRead, async |table| {
        for _ in 0..2 {
            let files = table
                .metadata_partition_files_for_write("record_index")
                .await
                .unwrap();
            assert!(files.is_some_and(|files| !files.is_empty()));
        }
    })
    .await;
    assert_eq!(
        profile(&requests),
        expected(&[("LIST metadata record_index", 2)])
    );
}

/// A compaction may run beside this process's writes, so after its commit it
/// lists both timelines to see whether archival or metadata compaction is
/// due, where a write goes by what it listed when it began.
#[tokio::test]
async fn test_compaction_lists_both_timelines_after_its_commit() {
    let (compacted, requests) = requests_of(TableTypeValue::MergeOnRead, async |table| {
        table.compact().await.unwrap()
    })
    .await;
    assert!(compacted.requested_time.is_some());
    let commit = requests
        .iter()
        .find(|r| {
            r.kind == RequestKind::Put
                && target(&r.path) == "timeline"
                && r.path.ends_with(".commit")
        })
        .expect("the completed compaction");
    let mut lists_after_commit: Vec<&'static str> = requests
        .iter()
        .filter(|r| r.kind == RequestKind::List && r.start >= commit.end)
        .map(|r| target(&r.path))
        .collect();
    lists_after_commit.sort_unstable();
    // Archival, the metadata compaction check, and the handle's reload.
    assert_eq!(
        lists_after_commit,
        ["metadata timeline", "timeline", "timeline"],
        "{requests:?}"
    );
}

/// A record index lookup reads at most `hoodie.read.file.slice.read.concurrency`
/// log files at once across all the shards it touches, in a write and through
/// the public lookup alike; unset, one per core, here four.
#[tokio::test]
async fn test_record_index_lookup_bounds_log_reads_in_flight() {
    const CONCURRENCY: &str = "hoodie.read.file.slice.read.concurrency";
    let recording = record_all_storage_requests(DELAY);
    let _cores = fix_available_cores(4);
    let keys: Vec<HoodieKey> = ids(0..110)
        .into_iter()
        .map(|record_key| HoodieKey {
            record_key,
            partition_path: String::new(),
        })
        .collect();
    for (concurrency, ceiling) in [(Some("2"), 2), (None, 4)] {
        let dir = tempfile::tempdir().unwrap();
        drop(written_table(dir.path(), TableTypeValue::MergeOnRead).await);
        let mut table = Table::new_with_options(
            dir.path().to_str().unwrap(),
            concurrency.map(|value| (CONCURRENCY, value)),
        )
        .await
        .unwrap();
        let log_reads_since = |start: std::time::Instant| -> Vec<Request> {
            recording
                .log
                .all_requests()
                .into_iter()
                .filter(|r| {
                    r.start >= start
                        && r.kind == RequestKind::Get
                        && !r.head
                        && r.path.contains("/record_index/.")
                        && r.path.contains(".log.")
                })
                .collect()
        };
        tokio::time::pause();
        let start = tokio::time::Instant::now().into_std();
        let found = RecordIndex.tag_location(&table, &keys).await.unwrap();
        assert_eq!(found.values().filter(|l| l.is_some()).count(), 105);
        let lookup = log_reads_since(start);
        let start = tokio::time::Instant::now().into_std();
        table.upsert([batch(&ids(0..110), 3)]).await.unwrap();
        let write = log_reads_since(start);
        tokio::time::resume();
        for (path, reads) in [("lookup", lookup), ("write", write)] {
            // Ten shards of two or three logs each, so the ceiling binds.
            assert!(reads.len() > 2 * ceiling, "{path}: {reads:?}");
            assert_eq!(
                peak_in_flight(&reads),
                ceiling,
                "{path} with {concurrency:?}: {reads:?}"
            );
        }
    }
}

/// With the metadata table disabled, a copy-on-write delete lists the data
/// files once to find its keys, and once more only when it rewrites a file
/// group that holds one.
#[tokio::test]
async fn test_copy_on_write_delete_without_metadata_table_lists_data_files() {
    let recording = record_all_storage_requests(DELAY);
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"])
        .with_metadata_table_enabled(false)
        .create()
        .await
        .unwrap();
    table.append([batch(&ids(0..100), 1)]).await.unwrap();
    for (stored, deletes, lists) in [(false, 0, 1), (true, 5, 2)] {
        let keys = if stored { ids(50..55) } else { ids(200..205) };
        let start = std::time::Instant::now();
        let result = table
            .delete_keys(keys.into_iter().map(|record_key| HoodieKey {
                record_key,
                partition_path: String::new(),
            }))
            .await
            .unwrap();
        assert_eq!(result.num_deletes, deletes);
        let requests: Vec<Request> = recording
            .log
            .all_requests()
            .into_iter()
            .filter(|r| r.start >= start)
            .collect();
        assert_eq!(
            profile(&requests).get("LIST data file").copied(),
            Some(lists),
            "{}",
            report("copy-on-write delete without metadata table", &requests)
        );
    }
}

/// A write whose future is dropped before it ends ends its write too: the
/// handle lists a metadata partition again rather than serve what the
/// dropped write listed, which a later commit may have changed.
#[tokio::test]
async fn test_dropped_write_ends_its_write() {
    let (dropped_at, requests) = requests_of(TableTypeValue::MergeOnRead, async |table| {
        // A few round trips into a write that takes many more.
        let dropped =
            tokio::time::timeout(5 * DELAY, table.upsert([batch(&ids(100..115), 3)])).await;
        assert!(dropped.is_err(), "the write finished before it was dropped");
        assert!(!table.write_in_progress());
        let dropped_at = tokio::time::Instant::now().into_std();
        for _ in 0..2 {
            let files = table
                .metadata_partition_files_for_write("record_index")
                .await
                .unwrap();
            assert!(files.is_some_and(|files| !files.is_empty()));
        }
        dropped_at
    })
    .await;
    let listed_after_drop = requests
        .iter()
        .filter(|r| r.start >= dropped_at)
        .filter(|r| r.kind == RequestKind::List && target(&r.path) == "metadata record_index")
        .count();
    assert_eq!(listed_after_drop, 2, "{requests:?}");
}

/// An append to a partition that already holds files reads those files'
/// column_stats for the partition's stats, from the listing of the
/// column_stats partition the write already took.
#[tokio::test]
async fn test_partitioned_append_requests() {
    let setup = async |dir: &std::path::Path| {
        let mut table = Table::create(dir.to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        // See written_table.
        tokio::time::sleep(Duration::from_secs(1)).await;
        table.append([batch(&ids(0..100), 1)]).await.unwrap();
        table
    };
    let (_, requests) = requests_on(setup, async |table| {
        table.append([batch(&ids(100..110), 2)]).await.unwrap()
    })
    .await;
    let report = report("partitioned append", &requests);
    assert_eq!(
        profile(&requests),
        expected(&[
            ("DELETE markers", 2),
            ("GET index definitions", 1),
            ("GET metadata .hoodie", 1),
            ("GET metadata column_stats", 4),
            ("GET metadata files", 2),
            ("HEAD data file", 1),
            ("LIST metadata column_stats", 1),
            ("LIST metadata files", 1),
            ("LIST metadata partition_stats", 1),
            ("LIST metadata record_index", 1),
            ("LIST metadata timeline", 1),
            ("LIST schema history", 1),
            ("LIST timeline", 3),
            ("PUT data file", 1),
            ("PUT markers", 2),
            ("PUT metadata column_stats", 2),
            ("PUT metadata files", 1),
            ("PUT metadata partition_stats", 1),
            ("PUT metadata record_index", 10),
            ("PUT metadata timeline", 3),
            ("PUT timeline", 3),
        ]),
        "{report}"
    );
    assert_eq!(serial_round_trips(&requests), 17, "{report}");
}

async fn partitioned_upsert(table: &mut Table) {
    // Ten updates, five in each city, and five inserts.
    let result = table.upsert([two_city_batch(100..115, 3)]).await.unwrap();
    assert_eq!((result.num_updates, result.num_inserts), (10, 5));
}

/// The partitions of the data files `requests` put.
fn partitions_put(requests: &[Request]) -> BTreeSet<&str> {
    requests
        .iter()
        .filter(|request| request.kind == RequestKind::Put && target(&request.path) == "data file")
        .filter_map(|request| {
            request
                .path
                .split('/')
                .find(|part| part.starts_with("city="))
        })
        .collect()
}

/// An upsert to a partitioned table updates a file group in each of two
/// partitions and also writes partition_stats.
#[tokio::test]
async fn test_partitioned_merge_on_read_upsert_requests() {
    let ((), requests) = requests_on(
        async |dir| partitioned_written_table(dir, TableTypeValue::MergeOnRead).await,
        partitioned_upsert,
    )
    .await;
    let report = report("partitioned merge-on-read upsert", &requests);
    assert_eq!(
        partitions_put(&requests),
        BTreeSet::from(["city=nyc", "city=sf"]),
        "{report}"
    );
    assert_eq!(
        profile(&requests),
        expected(&[
            ("DELETE markers", 2),
            ("GET index definitions", 1),
            ("GET metadata .hoodie", 1),
            ("GET metadata column_stats", 6),
            ("GET metadata files", 4),
            ("GET metadata record_index", 35),
            ("HEAD data file", 4),
            ("LIST metadata column_stats", 1),
            ("LIST metadata files", 1),
            ("LIST metadata partition_stats", 1),
            ("LIST metadata record_index", 1),
            ("LIST metadata timeline", 1),
            ("LIST schema history", 1),
            ("LIST timeline", 3),
            ("PUT data file", 4),
            ("PUT markers", 2),
            ("PUT metadata column_stats", 2),
            ("PUT metadata files", 1),
            ("PUT metadata partition_stats", 1),
            ("PUT metadata record_index", 5),
            ("PUT metadata timeline", 3),
            ("PUT timeline", 3),
        ]),
        "{report}"
    );
    assert_eq!(serial_round_trips(&requests), 18, "{report}");
}

/// The copy-on-write counterpart of
/// [`test_partitioned_merge_on_read_upsert_requests`].
#[tokio::test]
async fn test_partitioned_copy_on_write_upsert_requests() {
    let ((), requests) = requests_on(
        async |dir| partitioned_written_table(dir, TableTypeValue::CopyOnWrite).await,
        partitioned_upsert,
    )
    .await;
    let report = report("partitioned copy-on-write upsert", &requests);
    assert_eq!(
        partitions_put(&requests),
        BTreeSet::from(["city=nyc", "city=sf"]),
        "{report}"
    );
    assert_eq!(
        profile(&requests),
        expected(&[
            ("DELETE markers", 2),
            ("GET data file", 6),
            ("GET index definitions", 1),
            ("GET metadata .hoodie", 1),
            ("GET metadata files", 4),
            ("GET metadata record_index", 35),
            ("HEAD data file", 2),
            ("LIST metadata column_stats", 1),
            ("LIST metadata files", 1),
            ("LIST metadata partition_stats", 1),
            ("LIST metadata record_index", 1),
            ("LIST metadata timeline", 1),
            ("LIST schema history", 1),
            ("LIST timeline", 3),
            ("PUT data file", 2),
            ("PUT markers", 2),
            ("PUT metadata column_stats", 2),
            ("PUT metadata files", 1),
            ("PUT metadata partition_stats", 1),
            ("PUT metadata record_index", 10),
            ("PUT metadata timeline", 3),
            ("PUT timeline", 3),
        ]),
        "{report}"
    );
    assert_eq!(serial_round_trips(&requests), 16, "{report}");
}

/// The requests of a staged commit of `files` files, spread over
/// `partitions` partitions of a table that has taken two staged commits: new
/// base files, or with `merge` a rewrite of as many file groups the first of
/// those commits created.
async fn staged_commit_requests(
    metadata: bool,
    files: usize,
    partitions: usize,
    merge: bool,
) -> Vec<Request> {
    use crate::write::{CommitOptions, CreateHandle, MergeHandle, WriteOperationType};
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    let city = |n: usize| format!("c{}", n % partitions);
    let rows = |key: String, city: String| {
        let key = Arc::new(StringArray::from(vec![key])) as ArrayRef;
        RecordBatch::try_from_iter([
            ("_hoodie_record_key", key.clone()),
            ("id", key),
            ("city", Arc::new(StringArray::from(vec![city])) as _),
            ("value", Arc::new(Int64Array::from(vec![0])) as _),
        ])
        .unwrap()
    };
    // New file group `group`, keyed by its name, in the partition of `n`.
    let stage = async |table: &Table, instant: &str, n: usize, group: &str| {
        let mut handle = CreateHandle::builder(table.base_url().as_str())
            .with_resolved_options(table.hudi_options())
            .with_data_schema(schema.clone())
            .with_instant_time(instant)
            .with_partition_path(format!("city={}", city(n)))
            .with_file_id(group)
            .with_write_token("0-1-0")
            .with_task_partition_id(0)
            .build()
            .unwrap();
        handle.create_marker().await.unwrap();
        handle
            .write(&rows(group.to_string(), city(n)))
            .await
            .unwrap();
        handle.close().await.unwrap()
    };
    let rewrite = async |table: &Table, instant: &str, n: usize, base: &str| {
        let mut handle = MergeHandle::builder(table.base_url().as_str())
            .with_resolved_options(table.hudi_options())
            .with_data_schema(schema.clone())
            .with_instant_time(instant)
            .with_partition_path(format!("city={}", city(n)))
            .with_file_id(format!("group-{n}"))
            .with_write_token("0-1-0")
            .with_task_partition_id(0)
            .with_file_slice(Some(base), &[])
            .build()
            .unwrap();
        handle.create_marker().await.unwrap();
        handle
            .write(&rows(format!("group-{n}"), city(n)))
            .await
            .unwrap();
        handle.close().await.unwrap().unwrap()
    };
    let recording = record_all_storage_requests(DELAY);
    let _cores = fix_available_cores(16);
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_metadata_table_enabled(metadata)
        .with_record_index_enabled(false)
        .with_column_stats_enabled(false)
        .create()
        .await
        .unwrap();
    // See written_table.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut bases = Vec::new();
    for setup in 0..2 {
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let mut statuses = Vec::new();
        if setup == 0 && merge {
            for n in 0..files {
                statuses.push(stage(&table, &instant, n, &format!("group-{n}")).await);
            }
            bases = statuses
                .iter()
                .map(|status| status.stat().path.clone().unwrap())
                .collect();
        } else {
            statuses.push(stage(&table, &instant, 0, &format!("setup-{setup}")).await);
        }
        table
            .commit(&instant, statuses, &schema, &CommitOptions::default())
            .await
            .unwrap();
    }
    let operation = if merge {
        WriteOperationType::Upsert
    } else {
        WriteOperationType::Insert
    };
    let instant = table.start_commit(operation).await.unwrap();
    let mut statuses = Vec::new();
    for n in 0..files {
        statuses.push(match bases.get(n) {
            Some(base) => rewrite(&table, &instant, n, base).await,
            None => stage(&table, &instant, n, &format!("group-{n}")).await,
        });
    }
    // See requests_on.
    tokio::time::pause();
    let start = tokio::time::Instant::now().into_std();
    table
        .commit(&instant, statuses, &schema, &CommitOptions::default())
        .await
        .unwrap();
    tokio::time::resume();
    // The heartbeat refresher is a task of its own that the commit never
    // awaits, and the paused clock fires it whenever the runtime waits on a
    // blocking file operation, so its PUTs would land on the commit's chain.
    recording
        .log
        .all_requests()
        .into_iter()
        .filter(|request| request.start >= start)
        .filter(|request| {
            !(request.kind == RequestKind::Put && target(&request.path) == "heartbeat")
        })
        .collect()
}

/// A staged commit lists its markers once, to reconcile them, and takes as
/// many round trips one after another however many partitions its files
/// span; every partition's metadata file is stored before the completed
/// commit.
#[tokio::test]
async fn test_staged_commit_round_trips_do_not_grow_with_partitions() {
    for metadata in [false, true] {
        let two = staged_commit_requests(metadata, 10, 2, false).await;
        let ten = staged_commit_requests(metadata, 10, 10, false).await;
        let ctx = format!("metadata table enabled: {metadata}");
        for requests in [&two, &ten] {
            let marker_lists = requests
                .iter()
                .filter(|r| r.kind == RequestKind::List && target(&r.path) == "markers")
                .count();
            assert_eq!(marker_lists, 1, "{ctx}\n{}", report("commit", requests));
        }
        assert_eq!(
            serial_round_trips(&ten),
            if metadata { 16 } else { 10 },
            "{ctx}\n{}",
            report("ten partitions", &ten)
        );
        assert_eq!(
            serial_round_trips(&ten),
            serial_round_trips(&two),
            "{ctx}\n{}\n{}",
            report("two partitions", &two),
            report("ten partitions", &ten)
        );
        let commit_put = ten
            .iter()
            .find(|r| r.kind == RequestKind::Put && r.path.ends_with(".commit"))
            .unwrap();
        let partition_puts: Vec<&Request> = ten
            .iter()
            .filter(|r| {
                r.kind == RequestKind::Put && r.path.ends_with(".hoodie_partition_metadata")
            })
            .collect();
        assert_eq!(partition_puts.len(), 9, "{ctx}");
        assert!(
            partition_puts.iter().all(|r| r.end <= commit_put.start),
            "{ctx}\n{}",
            report("ten partitions", &ten)
        );
    }
}

/// A staged commit that rewrites file groups in ten partitions lists them for
/// its conflict check together, so it takes as many round trips one after
/// another as one that rewrites file groups in two.
#[tokio::test]
async fn test_staged_merge_commit_round_trips_do_not_grow_with_partitions() {
    for metadata in [false, true] {
        let two = staged_commit_requests(metadata, 10, 2, true).await;
        let ten = staged_commit_requests(metadata, 10, 10, true).await;
        let data_lists = |requests: &[Request]| {
            requests
                .iter()
                .filter(|r| r.kind == RequestKind::List && target(&r.path) == "data file")
                .count()
        };
        let ctx = format!("metadata table enabled: {metadata}");
        assert_eq!((data_lists(&two), data_lists(&ten)), (2, 10), "{ctx}");
        assert_eq!(
            serial_round_trips(&ten),
            serial_round_trips(&two),
            "{ctx}\n{}\n{}",
            report("two partitions", &two),
            report("ten partitions", &ten)
        );
    }
}

#[tokio::test]
async fn test_rollback_deletes_planned_files_together_before_fencing_files() {
    use crate::write::markers::{Marker, write_markers};
    let (instant, requests) = requests_of(TableTypeValue::CopyOnWrite, async |table| {
        let instant = table
            .start_commit(crate::write::WriteOperationType::Upsert)
            .await
            .unwrap();
        let storage = table.file_system_view.storage.clone();
        let mut markers = Vec::new();
        for i in 0..10 {
            let name = format!("group{i}_0-0-0_{instant}.parquet");
            markers.push(Marker::create("sf", &name));
            storage
                .put_file(&format!("sf/{name}"), vec![1])
                .await
                .unwrap();
        }
        write_markers(&storage, &instant, &markers).await.unwrap();
        // Count streams outside the recorder, which splits them into individual deletes.
        let (store, counts) =
            crate::storage::counting::CountingObjectStore::new(storage.object_store.clone());
        table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
            storage.base_url.as_ref().clone(),
            store,
            storage.hudi_configs.clone(),
        );
        assert!(table.rollback(&instant).await.unwrap());
        // One stream for all data files, two fences, one marker batch and the heartbeat.
        assert_eq!(counts.delete_streams(), 1 + 2 + 1 + 1);
        instant
    })
    .await;
    let deletes: Vec<_> = requests
        .iter()
        .filter(|r| r.kind == RequestKind::Delete && r.path.ends_with(".parquet"))
        .cloned()
        .collect();
    assert_eq!(deletes.len(), 10);
    assert_eq!(serial_round_trips(&deletes), 1, "{deletes:?}");
    let done = deletes.iter().map(|r| r.end).max().unwrap();
    let fences: Vec<_> = requests
        .iter()
        .filter(|r| {
            r.kind == RequestKind::Delete
                && target(&r.path) == "timeline"
                && r.path.contains(&instant)
        })
        .collect();
    assert_eq!(fences.len(), 2, "{fences:?}");
    assert!(fences[0].path.ends_with(".inflight"));
    assert!(fences[1].path.ends_with(".requested"));
    assert!(done <= fences[0].start && fences[0].end <= fences[1].start);
}

/// The requests of archiving `archived` completed commits, each with its
/// requested and inflight files, from a timeline that keeps one, and the
/// counts of the store they went through.
async fn archival_requests(
    archived: usize,
) -> (Vec<Request>, Arc<crate::storage::counting::RequestCounts>) {
    use crate::config::HudiConfigs;
    use crate::config::table::HudiTableConfig;
    use crate::storage::Storage;
    use crate::storage::counting::CountingObjectStore;
    use crate::write::archival::archive_timeline_if_needed;

    let timeline_with_instants = || {
        let dir = tempfile::tempdir().unwrap();
        let timeline = dir.path().join(".hoodie/timeline");
        std::fs::create_dir_all(&timeline).unwrap();
        for i in 0..=archived {
            let ts = format!("20260101{i:09}");
            std::fs::write(timeline.join(format!("{ts}.commit.requested")), b"").unwrap();
            std::fs::write(timeline.join(format!("{ts}.inflight")), b"").unwrap();
            std::fs::write(timeline.join(format!("{ts}_{ts}.commit")), b"{}").unwrap();
        }
        dir
    };
    let archive = async |storage: &Storage| {
        archive_timeline_if_needed(
            storage,
            ".hoodie/timeline",
            ".hoodie/timeline/history",
            None,
            1,
            archived,
        )
        .await
        .unwrap();
    };

    let dir = timeline_with_instants();
    let (store, counts) =
        CountingObjectStore::new(Arc::new(object_store::local::LocalFileSystem::new()));
    let storage = Storage::new_with_object_store(
        url::Url::from_directory_path(dir.path()).unwrap(),
        store,
        Arc::new(HudiConfigs::empty()),
    );
    archive(storage.as_ref()).await;

    let dir = timeline_with_instants();
    let recording = record_all_storage_requests(DELAY);
    let storage = Storage::new(
        Arc::default(),
        Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath,
            dir.path().to_str().unwrap(),
        )])),
    )
    .unwrap();
    // See requests_on.
    tokio::time::pause();
    archive(storage.as_ref()).await;
    tokio::time::resume();
    let timeline = dir.path().join(".hoodie/timeline");
    assert_eq!(
        std::fs::read_dir(&timeline).unwrap().count(),
        4,
        "the kept instant's three files and the history directory"
    );
    (recording.log.all_requests(), counts)
}

/// Archival deletes the fencing files of every instant it archives in one
/// delete stream, all of them before the first completed file, and then the
/// completed files one at a time in instant order. Besides those, its round
/// trips one after another are the listing, the history's version (a GET, then
/// a LIST of the history since none is published yet), a read per eight
/// instants, and the three history writes.
#[tokio::test]
async fn test_archival_deletes_fencing_files_in_one_stream() {
    for (archived, round_trips) in [(5, 13), (20, 30)] {
        let (requests, counts) = archival_requests(archived).await;
        let ctx = format!(
            "{archived} instants archived\n{}",
            report("archival", &requests)
        );
        assert_eq!(counts.deletes(), 3 * archived, "{ctx}");
        assert_eq!(counts.delete_streams(), 1 + archived, "{ctx}");

        let deletes: Vec<Request> = requests
            .iter()
            .filter(|r| r.kind == RequestKind::Delete)
            .cloned()
            .collect();
        let (completed, fencing): (Vec<&Request>, Vec<&Request>) =
            deletes.iter().partition(|r| r.path.ends_with(".commit"));
        assert_eq!((fencing.len(), completed.len()), (2 * archived, archived));
        let fencing_done = fencing.iter().map(|r| r.end).max().unwrap();
        assert!(completed.iter().all(|r| r.start >= fencing_done), "{ctx}");
        let mut in_order = completed.clone();
        in_order.sort_by_key(|r| r.start);
        assert!(in_order.is_sorted_by_key(|r| r.path.clone()), "{ctx}");
        assert_eq!(serial_round_trips(&deletes), 1 + archived, "{ctx}");
        assert_eq!(serial_round_trips(&requests), round_trips, "{ctx}");
    }
}

/// A write reads each pending clustering plan once, on top of what it reads
/// with none pending. The same upsert of an unplanned file group runs on a
/// table Spark scheduled a clustering on, with and without its plan.
#[tokio::test]
async fn test_pending_clustering_plan_requests() {
    for mor in [false, true] {
        let mut profiles = Vec::new();
        for planned in [false, true] {
            // Keep the fresh copy alive for the whole run: the setup closure
            // returns only the table, and the upsert below still reads files.
            let path = hudi_test::pending_clustering_table_fresh(mor);
            let ((), requests) = requests_on(
                async |_| {
                    // A table opens on its timeline listing only when a
                    // timeline file is stamped in a later second than
                    // `hoodie.properties`; extraction usually stamps both in
                    // the same second, so set the properties back for both
                    // runs to open alike.
                    let long_ago = std::time::SystemTime::now() - Duration::from_secs(3600);
                    for properties in [
                        ".hoodie/hoodie.properties",
                        ".hoodie/metadata/.hoodie/hoodie.properties",
                    ] {
                        std::fs::File::options()
                            .write(true)
                            .open(path.join(properties))
                            .unwrap()
                            .set_modified(long_ago)
                            .unwrap();
                    }
                    if !planned {
                        let timeline = path.join(".hoodie/timeline");
                        for entry in std::fs::read_dir(&timeline).unwrap() {
                            let entry = entry.unwrap();
                            if entry.file_name().to_string_lossy().contains(".clustering.") {
                                std::fs::remove_file(entry.path()).unwrap();
                            }
                        }
                    }
                    Table::new(path.as_str()).await.unwrap()
                },
                async |table| {
                    let schema = Arc::new(Schema::new(vec![
                        Field::new("id", DataType::Utf8, true),
                        Field::new("ts", DataType::Int64, true),
                        Field::new("v", DataType::Int64, true),
                        Field::new("p", DataType::Utf8, true),
                    ]));
                    let batch = RecordBatch::try_new(
                        schema,
                        vec![
                            Arc::new(StringArray::from(vec!["c"])),
                            Arc::new(Int64Array::from(vec![3])),
                            Arc::new(Int64Array::from(vec![30])),
                            Arc::new(StringArray::from(vec!["p2"])),
                        ],
                    )
                    .unwrap();
                    assert_eq!(table.upsert([batch]).await.unwrap().num_updates, 1);
                },
            )
            .await;
            profiles.push((report("upsert", &requests), profile(&requests)));
        }
        let (without, with) = (&profiles[0], &profiles[1]);
        let mut expected = without.1.clone();
        *expected.entry("GET timeline".to_string()).or_default() += 1;
        assert_eq!(with.1, expected, "mor={mor}\n{}\n{}", without.0, with.0);
    }
}
