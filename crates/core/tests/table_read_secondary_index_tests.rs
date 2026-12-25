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
//! Reads that skip files through the secondary indexes Spark built
//! (`crates/test/data/secondary_index`).

use std::path::{Path, PathBuf};

use arrow_array::{Array, StringArray};
use hudi_core::table::{ReadOptions, Table};

const ALL: usize = 4;

/// Filters, and the file slices planned and ids returned for them.
type Case<'a> = (&'a [(&'a str, &'a str, &'a str)], usize, &'a [&'a str]);

fn path(name: &str) -> PathBuf {
    let zip = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("../test/data/secondary_index/{name}.zip"));
    hudi_test::extract_test_table(&zip).join(name)
}

const USE_INDEX: &str = "hoodie.read.use.secondary.index";

/// Opens a table whose reads use its secondary indexes.
async fn open(name: &str) -> Table {
    open_at(&path(name)).await
}

async fn open_at(path: &Path) -> Table {
    Table::new_with_options(path.to_str().unwrap(), [(USE_INDEX, "true")])
        .await
        .unwrap()
}

fn filters(filters: &[(&str, &str, &str)]) -> ReadOptions {
    ReadOptions::new()
        .with_filters(filters.iter().copied())
        .unwrap()
}

/// How many file slices the read plans, and the ids it returns.
async fn slices_and_ids(table: &Table, options: &ReadOptions) -> (usize, Vec<String>) {
    let slices = table.get_file_slices(options).await.unwrap().len();
    let mut ids: Vec<String> = Vec::new();
    for batch in table.read(options).await.unwrap() {
        let column = batch.column_by_name("id").unwrap();
        let column = column.as_any().downcast_ref::<StringArray>().unwrap();
        ids.extend(column.iter().map(|id| id.unwrap().to_string()));
    }
    ids.sort();
    (slices, ids)
}

/// Asserts what reads with one filter on `column` plan and return.
async fn assert_lookups(name: &str, column: &str, expected: &[(&str, usize, &[&str])]) {
    let table = open(name).await;
    for (value, slices, ids) in expected {
        assert_eq!(
            slices_and_ids(&table, &filters(&[(column, "=", value)])).await,
            (*slices, ids.iter().map(|id| id.to_string()).collect()),
            "{name}: {column} = {value:?}"
        );
    }
}

/// `b1` moved from `old` to `new` (in a log file for merge-on-read), `c1` was
/// deleted and `d0` inserted since the index was built.
const CITIES: &[(&str, usize, &[&str])] = &[
    ("new", 1, &["b1"]),
    ("old", 0, &[]),
    ("gone", 0, &[]),
    ("shared", 3, &["b2", "c2", "d0"]),
    ("rare", 1, &["a1"]),
    ("absent", 0, &[]),
    // Neither a longer value nor a longer key shares an entry.
    ("ol", 1, &["c3"]),
    ("x", 0, &[]),
    ("", 1, &["b3"]),
    // The characters that the index escapes, and one of several bytes.
    ("x$y", 1, &["a2"]),
    ("z\\w", 1, &["a3"]),
    ("nul\0l", 1, &["c4"]),
    ("Z\u{fc}rich", 1, &["b4"]),
];

#[tokio::test]
async fn test_cow_reads_only_the_file_groups_of_a_value() {
    assert_lookups("cow", "city", CITIES).await;
    let notes: &[(&str, usize, &[&str])] = &[
        ("n1", 1, &["b1"]),
        ("n5", 1, &["d0"]),
        ("n6", 1, &["a1"]),
        ("n2", 3, &["a2", "b2", "c2"]),
    ];
    assert_lookups("cow", "note", notes).await;
}

#[tokio::test]
async fn test_mor_reads_only_the_file_groups_of_a_value() {
    assert_lookups("mor", "city", CITIES).await;
}

#[tokio::test]
async fn test_v8_index_is_read_in_every_shard() {
    assert_lookups("v8_cow", "city", CITIES).await;
}

#[tokio::test]
async fn test_indexes_are_used_only_when_asked_for() {
    let base = path("mor_two_indexes");
    let table = Table::new(base.to_str().unwrap()).await.unwrap();
    // Hudi 1.2.1 left this update out of the index.
    let n6 = || filters(&[("note", "=", "n6")]);
    let found = (ALL, vec!["a1".to_string()]);
    assert_eq!(slices_and_ids(&table, &n6()).await, found);
    let on = n6().with_hudi_option(USE_INDEX, "true");
    assert_eq!(slices_and_ids(&table, &on).await, (0, vec![]));
    // The option of a read overrides the one of the table.
    let table = open_at(&base).await;
    let off = n6().with_hudi_option(USE_INDEX, "false");
    assert_eq!(slices_and_ids(&table, &off).await, found);
    let invalid = n6().with_hudi_option(USE_INDEX, "yes");
    assert!(table.get_file_slices(&invalid).await.is_err());
}

/// A table opened before the update of `b1`, whose index was then dropped and
/// built again with that update in it.
/// The table of the fixture `name` opened as it was before the commits that
/// followed `create index`, with all of its later files there, and opened now.
async fn before_and_after_the_rebuild(name: &str) -> (Table, Table) {
    let zip = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("../test/data/secondary_index/{name}.zip"));
    let path = hudi_test::extract_test_table_fresh(&zip).join(name);
    let timeline = path.join(".hoodie/timeline");
    let files: Vec<String> = std::fs::read_dir(&timeline)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|file| file.starts_with("20"))
        .collect();
    let created = files
        .iter()
        .filter(|file| file.contains('_') && file.ends_with(".indexing"))
        .min()
        .unwrap()
        .split('_')
        .next()
        .unwrap();
    let later = |file: &&String| &file[..created.len()] > created;
    // Without its later instants, the table opens as it was before them.
    let aside = path.join("aside");
    std::fs::create_dir(&aside).unwrap();
    for file in files.iter().filter(later) {
        std::fs::rename(timeline.join(file), aside.join(file)).unwrap();
    }
    let before = open_at(&path).await;
    for file in files.iter().filter(later) {
        std::fs::rename(aside.join(file), timeline.join(file)).unwrap();
    }
    (before, open_at(&path).await)
}

#[tokio::test]
async fn test_an_index_built_after_the_snapshot_is_not_used() {
    let (before, after) = before_and_after_the_rebuild("cow_rebuilt").await;
    let b1 = || vec!["b1".to_string()];
    let read = |city| filters(&[("city", "=", city)]);
    assert_eq!(slices_and_ids(&before, &read("old")).await, (3, b1()));
    assert_eq!(slices_and_ids(&before, &read("new")).await, (3, vec![]));
    assert_eq!(slices_and_ids(&after, &read("old")).await, (0, vec![]));
    assert_eq!(slices_and_ids(&after, &read("new")).await, (1, b1()));
    // The record index is as old as it was.
    let key = filters(&[("id", "=", "b1")]);
    assert_eq!(slices_and_ids(&before, &key).await, (1, b1()));
}

/// Asynchronous indexing builds with an instant like those of the commits.
#[tokio::test]
async fn test_an_index_built_asynchronously_after_the_snapshot_is_not_used() {
    let (before, after) = before_and_after_the_rebuild("cow_rebuilt_async").await;
    let one = |id: &str| vec![id.to_string()];
    let read = |city| filters(&[("city", "=", city)]);
    assert_eq!(slices_and_ids(&before, &read("old")).await, (3, one("b1")));
    assert_eq!(slices_and_ids(&before, &read("gone")).await, (3, one("c1")));
    assert_eq!(slices_and_ids(&after, &read("old")).await, (0, vec![]));
    assert_eq!(slices_and_ids(&after, &read("new")).await, (1, one("b1")));
    // The record index, which was built again too, no longer has `c1`.
    let key = filters(&[("id", "=", "c1")]);
    assert_eq!(slices_and_ids(&before, &key).await.1, one("c1"));
    assert_eq!(slices_and_ids(&after, &key).await, (0, vec![]));
}

#[tokio::test]
async fn test_an_index_without_base_files_is_not_used() {
    let zip = Path::new(env!("CARGO_MANIFEST_DIR")).join("../test/data/secondary_index/cow.zip");
    let path = hudi_test::extract_test_table_fresh(&zip).join("cow");
    let table = open_at(&path).await;
    // As left by dropping the index and starting to build it again: each shard
    // has only its first, empty log file.
    let index = path.join(".hoodie/metadata/secondary_index_idx_city");
    let mut kept = 0;
    for entry in std::fs::read_dir(index).unwrap() {
        let file = entry.unwrap();
        if file.file_name().to_str().unwrap().ends_with(".log.1_0-0-0") {
            kept += 1;
        } else {
            std::fs::remove_file(file.path()).unwrap();
        }
    }
    assert!(kept > 0);
    // Statistics rule out one file by its single city.
    let (slices, ids) = slices_and_ids(&table, &filters(&[("city", "=", "new")])).await;
    assert_eq!((slices, ids), (ALL - 1, vec!["b1".to_string()]));
}

#[tokio::test]
async fn test_a_record_index_being_built_again_is_not_used() {
    let zip =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../test/data/secondary_index/cow_rebuilt.zip");
    let path = hudi_test::extract_test_table_fresh(&zip).join("cow_rebuilt");
    let table = Table::new(path.to_str().unwrap()).await.unwrap();
    let key = filters(&[("id", "=", "b1")]);
    let b1 = vec!["b1".to_string()];
    assert_eq!(slices_and_ids(&table, &key).await, (1, b1.clone()));
    // As left by dropping the record index and starting to build it again:
    // each shard has only the empty log file of a build whose commit has not
    // started.
    let build = "_00000000000000001.log";
    let index = path.join(".hoodie/metadata/record_index");
    for entry in std::fs::read_dir(&index).unwrap() {
        let file = entry.unwrap();
        let name = file.file_name().into_string().unwrap();
        if name.contains(build) {
            let renamed = name.replace(build, "_00000000000000004.log");
            std::fs::rename(file.path(), index.join(renamed)).unwrap();
        } else if name != ".hoodie_partition_metadata" {
            std::fs::remove_file(file.path()).unwrap();
        }
    }
    let (_, ids) = slices_and_ids(&table, &key).await;
    assert_eq!(ids, b1);
}

#[tokio::test]
async fn test_filters_combine() {
    let table = open("cow").await;
    let cases: &[Case] = &[
        (&[("city", "IN", "new,rare,absent")], 2, &["a1", "b1"]),
        // Rows of both indexes: only `b2` and `c2` have both values, and the
        // file group of `d0` is skipped.
        (
            &[("city", "=", "shared"), ("note", "=", "n2")],
            2,
            &["b2", "c2"],
        ),
        (&[("city", "=", "rare"), ("note", "=", "n2")], 0, &[]),
        (&[("city", "=", "rare"), ("city", "=", "new")], 0, &[]),
        // The index covers partition `x` as well, the plan does not.
        (
            &[("city", "=", "shared"), ("p", "=", "y")],
            2,
            &["c2", "d0"],
        ),
        (&[("city", "=", "shared"), ("p", "=", "x")], 1, &["b2"]),
        // The record index narrows a key filter.
        (&[("id", "=", "b2"), ("city", "=", "shared")], 1, &["b2"]),
        // Statistics of `ts` rule out two of the three file groups that the index
        // names, and leave one that it does not.
        (&[("city", "=", "shared"), ("ts", ">", "2")], 1, &["d0"]),
        // They leave one file slice, which is not worth a lookup.
        (&[("city", "=", "new"), ("ts", ">", "2")], 1, &[]),
    ];
    for (filter, slices, ids) in cases {
        assert_eq!(
            slices_and_ids(&table, &filters(filter)).await,
            (*slices, ids.iter().map(|id| id.to_string()).collect()),
            "{filter:?}"
        );
    }
}

#[tokio::test]
async fn test_reads_the_index_cannot_answer_plan_every_file_slice() {
    let table = open("mor").await;
    for filter in [
        ("note", "=", "n1"),
        ("city", "!=", "new"),
        ("city", ">=", "new"),
        ("ts", "=", "1"),
    ] {
        let (indexed, ids) = slices_and_ids(&table, &filters(&[filter])).await;
        let off = Table::new_with_options(
            path("mor").to_str().unwrap(),
            [("hoodie.metadata.enable", "false")],
        )
        .await
        .unwrap();
        let (scanned, expected) = slices_and_ids(&off, &filters(&[filter])).await;
        assert_eq!((indexed, ids), (scanned, expected), "{filter:?}");
        assert!(indexed > 1, "{filter:?}");
    }
}

#[tokio::test]
async fn test_metadata_disabled_does_not_use_the_index() {
    let table = Table::new_with_options(
        path("cow").to_str().unwrap(),
        [("hoodie.metadata.enable", "false"), (USE_INDEX, "true")],
    )
    .await
    .unwrap();
    let found = slices_and_ids(&table, &filters(&[("city", "=", "new")])).await;
    // Footer statistics rule out only the file with the single city of `d0`.
    assert_eq!(found, (ALL - 1, vec!["b1".to_string()]));
}

#[tokio::test]
async fn test_time_travel_does_not_use_the_index() {
    for name in ["cow", "mor"] {
        let table = open(name).await;
        // The last insert before the update of `b1`.
        let mut commits: Vec<String> = std::fs::read_dir(path(name).join(".hoodie/timeline"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|file| file.contains('_') && file.ends_with("commit"))
            .collect();
        commits.sort();
        let before = commits[2].split('_').next().unwrap().to_string();
        for (city, id) in [("old", "b1"), ("gone", "c1")] {
            let options = filters(&[("city", "=", city)]).with_as_of_timestamp(&before);
            let (slices, ids) = slices_and_ids(&table, &options).await;
            assert_eq!((slices, ids), (3, vec![id.to_string()]), "{name}: {city}");
        }
    }
}

#[tokio::test]
async fn test_read_optimized_does_not_use_the_index() {
    // The base file still has the city that a log file replaced.
    let table = open("mor").await;
    let read = |city| {
        filters(&[("city", "=", city)])
            .with_hudi_option("hoodie.read.use.read_optimized.mode", "true")
    };
    let (_, old) = slices_and_ids(&table, &read("old")).await;
    assert_eq!(old, ["b1"]);
    let (_, new) = slices_and_ids(&table, &read("new")).await;
    assert!(new.is_empty());
}

#[tokio::test]
async fn test_record_index_is_not_used_without_meta_fields() {
    let table = open("no_meta_fields").await;
    let options = filters(&[("id", "=", "b1")]);

    let indexed = slices_and_ids(&table, &options).await;

    let scanned = Table::new_with_options(
        path("no_meta_fields").to_str().unwrap(),
        [("hoodie.metadata.enable", "false")],
    )
    .await
    .unwrap();

    let expected = slices_and_ids(&scanned, &options).await;

    assert_eq!(indexed, expected);
    assert_eq!(indexed.1, ["b1"]);
}
