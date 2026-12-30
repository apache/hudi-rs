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
//! Writes against a table with a pending clustering plan, on the tables Spark
//! wrote in `crates/test/data/pending_clustering`: the plan names the one file
//! group of `p1`; `p2`'s group is not planned.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::index::HoodieKey;
use hudi_core::table::{ReadOptions, Table};
use hudi_test::pending_clustering_table_fresh;

fn batch(rows: &[(&str, i64, i64, &str)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, true),
        Field::new("ts", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("p", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.3))),
        ],
    )
    .unwrap()
}

fn set_v(value: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![value]))]).unwrap()
}

async fn open(path: &Path) -> Table {
    Table::new(path.to_str().unwrap()).await.unwrap()
}

/// (id, v, file id) of every row a snapshot read returns, by id.
async fn rows(path: &Path) -> BTreeMap<String, (i64, String)> {
    let batches = open(path).await.read(&ReadOptions::new()).await.unwrap();
    let mut rows = BTreeMap::new();
    for batch in batches {
        let text = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone()
        };
        let (ids, files) = (text("id"), text("_hoodie_file_name"));
        let values = batch
            .column_by_name("v")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .clone();
        for row in 0..batch.num_rows() {
            let file = files.value(row).trim_start_matches('.');
            let file_id = file.split('_').next().unwrap().to_string();
            rows.insert(ids.value(row).to_string(), (values.value(row), file_id));
        }
    }
    rows
}

/// Every file under the table, with its length.
fn tree(path: &Path) -> BTreeMap<PathBuf, u64> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, u64>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                walk(root, &path, out);
            } else {
                // On Windows, the length in the directory entry can be out of date.
                let length = std::fs::metadata(&path).unwrap().len();
                out.insert(path.strip_prefix(root).unwrap().to_path_buf(), length);
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(path, path, &mut out);
    out
}

/// The file id of the one file group of `partition`.
fn group_of(path: &Path, partition: &str) -> String {
    let mut ids: Vec<String> = std::fs::read_dir(path.join(partition))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .filter(|name| !name.starts_with(".hoodie"))
        .map(|name| {
            name.trim_start_matches('.')
                .split('_')
                .next()
                .unwrap()
                .to_string()
        })
        .collect();
    ids.dedup();
    assert_eq!(ids.len(), 1, "{ids:?}");
    ids.remove(0)
}

fn clustering_instant(path: &Path) -> String {
    std::fs::read_dir(path.join(".hoodie/timeline"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .find_map(|name| {
            name.strip_suffix(".clustering.requested")
                .map(str::to_string)
        })
        .unwrap()
}

#[derive(Clone, Copy, Debug)]
enum Write {
    UpsertUpdate,
    /// Moves `a` to `p2`, which removes it from the planned group.
    UpsertMove,
    DeleteKeys,
    DeleteByKeyFilter,
    DeleteByValueFilter,
    Update,
    /// Matches a row of each group, so the unplanned group is rewritten
    /// before the planned one is refused.
    UpdateBothGroups,
    Overwrite,
    DynamicPartitionOverwrite,
}

impl Write {
    async fn run(self, table: &mut Table) -> hudi_core::error::Result<()> {
        match self {
            Write::UpsertUpdate => table.upsert(vec![batch(&[("a", 2, 10, "p1")])]).await,
            Write::UpsertMove => table.upsert(vec![batch(&[("a", 2, 10, "p2")])]).await,
            Write::DeleteKeys => {
                table
                    .delete_keys([HoodieKey {
                        record_key: "b".to_string(),
                        partition_path: "p1".to_string(),
                    }])
                    .await
            }
            Write::DeleteByKeyFilter => table.delete("id = 'b'").await,
            Write::DeleteByValueFilter => table.delete("v = 2").await,
            Write::Update => table.update("id = 'a'", set_v(10)).await,
            Write::UpdateBothGroups => table.update("v > 0", set_v(10)).await,
            Write::Overwrite => table.overwrite(vec![batch(&[("z", 2, 26, "p2")])]).await,
            Write::DynamicPartitionOverwrite => {
                table
                    .dynamic_partition_overwrite(vec![batch(&[("z", 2, 26, "p1")])])
                    .await
            }
        }
        .map(|_| ())
    }
}

const REFUSED: [Write; 9] = [
    Write::UpsertUpdate,
    Write::UpsertMove,
    Write::DeleteKeys,
    Write::DeleteByKeyFilter,
    Write::DeleteByValueFilter,
    Write::Update,
    Write::UpdateBothGroups,
    Write::Overwrite,
    Write::DynamicPartitionOverwrite,
];

#[tokio::test]
async fn test_write_into_planned_group_is_refused_and_leaves_nothing() {
    for mor in [false, true] {
        for write in REFUSED {
            let fresh = pending_clustering_table_fresh(mor);
            let path = fresh.as_path().to_path_buf();
            let (planned, instant) = (group_of(&path, "p1"), clustering_instant(&path));
            let (before, rows_before) = (tree(&path), rows(&path).await);

            let error = write.run(&mut open(&path).await).await.unwrap_err();
            let message = error.to_string();
            for expected in [
                planned.as_str(),
                "partition 'p1'",
                &format!("pending clustering {instant}"),
                "run or cancel that clustering, then retry",
            ] {
                assert!(message.contains(expected), "mor={mor} {write:?}: {message}");
            }
            assert_eq!(tree(&path), before, "mor={mor} {write:?} left files behind");
            assert_eq!(rows(&path).await, rows_before, "mor={mor} {write:?}");

            // The table takes the next write.
            open(&path)
                .await
                .upsert(vec![batch(&[("c", 3, 30, "p2")])])
                .await
                .unwrap();
            assert_eq!(rows(&path).await["c"].0, 30, "mor={mor} {write:?}");
        }
    }
}

#[tokio::test]
async fn test_writes_outside_the_plan_go_ahead() {
    for mor in [false, true] {
        let fresh = pending_clustering_table_fresh(mor);
        let path = fresh.as_path().to_path_buf();
        let planned = group_of(&path, "p1");
        let mut table = open(&path).await;
        table
            .upsert(vec![batch(&[("c", 3, 30, "p2")])])
            .await
            .unwrap();
        table.update("id = 'd'", set_v(40)).await.unwrap();
        table.delete("v = 30").await.unwrap();
        table
            .dynamic_partition_overwrite(vec![batch(&[("y", 3, 25, "p2")])])
            .await
            .unwrap();
        let rows = rows(&path).await;
        let ids: Vec<&str> = rows.keys().map(String::as_str).collect();
        assert_eq!(ids, ["a", "b", "y"], "mor={mor}");
        assert_eq!(rows["a"].1, planned, "mor={mor}");
        assert_eq!(rows["b"].1, planned, "mor={mor}");
    }
}

#[tokio::test]
async fn test_new_inserts_skip_the_planned_small_file_group() {
    let fresh = pending_clustering_table_fresh(false);
    let path = fresh.as_path().to_path_buf();
    let (planned, control) = (group_of(&path, "p1"), group_of(&path, "p2"));
    let planned_files = |path: &Path| -> Vec<PathBuf> {
        tree(path)
            .into_keys()
            .filter(|file| file.to_string_lossy().contains(&planned))
            .collect()
    };
    let before = planned_files(&path);
    open(&path)
        .await
        .upsert(vec![batch(&[("e", 2, 5, "p1"), ("f", 2, 6, "p2")])])
        .await
        .unwrap();
    let rows = rows(&path).await;
    // `f` is packed into p2's small file group; `e` opens a new group, not the
    // planned one, which keeps its files as they were.
    assert_eq!(rows["f"].1, control);
    assert_ne!(rows["e"].1, planned);
    assert_eq!(rows["a"].1, planned);
    assert_eq!(planned_files(&path), before);
}

#[tokio::test]
async fn test_compaction_leaves_the_planned_group_out() {
    let fresh = pending_clustering_table_fresh(true);
    let path = fresh.as_path().to_path_buf();
    let (planned, control) = (group_of(&path, "p1"), group_of(&path, "p2"));
    let result = open(&path).await.compact().await.unwrap();
    assert_eq!(result.num_file_groups, 1);
    assert_eq!(result.num_log_files, 1);
    let slices = open(&path)
        .await
        .get_file_slices(&ReadOptions::new())
        .await
        .unwrap();
    let slice = |file_id: &str| {
        slices
            .iter()
            .find(|slice| slice.file_id() == file_id)
            .unwrap()
    };
    assert_eq!(
        slice(&planned).log_files.len(),
        1,
        "the planned group was compacted"
    );
    assert!(slice(&control).log_files.is_empty());
    assert_eq!(
        slice(&control).base_instant_time(),
        result.requested_time.unwrap()
    );
    let rows = rows(&path).await;
    assert_eq!((rows["a"].0, rows["c"].0), (11, 33));
}

#[tokio::test]
async fn test_unreadable_plan_refuses_a_write() {
    let fresh = pending_clustering_table_fresh(false);
    let path = fresh.as_path().to_path_buf();
    let instant = clustering_instant(&path);
    std::fs::write(
        path.join(format!(".hoodie/timeline/{instant}.clustering.requested")),
        b"not avro",
    )
    .unwrap();
    let before = tree(&path);
    // Not even a write to the unplanned group can tell that it is safe.
    let error = open(&path)
        .await
        .upsert(vec![batch(&[("c", 3, 30, "p2")])])
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains(&format!(
            "cannot read the plan of pending clustering {instant}"
        )),
        "{error}"
    );
    assert_eq!(tree(&path), before);
}

/// An empty requested file holds no plan, as Java's
/// `ClusteringUtils#getClusteringPlan` reads it, so it refuses no write, not
/// even one into the group the plan it replaced covered.
#[tokio::test]
async fn test_empty_requested_clustering_file_refuses_no_write() {
    let fresh = pending_clustering_table_fresh(false);
    let path = fresh.as_path().to_path_buf();
    let instant = clustering_instant(&path);
    std::fs::write(
        path.join(format!(".hoodie/timeline/{instant}.clustering.requested")),
        Vec::<u8>::new(),
    )
    .unwrap();
    open(&path)
        .await
        .upsert(vec![batch(&[("a", 2, 10, "p1")])])
        .await
        .unwrap();
    assert_eq!(values_of(&path, "a").await, [10]);
}

/// The values of every stored copy of `id`, ascending.
async fn values_of(path: &Path, id: &str) -> Vec<i64> {
    let batches = open(path).await.read(&ReadOptions::new()).await.unwrap();
    let mut values = Vec::new();
    for batch in batches {
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone();
        let column = batch.column_by_name("v").unwrap();
        let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
        for row in 0..batch.num_rows() {
            if ids.value(row) == id {
                values.push(column.value(row));
            }
        }
    }
    values.sort_unstable();
    values
}

/// A key stored in the planned group and in another one: an update or delete
/// by filter changes only the copies it matches, so it goes ahead when the
/// planned copy does not match and is refused when it does.
#[tokio::test]
async fn test_filter_write_to_a_key_with_one_planned_copy() {
    for mor in [false, true] {
        // The planned copy of `a`; the merge-on-read table logged it as 11.
        let planned_value = if mor { 11 } else { 1 };
        for delete in [false, true] {
            for (value, refused) in [(50, false), (planned_value, true)] {
                let label = format!("mor={mor} delete={delete} v={value}");
                let fresh = pending_clustering_table_fresh(mor);
                let path = fresh.as_path().to_path_buf();
                let planned = group_of(&path, "p1");
                // A second copy of `a`, in a new file group of `p2`.
                open(&path)
                    .await
                    .append(vec![batch(&[("a", 5, 50, "p2")])])
                    .await
                    .unwrap();
                let planned_files = |path: &Path| -> Vec<PathBuf> {
                    tree(path)
                        .into_keys()
                        .filter(|file| file.to_string_lossy().contains(&planned))
                        .collect()
                };
                let (before, planned_before) = (tree(&path), planned_files(&path));
                let filter = format!("v = {value}");
                let mut table = open(&path).await;
                let result = if delete {
                    table.delete(&filter).await.map(|_| ())
                } else {
                    table.update(&filter, set_v(100)).await.map(|_| ())
                };
                if refused {
                    let error = result.unwrap_err().to_string();
                    assert!(error.contains(&planned), "{label}: {error}");
                    assert_eq!(tree(&path), before, "{label}");
                    continue;
                }
                result.unwrap();
                let expected = match delete {
                    true => vec![planned_value],
                    false => vec![planned_value, 100],
                };
                assert_eq!(values_of(&path, "a").await, expected, "{label}");
                assert_eq!(planned_files(&path), planned_before, "{label}");
            }
        }
    }
}
