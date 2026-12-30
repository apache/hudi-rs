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
//! Snapshot reads on Spark-written MOR consistent hashing tables whose
//! scheduled bucket resize was rolled back before older commits were archived
//! (`crates/test/data/consistent_hashing_resize`).

use std::collections::BTreeMap;
use std::path::Path;

use arrow_array::{Array, Int32Array};
use hudi_core::table::{ReadOptions, Table};
use url::Url;

async fn assert_snapshot_rows(zip_name: &str, expected_first_ten_v: i32) {
    let zip = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../test/data/consistent_hashing_resize/{zip_name}.zip"
    ));
    let table_dir = hudi_test::extract_test_table_fresh(&zip);
    let uri = Url::from_directory_path(&table_dir).unwrap();
    let table = Table::new(uri.as_str()).await.unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();

    let mut rows = BTreeMap::new();
    let mut total = 0usize;
    for batch in batches {
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let vs = batch
            .column_by_name("v")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        total += ids.len();
        for i in 0..ids.len() {
            let id = ids.value(i);
            let v = vs.value(i);
            assert!(
                rows.insert(id, v).is_none(),
                "{zip_name}: duplicate row for id={id}"
            );
        }
    }

    assert_eq!(total, 100, "{zip_name}: expected 100 rows");
    assert_eq!(rows.len(), 100, "{zip_name}: expected 100 distinct ids");
    for id in 0..100 {
        let expected_v = if id < 10 { expected_first_ten_v } else { 3 };
        assert_eq!(
            rows.get(&id).copied(),
            Some(expected_v),
            "{zip_name}: wrong value for id={id}"
        );
    }
}

#[tokio::test]
async fn test_rolled_back_consistent_hashing_resize_active_rollback() {
    assert_snapshot_rows("rollback_active", 5).await;
}

#[tokio::test]
async fn test_rolled_back_consistent_hashing_resize_archived_rollback() {
    assert_snapshot_rows("rollback_archived", 23).await;
}

async fn assert_overwrite_replaces_all_file_groups(zip_name: &str) {
    use arrow_array::RecordBatch;
    use hudi_core::metadata::replace_commit::HoodieReplaceCommitMetadata;
    use std::collections::BTreeSet;

    let zip = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../test/data/consistent_hashing_resize/{zip_name}.zip"
    ));
    let table_dir = hudi_test::extract_test_table_fresh(&zip);
    let uri = Url::from_directory_path(&table_dir).unwrap();
    let mut table = Table::new(uri.as_str()).await.unwrap();

    // Reuse one existing row so the batch matches the fixture's exact schema.
    let existing = table.read(&ReadOptions::new()).await.unwrap();
    let one_row: RecordBatch = existing[0].slice(0, 1);

    let result = table.overwrite(vec![one_row]).await.unwrap();
    let requested = result
        .requested_time
        .as_deref()
        .expect("expected requested_time on overwrite result");
    let timeline_dir = table_dir.join(".hoodie/timeline");
    let replace_file = std::fs::read_dir(&timeline_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| {
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
            name.starts_with(requested) && name.ends_with(".replacecommit")
        })
        .expect("expected completed .replacecommit file");
    let bytes = std::fs::read(&replace_file).unwrap();
    let meta = HoodieReplaceCommitMetadata::from_avro_bytes(&bytes).unwrap();
    let replaced_ids: BTreeSet<String> = meta
        .partition_to_replace_file_ids
        .unwrap_or_default()
        .into_values()
        .flatten()
        .collect();
    assert_eq!(
        replaced_ids.len(),
        6,
        "{zip_name}: expected replacecommit to list all 6 file groups, got {replaced_ids:?}"
    );
}

#[tokio::test]
async fn test_overwrite_replaces_leftover_resize_file_groups_active_rollback() {
    assert_overwrite_replaces_all_file_groups("rollback_active").await;
}

#[tokio::test]
async fn test_overwrite_replaces_leftover_resize_file_groups_archived_rollback() {
    assert_overwrite_replaces_all_file_groups("rollback_archived").await;
}

async fn assert_delete_reaches_all_file_groups(zip_name: &str) {
    use hudi_core::metadata::commit::HoodieCommitMetadata;
    use std::collections::BTreeSet;

    let zip = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../test/data/consistent_hashing_resize/{zip_name}.zip"
    ));
    let table_dir = hudi_test::extract_test_table_fresh(&zip);
    let uri = Url::from_directory_path(&table_dir).unwrap();
    let mut table = Table::new(uri.as_str()).await.unwrap();

    let result = table.delete("v >= 0").await.unwrap();
    let requested = result
        .requested_time
        .as_deref()
        .expect("expected requested_time on delete result");
    let timeline_dir = table_dir.join(".hoodie/timeline");
    let commit_file = std::fs::read_dir(&timeline_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| {
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
            name.starts_with(requested)
                && (name.ends_with(".deltacommit") || name.ends_with(".commit"))
        })
        .expect("expected completed delete commit file");
    let bytes = std::fs::read(&commit_file).unwrap();
    let meta = HoodieCommitMetadata::from_avro_bytes(&bytes).unwrap();
    let touched_ids: BTreeSet<String> = meta
        .partition_to_write_stats
        .unwrap_or_default()
        .into_values()
        .flatten()
        .filter_map(|stat| stat.file_id)
        .collect();
    assert_eq!(
        touched_ids.len(),
        6,
        "{zip_name}: expected delete commit to touch all 6 file groups, got {touched_ids:?}"
    );
}

#[tokio::test]
async fn test_delete_reaches_leftover_resize_file_groups_active_rollback() {
    assert_delete_reaches_all_file_groups("rollback_active").await;
}

#[tokio::test]
async fn test_delete_reaches_leftover_resize_file_groups_archived_rollback() {
    assert_delete_reaches_all_file_groups("rollback_archived").await;
}
