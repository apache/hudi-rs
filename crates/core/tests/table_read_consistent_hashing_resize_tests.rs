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
    let table_dir = hudi_test::extract_test_table(&zip);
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
