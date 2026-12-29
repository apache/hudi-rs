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

use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use hudi_core::error::CoreError;
use hudi_core::table::{ReadOptions, Table};
use tempfile::tempdir;

fn batch(rows: &[(&str, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|(_, value)| *value).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

fn rows(batches: &[RecordBatch]) -> Vec<(String, i64)> {
    let mut out = Vec::new();
    for b in batches {
        let ids = b
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values = b
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for i in 0..b.num_rows() {
            out.push((ids.value(i).to_string(), values.value(i)));
        }
    }
    out.sort();
    out
}

async fn table_with_lost_metadata_commit(root: &str) -> Table {
    let mut table = Table::create(root)
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .with_metadata_table_enabled(true)
        .create()
        .await
        .unwrap();
    table.append([batch(&[("a", 1)])]).await.unwrap();
    let second = table.append([batch(&[("b", 2)])]).await.unwrap();
    let instant = second.requested_time.clone().unwrap();

    // Drop the metadata table's own delta commit for the second data commit,
    // as a savepoint restore followed by CREATE INDEX can leave it.
    let mdt_timeline = std::path::Path::new(root).join(".hoodie/metadata/.hoodie/timeline");
    let mut removed = 0;
    for entry in std::fs::read_dir(&mdt_timeline).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().to_string();
        if name.starts_with(&instant) {
            std::fs::remove_file(mdt_timeline.join(&name)).unwrap();
            removed += 1;
        }
    }
    assert!(
        removed > 0,
        "expected metadata timeline files for {instant}"
    );
    Table::new(root).await.unwrap()
}

#[tokio::test]
async fn read_falls_back_to_storage_when_metadata_table_lost_a_commit() {
    let dir = tempdir().unwrap();
    let table = table_with_lost_metadata_commit(dir.path().to_str().unwrap()).await;

    let got = rows(&table.read(&ReadOptions::new()).await.unwrap());
    assert_eq!(
        got,
        vec![("a".to_string(), 1), ("b".to_string(), 2)],
        "the lost commit's row must still be read"
    );
}

#[tokio::test]
async fn upsert_is_refused_when_metadata_table_lost_a_commit() {
    let dir = tempdir().unwrap();
    let mut table = table_with_lost_metadata_commit(dir.path().to_str().unwrap()).await;

    let err = table
        .upsert([batch(&[("b", 22)])])
        .await
        .expect_err("an upsert over a metadata table gap must be refused");
    match err {
        CoreError::Write(message) => {
            assert!(message.contains("metadata table"), "{message}");
            assert!(message.contains("rebuild"), "{message}");
        }
        other => panic!("expected a write error, got {other:?}"),
    }

    let got = rows(&table.read(&ReadOptions::new()).await.unwrap());
    assert_eq!(got, vec![("a".to_string(), 1), ("b".to_string(), 2)]);
}
