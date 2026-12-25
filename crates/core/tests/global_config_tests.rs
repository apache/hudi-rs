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

//! Read settings that `hudi-defaults.conf` gives user tables do not change metadata table reads.
//! The test has a binary of its own because every table opened in the process reads that file.

use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::{ReadOptions, Table};
use tempfile::tempdir;

fn batch(id: &str, value: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![id])),
            Arc::new(Int64Array::from(vec![value])),
        ],
    )
    .unwrap()
}

async fn open(path: &Path) -> Table {
    Table::new(path.to_str().unwrap()).await.unwrap()
}

async fn rows(path: &Path) -> Vec<(String, i64)> {
    let mut rows = Vec::new();
    for batch in open(path).await.read(&ReadOptions::new()).await.unwrap() {
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        let values = batch
            .column_by_name("value")
            .unwrap()
            .as_primitive::<Int64Type>();
        rows.extend((0..batch.num_rows()).map(|i| (ids.value(i).to_string(), values.value(i))));
    }
    rows.sort();
    rows
}

/// The keys of the metadata table's `files` records, read without the fallback to listing storage
/// that planning has.
async fn metadata_keys(path: &Path) -> Vec<String> {
    let files = open(path)
        .await
        .read_metadata_table_files_partition_arrow(&[])
        .await
        .unwrap();
    let keys = files.column_by_name("key").unwrap().as_string::<i32>();
    let mut keys: Vec<String> = keys.iter().flatten().map(str::to_string).collect();
    keys.sort();
    keys
}

fn expected(a: i64) -> Vec<(String, i64)> {
    [("a", a), ("b", 1), ("c", 1)]
        .map(|(id, value)| (id.to_string(), value))
        .to_vec()
}

#[tokio::test]
async fn test_metadata_table_reads_ignore_global_read_settings() {
    let conf_dir = tempdir().unwrap();
    let defaults = conf_dir.path().join("hudi-defaults.conf");
    // SAFETY: the only test in this binary, so nothing reads the environment concurrently.
    unsafe { std::env::set_var("HUDI_CONF_DIR", conf_dir.path()) };

    let mut wrong = Vec::new();
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for setting in [
            "hoodie.datasource.merge.type=skip_merge",
            "hoodie.read.use.read_optimized.mode=true",
            "hoodie.read.file.group.reader.version=1",
            "hoodie.merge.use.record.positions=true",
        ] {
            let case = format!("{table_type:?} with {setting}");
            let dir = tempdir().unwrap();
            let path = dir.path();
            std::fs::write(&defaults, "").unwrap();
            Table::create(path.to_str().unwrap())
                .with_table_name("trips")
                .with_record_key_fields(["id"])
                .with_table_type(table_type.clone())
                .create()
                .await
                .unwrap();

            // Each append is a log block in the metadata table, so its listing is complete only
            // when they are merged. No data file group has a log file yet.
            std::fs::write(&defaults, setting).unwrap();
            for id in ["a", "b", "c"] {
                open(path).await.append([batch(id, 1)]).await.unwrap();
            }
            let keys = metadata_keys(path).await;
            if keys != [".", "__all_partitions__"] {
                wrong.push(format!("{case}: metadata records {keys:?}"));
            }
            let after_appends = rows(path).await;
            if after_appends != expected(1) {
                wrong.push(format!("{case}: after the appends {after_appends:?}"));
            }

            // The upsert finds the key's file group through the metadata table.
            open(path).await.upsert([batch("a", 2)]).await.unwrap();
            if table_type == TableTypeValue::MergeOnRead && setting.ends_with("skip_merge") {
                // The user table itself still follows the setting.
                let mut unmerged = expected(1);
                unmerged.insert(1, ("a".to_string(), 2));
                let read = rows(path).await;
                if read != unmerged {
                    wrong.push(format!("{case}: unmerged read {read:?}"));
                }
            }
            std::fs::write(&defaults, "").unwrap();
            let after_upsert = rows(path).await;
            if after_upsert != expected(2) {
                wrong.push(format!("{case}: after the upsert {after_upsert:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "wrong results:\n{}", wrong.join("\n"));
}
