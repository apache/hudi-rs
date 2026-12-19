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
//! Times repeated reads of one copy-on-write table through one handle: point
//! reads by record key, with and without `hoodie.metadata.enable=false`,
//! against reads of the whole table.
//!
//! ```text
//! HUDI_BENCH_READS=200 cargo test -p hudi-core --release --lib read_bench -- --ignored --nocapture
//! ```

use std::time::{Duration, Instant};

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};

use crate::config::read_options::ReadOptions;
use crate::table::Table;

const ROWS: usize = 20_000;

fn key(i: usize) -> String {
    format!("key{i:06}")
}

fn rows() -> RecordBatch {
    RecordBatch::try_new(
        std::sync::Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ])),
        vec![
            std::sync::Arc::new(StringArray::from_iter_values((0..ROWS).map(key))),
            std::sync::Arc::new(Int64Array::from_iter_values(0..ROWS as i64)),
            std::sync::Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|i| format!("name-{i}")),
            )),
        ],
    )
    .unwrap()
}

/// The `value` of each row read, which must be exactly `expected`.
fn assert_values(batches: &[RecordBatch], expected: &[i64]) {
    let mut values: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let column = b
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..column.len())
                .map(|i| column.value(i))
                .collect::<Vec<_>>()
        })
        .collect();
    values.sort_unstable();
    assert_eq!(values, expected);
}

struct Timings(Vec<Duration>);

impl Timings {
    fn report(mut self, label: &str) {
        self.0.sort_unstable();
        let ms = |d: Duration| d.as_secs_f64() * 1e3;
        let n = self.0.len();
        println!(
            "{label:<44} n={n:<4} median={:>7.3} ms  p10={:>7.3}  p90={:>7.3}  max={:>7.3}",
            ms(self.0[n / 2]),
            ms(self.0[n / 10]),
            ms(self.0[n * 9 / 10]),
            ms(self.0[n - 1]),
        );
    }
}

fn load_average() -> String {
    std::process::Command::new("sysctl")
        .args(["-n", "vm.loadavg"])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default()
}

async fn time_point_reads(table: &Table, reads: usize) -> Timings {
    let mut timings = Vec::with_capacity(reads);
    for n in 0..reads {
        let i = (n * 7919) % ROWS;
        let options = ReadOptions::new()
            .with_filters([("id", "=", key(i).as_str())])
            .unwrap();
        let start = Instant::now();
        let batches = table.read(&options).await.unwrap();
        timings.push(start.elapsed());
        assert_values(&batches, &[i as i64]);
    }
    Timings(timings)
}

async fn time_full_reads(table: &Table, reads: usize) -> Timings {
    let expected: Vec<i64> = (0..ROWS as i64).collect();
    let mut timings = Vec::with_capacity(reads);
    for _ in 0..reads {
        let start = Instant::now();
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        timings.push(start.elapsed());
        assert_values(&batches, &expected);
    }
    Timings(timings)
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; run on demand"]
async fn bench_repeated_point_reads() {
    let reads: usize = std::env::var("HUDI_BENCH_READS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut table = Table::create(path)
        .with_table_name("bench")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.append([rows()]).await.unwrap();
    let partitions = table.get_metadata_table_partitions();
    println!("metadata partitions: {partitions:?}");
    println!(
        "load average before: {} (debug_assertions: {})",
        load_average(),
        cfg!(debug_assertions)
    );

    let mdt_on = Table::new(path).await.unwrap();
    let mdt_off = Table::new_with_options(path, [("hoodie.metadata.enable", "false")])
        .await
        .unwrap();
    // Warm each handle: the first read opens what later reads may reuse.
    time_point_reads(&mdt_on, 3).await;
    time_point_reads(&mdt_off, 3).await;
    time_full_reads(&mdt_on, 3).await;

    time_point_reads(&mdt_on, reads).await.report("point read");
    time_point_reads(&mdt_off, reads)
        .await
        .report("point read, hoodie.metadata.enable=false");
    time_full_reads(&mdt_on, reads.div_ceil(4))
        .await
        .report("full read");
    println!("load average after: {}", load_average());
}
