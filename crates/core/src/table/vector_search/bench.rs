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
//! Times a brute-force search over a table of random `VECTOR(128)` rows and checks its
//! result against a sort of every distance.
//!
//! ```text
//! HUDI_BENCH_ROWS=200000 cargo test -p hudi-core --release --lib vector_search::bench -- --ignored --nocapture
//! ```

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, FixedSizeListArray, Float32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};

use super::{DISTANCE_COLUMN, DistanceMetric, VectorSearch};
use crate::table::{ReadOptions, Table};

const DIMENSION: usize = 128;
const ROWS_PER_BATCH: usize = 50_000;

fn random_values(seed: &mut u64, len: usize) -> Vec<f32> {
    (0..len)
        .map(|_| {
            *seed ^= *seed << 13;
            *seed ^= *seed >> 7;
            *seed ^= *seed << 17;
            (*seed % 2001) as f32 / 1000.0 - 1.0
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark"]
async fn vector_search_throughput() {
    let rows: usize = std::env::var("HUDI_BENCH_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200_000);
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("bench")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let item = Arc::new(Field::new("element", DataType::Float32, false));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "embedding",
            DataType::FixedSizeList(item.clone(), DIMENSION as i32),
            true,
        )
        .with_metadata(HashMap::from([(
            "hudi_type".to_string(),
            format!("VECTOR({DIMENSION})"),
        )])),
    ]));
    let mut seed = 42_u64;
    let mut corpus: Vec<f32> = Vec::with_capacity(rows * DIMENSION);
    let mut batches = Vec::new();
    for start in (0..rows).step_by(ROWS_PER_BATCH) {
        let len = ROWS_PER_BATCH.min(rows - start);
        let values = random_values(&mut seed, len * DIMENSION);
        corpus.extend_from_slice(&values);
        batches.push(
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        (start..start + len).map(|i| i as i64),
                    )) as ArrayRef,
                    Arc::new(FixedSizeListArray::new(
                        item.clone(),
                        DIMENSION as i32,
                        Arc::new(Float32Array::from(values)),
                        None,
                    )),
                ],
            )
            .unwrap(),
        );
    }
    let write = Instant::now();
    table.append(batches).await.unwrap();
    println!("wrote {rows} rows in {:.1?}", write.elapsed());

    let query: Vec<f64> = random_values(&mut seed, DIMENSION)
        .into_iter()
        .map(f64::from)
        .collect();
    let k = 10;
    let search = VectorSearch::new("embedding", k).with_metric(DistanceMetric::L2);
    let mut result = None;
    for run in 0..3 {
        let start = Instant::now();
        result = Some(
            table
                .vector_search(&search, &query, &ReadOptions::new())
                .await
                .unwrap(),
        );
        let elapsed = start.elapsed();
        println!(
            "run {run}: {rows} rows x {DIMENSION} dims in {elapsed:.2?}, {:.0} rows/s",
            rows as f64 / elapsed.as_secs_f64()
        );
    }

    let mut oracle: Vec<(f64, i64)> = corpus
        .chunks_exact(DIMENSION)
        .enumerate()
        .map(|(id, vector)| {
            let squared: f64 = vector
                .iter()
                .zip(&query)
                .map(|(a, b)| (f64::from(*a) - b).powi(2))
                .sum();
            (squared.sqrt(), id as i64)
        })
        .collect();
    oracle.sort_by(|a, b| a.0.total_cmp(&b.0));
    let result = result.unwrap();
    let ids = result
        .column_by_name("id")
        .unwrap()
        .as_primitive::<Int64Type>();
    let distances = result
        .column_by_name(DISTANCE_COLUMN)
        .unwrap()
        .as_primitive::<arrow_array::types::Float64Type>();
    for (row, (distance, _)) in oracle.iter().take(k).enumerate() {
        assert!((distances.value(row) - distance).abs() < 1e-9);
    }
    let mut expected: Vec<i64> = oracle.iter().take(k).map(|(_, id)| *id).collect();
    let mut actual = ids.values().to_vec();
    expected.sort_unstable();
    actual.sort_unstable();
    assert_eq!(actual, expected);
}
