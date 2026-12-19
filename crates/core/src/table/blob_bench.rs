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
//! Random access to out-of-line blobs: [`read_blob`] against reading each row's
//! range with its own request, one at a time and 64 at a time.
//!
//! ```text
//! cargo test -p hudi-core --lib blob_bench -- --ignored --nocapture
//! HUDI_BENCH_GET_LATENCY_MS=50 cargo test -p hudi-core --lib blob_bench -- --ignored --nocapture
//! ```
//!
//! Each case samples rows of a blob column whose references spread over container
//! files, at random or as one contiguous run, and reports the median wall time of
//! five rounds after a warmup, GET requests and MiB fetched, for each strategy, all
//! of which must return the same bytes. Two stores: the local file system, where the
//! cost is CPU and copying, and an in-memory store that waits a fixed time per GET
//! (`HUDI_BENCH_GET_LATENCY_MS`, default 20), standing in for an object store's
//! per-request latency. The timer covers only the read.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::builder::{BinaryBuilder, BooleanBuilder, Int64Builder, StringBuilder};
use arrow_array::{Array, ArrayRef, StructArray};
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use object_store::{ObjectStore, ObjectStoreExt};
use url::Url;

use crate::config::HudiConfigs;
use crate::storage::Storage;
use crate::storage::counting::CountingObjectStore;
use crate::table::blob::read_blob;

/// Blob size, container files, and blobs per container file.
const LAYOUTS: [(usize, usize, usize); 2] = [(4 << 10, 64, 256), (256 << 10, 64, 16)];
/// Rows sampled per case, at random and as one contiguous run.
const SAMPLES: [usize; 4] = [1, 16, 256, 1024];

fn get_latency() -> Duration {
    let ms = std::env::var("HUDI_BENCH_GET_LATENCY_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20);
    Duration::from_millis(ms)
}

/// Deterministic sample of `k` distinct rows below `n`.
fn sample(n: usize, k: usize, mut seed: u64) -> Vec<usize> {
    let mut rows: Vec<usize> = (0..n).collect();
    for i in 0..k.min(n) {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let j = i + (seed as usize) % (n - i);
        rows.swap(i, j);
    }
    rows.truncate(k.min(n));
    rows
}

fn blob_column(refs: &[(String, i64, i64)]) -> StructArray {
    let mut types = StringBuilder::new();
    let mut data = BinaryBuilder::new();
    let (mut paths, mut offsets, mut lengths, mut managed) = (
        StringBuilder::new(),
        Int64Builder::new(),
        Int64Builder::new(),
        BooleanBuilder::new(),
    );
    for (path, offset, length) in refs {
        types.append_value("OUT_OF_LINE");
        data.append_null();
        paths.append_value(path);
        offsets.append_value(*offset);
        lengths.append_value(*length);
        managed.append_value(true);
    }
    let reference = StructArray::from(vec![
        (
            Arc::new(Field::new("external_path", DataType::Utf8, false)),
            Arc::new(paths.finish()) as ArrayRef,
        ),
        (
            Arc::new(Field::new("offset", DataType::Int64, true)),
            Arc::new(offsets.finish()) as ArrayRef,
        ),
        (
            Arc::new(Field::new("length", DataType::Int64, true)),
            Arc::new(lengths.finish()) as ArrayRef,
        ),
        (
            Arc::new(Field::new("managed", DataType::Boolean, false)),
            Arc::new(managed.finish()) as ArrayRef,
        ),
    ]);
    StructArray::from(vec![
        (
            Arc::new(Field::new("type", DataType::Utf8, false)),
            Arc::new(types.finish()) as ArrayRef,
        ),
        (
            Arc::new(Field::new("data", DataType::Binary, true)),
            Arc::new(data.finish()) as ArrayRef,
        ),
        (
            Arc::new(Field::new("reference", reference.data_type().clone(), true)),
            Arc::new(reference) as ArrayRef,
        ),
    ])
}

/// Rounds timed per case, after one warmup round.
const ROUNDS: usize = 5;

fn median(mut times: Vec<Duration>) -> Duration {
    times.sort();
    times[times.len() / 2]
}

/// The median read time, GETs and bytes of `read_blob` and of one GET per row.
async fn measure(
    store: &Arc<dyn ObjectStore>,
    base: &Url,
    prefix: &str,
    picked: &[(String, i64, i64)],
) -> ((Duration, usize, usize), Duration, Duration) {
    let column = blob_column(picked);
    let (mut batched_times, mut per_row_times, mut parallel_times) =
        (Vec::new(), Vec::new(), Vec::new());
    let mut batched_counts = (0, 0);
    for round in 0..=ROUNDS {
        let (counting, counts) = CountingObjectStore::new(store.clone());
        let storage =
            Storage::new_with_object_store(base.clone(), counting, Arc::new(HudiConfigs::empty()));
        let timer = Instant::now();
        let batched = read_blob(&storage, &column).await.unwrap();
        let elapsed = timer.elapsed();
        batched_counts = (counts.gets(), counts.bytes_read());

        let (counting, counts) = CountingObjectStore::new(store.clone());
        let timer = Instant::now();
        let mut per_row: Vec<Bytes> = Vec::with_capacity(picked.len());
        for (path, offset, length) in picked {
            let range = *offset as u64..(*offset + *length) as u64;
            let location = ObjPath::from(format!("{prefix}{path}"));
            per_row.push(counting.get_range(&location, range).await.unwrap());
        }
        let per_row_elapsed = timer.elapsed();
        assert_eq!(counts.gets(), picked.len());

        let timer = Instant::now();
        let parallel: Vec<Bytes> = futures::stream::iter(picked)
            .map(|(path, offset, length)| {
                let range = *offset as u64..(*offset + *length) as u64;
                let location = ObjPath::from(format!("{prefix}{path}"));
                async move { store.get_range(&location, range).await.unwrap() }
            })
            .buffered(64)
            .collect()
            .await;
        let parallel_elapsed = timer.elapsed();

        for (i, (bytes, again)) in per_row.iter().zip(&parallel).enumerate() {
            assert_eq!(batched.value(i), bytes.as_ref(), "row {i}");
            assert_eq!(bytes, again, "row {i}");
        }
        if round > 0 {
            batched_times.push(elapsed);
            per_row_times.push(per_row_elapsed);
            parallel_times.push(parallel_elapsed);
        }
    }
    (
        (median(batched_times), batched_counts.0, batched_counts.1),
        median(per_row_times),
        median(parallel_times),
    )
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "benchmark; run explicitly"]
async fn blob_bench() {
    let head = std::process::Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_default();
    let latency = get_latency();
    println!("commit {head}; {ROUNDS} rounds after a warmup, medians");
    println!(
        "{:>10} {:>6} {:>5} {:>10} | {:>10} {:>5} {:>8} | {:>12} {:>12}",
        "store", "blob", "rows", "access", "read_blob", "GETs", "MiB", "row, serial", "row, 64 x"
    );
    let dir = tempfile::tempdir().unwrap();
    for (blob_size, files, per_file) in LAYOUTS {
        let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let mut refs = Vec::with_capacity(files * per_file);
        for f in 0..files {
            let path = format!("blobs/{}k-{f}.bin", blob_size >> 10);
            // Each file's bytes depend on its index, so a read of the wrong file fails.
            let bytes: Vec<u8> = (0..blob_size * per_file)
                .map(|i| ((i + f) % 251) as u8)
                .collect();
            let local = dir.path().join(&path);
            std::fs::create_dir_all(local.parent().unwrap()).unwrap();
            std::fs::write(&local, &bytes).unwrap();
            memory
                .put(
                    &ObjPath::from(format!("t/{path}")),
                    Bytes::from(bytes).into(),
                )
                .await
                .unwrap();
            for b in 0..per_file {
                refs.push((path.clone(), (b * blob_size) as i64, blob_size as i64));
            }
        }
        let throttled: Arc<dyn ObjectStore> = Arc::new(ThrottledStore::new(
            memory,
            ThrottleConfig {
                wait_get_per_call: latency,
                ..Default::default()
            },
        ));
        let local: Arc<dyn ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let stores = [
            ("local", local, Url::parse("file:///").unwrap(), ""),
            (
                "latency",
                throttled,
                Url::parse("memory:///t").unwrap(),
                "t/",
            ),
        ];
        for (name, store, base, prefix) in &stores {
            for k in SAMPLES {
                let random = sample(refs.len(), k, 0x9E37_79B9_7F4A_7C15 ^ k as u64);
                let start = (refs.len() / 3).min(refs.len() - k);
                let contiguous: Vec<usize> = (start..start + k).collect();
                for (access, rows) in [("random", random), ("contiguous", contiguous)] {
                    let picked: Vec<_> = rows.iter().map(|&r| refs[r].clone()).collect();
                    let ((t, gets, bytes), serial, parallel) =
                        measure(store, base, prefix, &picked).await;
                    let ms = |d: Duration| d.as_secs_f64() * 1e3;
                    println!(
                        "{:>10} {:>5}K {:>5} {:>10} | {:>8.2}ms {:>5} {:>8.2} | {:>10.2}ms {:>10.2}ms",
                        name,
                        blob_size >> 10,
                        k,
                        access,
                        ms(t),
                        gets,
                        bytes as f64 / (1 << 20) as f64,
                        ms(serial),
                        ms(parallel),
                    );
                }
            }
        }
    }
}
