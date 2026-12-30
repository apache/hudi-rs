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
//! CPU cost of one merged chunk, without I/O. Run it in release mode:
//! `cargo test -p hudi-core --release --lib merge_cpu_bench -- --ignored --nocapture`

use crate::config::table::HudiTableConfig;
use crate::file_group::log_file::log_block::{
    BlockMetadataKey, BlockType, LogBlock, LogBlockContent,
};
use crate::file_group::log_file::log_format::LogFormatVersion;
use crate::file_group::reader_v2::buffer::HoodieFileGroupRecordBuffer;
use crate::file_group::reader_v2::buffer::key_based::KeyBasedFileGroupRecordBuffer;
use crate::file_group::reader_v2::merge_iterator::{FileGroupMergeStream, new_stream_stats_handle};
use crate::file_group::reader_v2::reader_context::ReaderContext;
use crate::file_group::reader_v2::schema_handler::FileGroupReaderSchemaHandler;
use crate::file_group::record_batches::RecordBatches;
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

const MERGE_MODE: &str = "COMMIT_TIME_ORDERING";

/// Base rows shared by every case, so per-chunk figures stay comparable across them.
const TOTAL_ROWS: usize = 262_144;

/// Rows per log block, matching what the log scan feeds the buffer at a time.
const LOG_BLOCK_ROWS: usize = 8192;

/// What a worker thread may be blocked for, in microseconds. Tokio's guidance is
/// "tens of microseconds"; 100 is the round number at the permissive end of that.
const WORKER_BUDGET_US: f64 = 100.0;

/// `_hoodie_record_key` and `ts`, then `n_extra` payload columns cycling
/// Int64 / Float64 / Utf8 so the merge moves more than one kind of array.
fn wide_schema(n_extra: usize) -> SchemaRef {
    let mut fields = vec![
        Field::new("_hoodie_record_key", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
    ];
    for i in 0..n_extra {
        let (name, ty) = match i % 3 {
            0 => (format!("i_{i}"), DataType::Int64),
            1 => (format!("f_{i}"), DataType::Float64),
            _ => (format!("s_{i}"), DataType::Utf8),
        };
        fields.push(Field::new(name, ty, true));
    }
    Arc::new(Schema::new(fields))
}

/// A batch of exactly these keys, so that log updates can be spread over the base's key space.
fn batch_for_keys(schema: &SchemaRef, idx: &[usize], ts: i64) -> RecordBatch {
    let n = idx.len();
    let keys: Vec<String> = idx.iter().map(|i| format!("k{i:09}")).collect();
    let mut cols: Vec<Arc<dyn Array>> = vec![
        Arc::new(StringArray::from(keys)),
        Arc::new(Int64Array::from(vec![ts; n])),
    ];
    for f in schema.fields().iter().skip(2) {
        let col: Arc<dyn Array> = match f.data_type() {
            DataType::Int64 => Arc::new(Int64Array::from(
                idx.iter().map(|i| *i as i64).collect::<Vec<_>>(),
            )),
            DataType::Float64 => Arc::new(Float64Array::from(
                idx.iter().map(|i| *i as f64 * 1.5).collect::<Vec<_>>(),
            )),
            _ => Arc::new(StringArray::from(
                idx.iter()
                    .map(|i| format!("v-{i}-payload"))
                    .collect::<Vec<_>>(),
            )),
        };
        cols.push(col);
    }
    RecordBatch::try_new(schema.clone(), cols).unwrap()
}

fn contiguous_batch(schema: &SchemaRef, start: usize, n: usize, ts: i64) -> RecordBatch {
    batch_for_keys(schema, &(start..start + n).collect::<Vec<_>>(), ts)
}

fn build_buffer(schema: &SchemaRef) -> KeyBasedFileGroupRecordBuffer {
    let mut ctx = ReaderContext::empty();
    ctx.table_config.insert(
        HudiTableConfig::OrderingFields.as_ref().to_string(),
        "ts".to_string(),
    );
    ctx.rebuild_record_context(String::new());
    let mut handler = FileGroupReaderSchemaHandler::new()
        .with_table_schema(schema.clone())
        .with_data_schema(schema.clone());
    let key_field = ctx.record_key_field().to_string();
    let ordering = ctx.record_context.ordering_field_names.clone();
    handler
        .prepare_required_schema(
            true,
            &[key_field],
            &ordering,
            &ctx.table_config,
            false,
            MERGE_MODE,
        )
        .unwrap();
    ctx.schema_handler = handler;
    KeyBasedFileGroupRecordBuffer::new(Arc::new(ctx), MERGE_MODE.to_string(), false).unwrap()
}

struct Case {
    cols: usize,
    rows_per_chunk: usize,
    /// Percentage of base keys carrying a log update. Must divide 100.
    log_pct: usize,
}

struct Measurement {
    median_us: f64,
    p95_us: f64,
    ns_per_row: f64,
}

fn run(case: &Case) -> Measurement {
    let schema = wide_schema(case.cols - 2);
    let mut buffer = build_buffer(&schema);

    // Log side: every `stride`-th key, fed one block at a time. `ts = 2` beats the
    // base's `ts = 1`, so each of these keys is an update rather than a no-op.
    let stride = 100 / case.log_pct;
    let log_keys: Vec<usize> = (0..TOTAL_ROWS).step_by(stride).collect();
    for chunk in log_keys.chunks(LOG_BLOCK_ROWS) {
        let mut header = HashMap::new();
        header.insert(
            BlockMetadataKey::InstantTime,
            "20260101000000000".to_string(),
        );
        let mut block = LogBlock::new(
            LogFormatVersion::V1,
            BlockType::ParquetData,
            header,
            LogBlockContent::Records(RecordBatches::new_with_data_batches(vec![batch_for_keys(
                &schema, chunk, 2,
            )])),
            HashMap::new(),
        );
        buffer.process_data_block(&mut block).unwrap();
    }

    // Base side: one batch per simulated parquet row group.
    let batches: Vec<RecordBatch> = (0..TOTAL_ROWS / case.rows_per_chunk)
        .map(|c| contiguous_batch(&schema, c * case.rows_per_chunk, case.rows_per_chunk, 1))
        .collect();
    use futures::StreamExt;
    let base: crate::file_group::reader_v2::merge_iterator::BaseBatchStream =
        futures::stream::iter(batches.into_iter().map(Ok)).boxed();

    let mut iter = FileGroupMergeStream::new_buffered(
        Box::new(buffer),
        base,
        schema.clone(),
        schema,
        None,
        new_stream_stats_handle(),
    );

    // Timed per call, because the cost of one chunk decides which thread may run the merge.
    let mut per_chunk_us: Vec<f64> = Vec::new();
    let mut rows = 0usize;
    loop {
        let started = Instant::now();
        let Some(next) = futures::executor::block_on(iter.next_chunk()) else {
            break;
        };
        per_chunk_us.push(started.elapsed().as_secs_f64() * 1e6);
        rows += next.unwrap().num_rows();
    }

    // Every log key exists in the base, so nothing is inserted and nothing is dropped.
    // Without this, a fixture that stopped merging would report a very fast nothing.
    assert_eq!(
        rows, TOTAL_ROWS,
        "expected every base row to survive the merge; the fixture is wrong"
    );

    per_chunk_us.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median_us = per_chunk_us[per_chunk_us.len() / 2];
    let p95_us = per_chunk_us[(per_chunk_us.len() * 95 / 100).min(per_chunk_us.len() - 1)];
    Measurement {
        median_us,
        p95_us,
        ns_per_row: median_us * 1000.0 / case.rows_per_chunk as f64,
    }
}

#[test]
#[ignore = "benchmark; run explicitly with --release --ignored"]
fn merge_cpu_per_chunk() {
    // Real parquet row groups run to 100k rows. The small chunks show how short a poll can get,
    // see section 14.3 of docs/reader-design.md.
    let cases = [
        Case {
            cols: 3,
            rows_per_chunk: 1024,
            log_pct: 10,
        },
        Case {
            cols: 3,
            rows_per_chunk: 8192,
            log_pct: 10,
        },
        Case {
            cols: 3,
            rows_per_chunk: 65_536,
            log_pct: 10,
        },
        Case {
            cols: 12,
            rows_per_chunk: 1024,
            log_pct: 10,
        },
        Case {
            cols: 12,
            rows_per_chunk: 8192,
            log_pct: 10,
        },
        Case {
            cols: 12,
            rows_per_chunk: 65_536,
            log_pct: 10,
        },
        Case {
            cols: 12,
            rows_per_chunk: 131_072,
            log_pct: 10,
        },
        // How much of the base a delta commit actually touches.
        Case {
            cols: 12,
            rows_per_chunk: 8192,
            log_pct: 1,
        },
        Case {
            cols: 12,
            rows_per_chunk: 8192,
            log_pct: 50,
        },
    ];

    // The first run pays allocator warm-up and page faults that are not merge cost.
    let _ = run(&cases[0]);

    println!(
        "\n{:>5} {:>10} {:>8} {:>12} {:>12} {:>11}  vs worker budget",
        "cols", "rows/chunk", "log%", "median µs", "p95 µs", "ns/row"
    );
    println!("{}", "-".repeat(92));
    for case in &cases {
        let m = run(case);
        let verdict = if m.median_us <= WORKER_BUDGET_US {
            "within".to_string()
        } else {
            format!("{:.0}x over", m.median_us / WORKER_BUDGET_US)
        };
        println!(
            "{:>5} {:>10} {:>7}% {:>12.1} {:>12.1} {:>11.1}  {verdict}",
            case.cols, case.rows_per_chunk, case.log_pct, m.median_us, m.p95_us, m.ns_per_row
        );
    }
    println!(
        "\nworker budget = {WORKER_BUDGET_US:.0} µs; base rows = {TOTAL_ROWS}, in memory, no I/O\n"
    );
}
