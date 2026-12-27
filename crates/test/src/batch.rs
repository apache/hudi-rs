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

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use std::sync::Arc;

/// Builds a non-nullable batch with columns `id`, `value`.
pub fn batch(rows: Vec<(&str, i64)>) -> RecordBatch {
    two_column_batch(&rows, "value")
}

/// Builds a non-nullable batch with columns `id`, `v`.
pub fn id_v_batch(rows: &[(&str, i64)]) -> RecordBatch {
    two_column_batch(rows, "v")
}

fn two_column_batch(rows: &[(&str, i64)], value_column: &str) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))) as ArrayRef,
        ),
        (
            value_column,
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))) as ArrayRef,
        ),
    ])
    .unwrap()
}

/// Builds a non-nullable batch with columns `id`, `value`, `event_time`.
pub fn ordered_batch(rows: Vec<(&str, i64, i64)>) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))) as ArrayRef,
        ),
        (
            "value",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.1))) as ArrayRef,
        ),
        (
            "event_time",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))) as ArrayRef,
        ),
    ])
    .unwrap()
}

/// Builds a non-nullable batch with columns `id`, `city`, `value`.
pub fn partitioned_batch(rows: Vec<(&str, &str, i64)>) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))) as ArrayRef,
        ),
        (
            "city",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))) as ArrayRef,
        ),
        (
            "value",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))) as ArrayRef,
        ),
    ])
    .unwrap()
}

/// Builds a non-nullable batch with columns `id`, `city`, `ts`, `v`.
pub fn compaction_batch(rows: &[(&str, &str, i64, i64)]) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.0))) as ArrayRef,
        ),
        (
            "city",
            Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))) as ArrayRef,
        ),
        (
            "ts",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))) as ArrayRef,
        ),
        (
            "v",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.3))) as ArrayRef,
        ),
    ])
    .unwrap()
}

/// Returns sorted id and value pairs across batches.
pub fn rows_by_id(batches: &[RecordBatch]) -> Vec<(String, i64)> {
    let mut rows = batches
        .iter()
        .flat_map(|batch| {
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let values = batch
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..batch.num_rows())
                .map(move |index| (ids.value(index).to_string(), values.value(index)))
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}
