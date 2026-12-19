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
//! VECTOR tables written by hudi-rs, shared by the write and Spark parity tests.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, Float64Array, Int8Array, Int32Array,
    Int64Array, RecordBatch,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::Table;

pub type Vectors = (Option<Vec<f32>>, Option<Vec<f64>>, Option<Vec<i8>>);

/// `e4` has `e1`'s type, so the commit schema refers to `e1`'s `fixed` by name; it holds
/// `e1`'s values negated.
pub const COLUMNS: [(&str, &str); 4] = [
    ("e1", "VECTOR(4)"),
    ("e2", "VECTOR(3, DOUBLE)"),
    ("e3", "VECTOR(5, INT8)"),
    ("e4", "VECTOR(4)"),
];

/// The `e4` value of a row whose `e1` is `e1`.
pub fn negated(e1: &[f32]) -> Vec<f32> {
    e1.iter().map(|v| -v).collect()
}

pub fn f32s(key: i32) -> Vec<f32> {
    (0..4).map(|i| key as f32 + 0.25 * i as f32).collect()
}

pub fn f64s(key: i32) -> Vec<f64> {
    (0..3)
        .map(|i| f64::from(key) * -1.5 + f64::from(i))
        .collect()
}

pub fn i8s(key: i32) -> Vec<i8> {
    (0..5)
        .map(|i| ((key * 61 + i * 67 + 128).rem_euclid(256) - 128) as i8)
        .collect()
}

pub fn vectors(key: Option<i32>) -> Vectors {
    (key.map(f32s), key.map(f64s), key.map(i8s))
}

/// A `FixedSizeList` column the way PyArrow builds one: a nullable `item` field, with a null
/// vector's slots holding null items.
pub fn list<T: Clone>(
    rows: &[Option<Vec<T>>],
    dimension: usize,
    values: impl Fn(Vec<Option<T>>) -> ArrayRef,
) -> ArrayRef {
    let mut items = Vec::new();
    for row in rows {
        match row {
            Some(v) => items.extend(v.iter().cloned().map(Some)),
            None => items.extend(std::iter::repeat_n(None::<T>, dimension)),
        }
    }
    let values = values(items);
    let item = Arc::new(Field::new("item", values.data_type().clone(), true));
    Arc::new(FixedSizeListArray::new(
        item,
        dimension as i32,
        values,
        Some(NullBuffer::from(
            rows.iter().map(Option::is_some).collect::<Vec<_>>(),
        )),
    ))
}

/// Rows of `id`, three vector columns and the ordering field `ts`; `tagged` sets the
/// `hudi_type` descriptors.
pub fn batch(rows: &[(i32, Option<i32>)], tagged: bool, ts: i64) -> RecordBatch {
    let keys: Vec<Vectors> = rows.iter().map(|(_, key)| vectors(*key)).collect();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(
            rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        )),
        list(
            &keys.iter().map(|v| v.0.clone()).collect::<Vec<_>>(),
            4,
            |v| Arc::new(Float32Array::from(v)),
        ),
        list(
            &keys.iter().map(|v| v.1.clone()).collect::<Vec<_>>(),
            3,
            |v| Arc::new(Float64Array::from(v)),
        ),
        list(
            &keys.iter().map(|v| v.2.clone()).collect::<Vec<_>>(),
            5,
            |v| Arc::new(Int8Array::from(v)),
        ),
        list(
            &keys
                .iter()
                .map(|v| v.0.as_deref().map(negated))
                .collect::<Vec<_>>(),
            4,
            |v| Arc::new(Float32Array::from(v)),
        ),
    ];
    let mut fields = vec![Field::new("id", DataType::Int32, false)];
    for ((name, descriptor), column) in COLUMNS.iter().zip(&columns[1..]) {
        let field = Field::new(*name, column.data_type().clone(), true);
        fields.push(if tagged {
            field.with_metadata(HashMap::from([(
                "hudi_type".to_string(),
                descriptor.to_string(),
            )]))
        } else {
            field
        });
    }
    fields.push(Field::new("ts", DataType::Int64, false));
    let mut columns = columns;
    columns.push(Arc::new(Int64Array::from(vec![ts; rows.len()])));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

pub async fn create_table(root: &Path, kind: TableTypeValue) -> Table {
    Table::create(root.to_str().unwrap())
        .with_table_name("vectors")
        .with_table_type(kind)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap()
}

/// Append tagged vectors, then upsert untagged `FixedSizeList`s, which take the table's vector
/// types; on a MOR table the upsert goes to log files. Returns the rows a snapshot holds.
pub async fn write_table(root: &Path, kind: TableTypeValue) -> BTreeMap<i32, Vectors> {
    let mut table = create_table(root, kind).await;
    table
        .append([batch(&[(1, Some(1)), (2, Some(2)), (3, None)], true, 1)])
        .await
        .unwrap();
    let mut table = Table::new(root.to_str().unwrap()).await.unwrap();
    table
        .upsert([batch(&[(1, None), (3, Some(-3)), (4, Some(127))], false, 2)])
        .await
        .unwrap();
    [
        (1, vectors(None)),
        (2, vectors(Some(2))),
        (3, vectors(Some(-3))),
        (4, vectors(Some(127))),
    ]
    .into()
}
