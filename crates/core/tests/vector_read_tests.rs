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
//! Reads of Spark-written tables with VECTOR columns.
//!
//! `vector_cow` and `vector_mor` are Hudi's cross-engine fixtures: two rows whose vectors repeat
//! one value. `vector_gen_*` come from `crates/test/data/vector/generate.py`, with distinct
//! element values, null vectors, an update and a delete; their MOR tables keep updates in Avro or
//! Parquet log blocks.

use std::collections::BTreeMap;

use arrow::compute::concat_batches;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int8Type};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field};
use futures::TryStreamExt;
use hudi_core::config::read::HudiReadConfig;
use hudi_core::error::CoreError;
use hudi_core::file_group::reader::FileGroupReader;
use hudi_core::table::{ReadOptions, Table};
use hudi_test::vector::{vector_table_path, vector_table_path_fresh};

const READER_VERSIONS: [&str; 2] = ["1", "2"];

type Vectors = (Option<Vec<f32>>, Option<Vec<f64>>, Option<Vec<i8>>);

fn options(reader_version: &str) -> ReadOptions {
    ReadOptions::new().with_hudi_option(
        HudiReadConfig::FileGroupReaderVersion.as_ref(),
        reader_version,
    )
}

fn assert_vector_field(field: &Field, element: DataType, dimension: i32, descriptor: &str) {
    let DataType::FixedSizeList(item, size) = field.data_type() else {
        panic!("{} is {}", field.name(), field.data_type());
    };
    assert_eq!(item.name(), "element", "{}", field.name());
    assert_eq!(item.data_type(), &element, "{}", field.name());
    assert!(!item.is_nullable(), "{}", field.name());
    assert_eq!(*size, dimension, "{}", field.name());
    assert!(field.is_nullable(), "{}", field.name());
    assert_eq!(
        field.metadata().get("hudi_type").map(String::as_str),
        Some(descriptor),
        "{}",
        field.name()
    );
}

fn row_vectors(column: &ArrayRef, row: usize) -> Option<ArrayRef> {
    let list = column.as_fixed_size_list();
    (!list.is_null(row)).then(|| list.value(row))
}

/// Vectors by `id`, with every batch's vector fields checked against the expected types.
fn rows_by_id(batches: &[RecordBatch], dims: [i32; 3]) -> BTreeMap<i64, Vectors> {
    let schema = batches[0].schema();
    let batch = concat_batches(&schema, batches).unwrap();
    for (name, element, dim) in [
        ("embedding1", DataType::Float32, dims[0]),
        ("embedding2", DataType::Float64, dims[1]),
        ("embedding3", DataType::Int8, dims[2]),
    ] {
        let descriptor = match &element {
            DataType::Float32 => format!("VECTOR({dim})"),
            DataType::Float64 => format!("VECTOR({dim}, DOUBLE)"),
            _ => format!("VECTOR({dim}, INT8)"),
        };
        assert_vector_field(
            schema.field_with_name(name).unwrap(),
            element,
            dim,
            &descriptor,
        );
    }
    let id = arrow_cast::cast(batch.column_by_name("id").unwrap(), &DataType::Int64).unwrap();
    let id = id.as_primitive::<arrow_array::types::Int64Type>();
    let column = |name: &str| batch.column_by_name(name).unwrap().clone();
    let (e1, e2, e3) = (
        column("embedding1"),
        column("embedding2"),
        column("embedding3"),
    );
    (0..batch.num_rows())
        .map(|row| {
            let vectors = (
                row_vectors(&e1, row).map(|v| v.as_primitive::<Float32Type>().values().to_vec()),
                row_vectors(&e2, row).map(|v| v.as_primitive::<Float64Type>().values().to_vec()),
                row_vectors(&e3, row).map(|v| v.as_primitive::<Int8Type>().values().to_vec()),
            );
            (id.value(row), vectors)
        })
        .collect()
}

#[tokio::test]
async fn test_java_cross_engine_vector_tables() {
    for name in ["vector_cow", "vector_mor"] {
        let table = Table::new(vector_table_path(name).to_str().unwrap())
            .await
            .unwrap();
        for version in READER_VERSIONS {
            let eager = table.read(&options(version)).await.unwrap();
            let streamed: Vec<RecordBatch> = table
                .read_stream(&options(version))
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            for batches in [eager, streamed] {
                let rows = rows_by_id(&batches, [128, 128, 128]);
                assert_eq!(
                    rows.keys().copied().collect::<Vec<_>>(),
                    [1, 2],
                    "{name} v{version}"
                );
                for vectors in rows.values() {
                    let expected: Vectors = (
                        Some(vec![0.1; 128]),
                        Some(vec![0.2; 128]),
                        Some(vec![3; 128]),
                    );
                    assert_eq!(vectors, &expected, "{name} v{version}");
                }
            }
        }
    }
}

fn f32s(key: i64) -> Vec<f32> {
    (0..4).map(|i| key as f32 + 0.25 * i as f32).collect()
}

fn f64s(key: i64) -> Vec<f64> {
    (0..3).map(|i| key as f64 * 1.5 - i as f64).collect()
}

fn i8s(key: i64) -> Vec<i8> {
    (0..5)
        .map(|i| ((key * 61 + i * 67 + 128).rem_euclid(256) - 128) as i8)
        .collect()
}

/// The vectors `generate.py` writes for a row whose vector key is `key`.
fn generated(key: Option<i64>) -> Vectors {
    (key.map(f32s), key.map(f64s), key.map(i8s))
}

const GENERATED_TABLES: [&str; 3] = [
    "vector_gen_cow",
    "vector_gen_mor_avro",
    "vector_gen_mor_parquet",
];

#[tokio::test]
async fn test_generated_vector_tables_snapshot_and_time_travel() {
    for name in GENERATED_TABLES {
        let table = Table::new(vector_table_path(name).to_str().unwrap())
            .await
            .unwrap();
        let first_commit = table.get_timeline().completed_commits[0].timestamp.clone();
        for version in READER_VERSIONS {
            let snapshot = rows_by_id(&table.read(&options(version)).await.unwrap(), [4, 3, 5]);
            let expected: BTreeMap<i64, Vectors> = [
                (1, generated(Some(11))),
                (2, generated(None)),
                (4, generated(Some(4))),
                (5, generated(Some(5))),
            ]
            .into();
            assert_eq!(snapshot, expected, "{name} v{version} snapshot");

            let initial = table
                .read(&options(version).with_as_of_timestamp(&first_commit))
                .await
                .unwrap();
            let expected: BTreeMap<i64, Vectors> = [
                (1, generated(Some(1))),
                (2, generated(Some(2))),
                (3, generated(Some(3))),
                (4, generated(None)),
            ]
            .into();
            assert_eq!(
                rows_by_id(&initial, [4, 3, 5]),
                expected,
                "{name} v{version} first commit"
            );

            // Base files only: p1's base holds the upsert, p2's the insert, and the
            // delete of id 3 sits in a p1 log file.
            if name.contains("mor") {
                let read_optimized =
                    table
                        .read(&options(version).with_hudi_option(
                            HudiReadConfig::UseReadOptimizedMode.as_ref(),
                            "true",
                        ))
                        .await
                        .unwrap();
                let expected: BTreeMap<i64, Vectors> = [
                    (1, generated(Some(11))),
                    (2, generated(Some(2))),
                    (3, generated(Some(3))),
                    (4, generated(None)),
                    (5, generated(Some(5))),
                ]
                .into();
                assert_eq!(
                    rows_by_id(&read_optimized, [4, 3, 5]),
                    expected,
                    "{name} v{version} read-optimized"
                );
            }
        }
    }
}

#[tokio::test]
async fn test_generated_vector_tables_projection() {
    for name in GENERATED_TABLES {
        let table = Table::new(vector_table_path(name).to_str().unwrap())
            .await
            .unwrap();
        for version in READER_VERSIONS {
            // Only a vector column.
            let batches = table
                .read(&options(version).with_projection(["embedding3"]))
                .await
                .unwrap();
            let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
            assert_eq!(batch.num_columns(), 1, "{name} v{version}");
            assert_vector_field(
                batch.schema().field(0),
                DataType::Int8,
                5,
                "VECTOR(5, INT8)",
            );
            let mut actual: Vec<Option<Vec<i8>>> = (0..batch.num_rows())
                .map(|row| {
                    row_vectors(batch.column(0), row)
                        .map(|v| v.as_primitive::<Int8Type>().values().to_vec())
                })
                .collect();
            actual.sort();
            let mut expected = vec![None, Some(i8s(4)), Some(i8s(5)), Some(i8s(11))];
            expected.sort();
            assert_eq!(actual, expected, "{name} v{version} vector only");

            // A vector column between other columns, in a different order than the table's.
            let batches = table
                .read(&options(version).with_projection(["embedding2", "name", "id"]))
                .await
                .unwrap();
            let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
            let names: Vec<_> = batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone())
                .collect();
            assert_eq!(names, ["embedding2", "name", "id"], "{name} v{version}");
            let mut actual: Vec<(String, Option<Vec<f64>>)> = (0..batch.num_rows())
                .map(|row| {
                    (
                        batch.column(1).as_string::<i32>().value(row).to_string(),
                        row_vectors(batch.column(0), row)
                            .map(|v| v.as_primitive::<Float64Type>().values().to_vec()),
                    )
                })
                .collect();
            actual.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(
                actual,
                vec![
                    ("doc-1".to_string(), Some(f64s(11))),
                    ("doc-2".to_string(), None),
                    ("doc-4".to_string(), Some(f64s(4))),
                    ("doc-5".to_string(), Some(f64s(5))),
                ],
                "{name} v{version} vector with others"
            );
        }
    }
}

#[tokio::test]
async fn test_filter_on_vector_column_is_rejected() {
    let table = Table::new(vector_table_path("vector_gen_cow").to_str().unwrap())
        .await
        .unwrap();
    let options = ReadOptions::new()
        .with_filters([("embedding1", "=", "1")])
        .unwrap();
    let error = table.read(&options).await.unwrap_err();
    assert!(
        matches!(&error, CoreError::Unsupported(msg) if msg.contains("vector column 'embedding1'")),
        "{error}"
    );
}

#[tokio::test]
async fn test_compacting_a_vector_table_is_refused() {
    let mut table = Table::new(
        vector_table_path_fresh("vector_gen_mor_avro")
            .to_str()
            .unwrap(),
    )
    .await
    .unwrap();
    let error = table.compact().await.unwrap_err();
    assert!(
        matches!(&error, CoreError::Unsupported(msg) if msg.contains("vector column")),
        "{error}"
    );
}

/// A reader built from paths alone, as the C ABI, C++ and Python file-group readers build
/// one, takes the vector types from the base file's `hoodie.vector.columns` footer entry.
#[tokio::test]
async fn test_file_group_reader_from_paths_decodes_vectors() {
    for name in GENERATED_TABLES {
        let root = vector_table_path(name);
        let base_uri = root.to_str().unwrap();
        let table = Table::new(base_uri).await.unwrap();
        let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        for version in READER_VERSIONS {
            let reader = FileGroupReader::new_with_options(
                base_uri,
                [(HudiReadConfig::FileGroupReaderVersion.as_ref(), version)],
            )
            .await
            .unwrap();
            let mut eager = Vec::new();
            let mut streamed = Vec::new();
            for slice in &slices {
                let batch = reader
                    .read_file_slice(slice, &ReadOptions::new())
                    .await
                    .unwrap();
                eager.extend((batch.num_rows() > 0).then_some(batch));
                let stream = reader
                    .read_file_slice_stream(slice, &ReadOptions::new())
                    .await
                    .unwrap();
                let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
                streamed.extend(batches.into_iter().filter(|b| b.num_rows() > 0));
            }
            let expected: BTreeMap<i64, Vectors> = [
                (1, generated(Some(11))),
                (2, generated(None)),
                (4, generated(Some(4))),
                (5, generated(Some(5))),
            ]
            .into();
            for (read, batches) in [("eager", eager), ("stream", streamed)] {
                assert_eq!(
                    rows_by_id(&batches, [4, 3, 5]),
                    expected,
                    "{name} v{version} {read}"
                );
            }
        }
    }
}
