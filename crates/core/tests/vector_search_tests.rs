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
//! Brute-force vector search, checked against the cases of Hudi Spark's
//! `TestHoodieVectorSearchFunction`.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, Float64Array, Int8Array, RecordBatch,
    StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::error::CoreError;
use hudi_core::table::vector_search::{DISTANCE_COLUMN, QUERY_INDEX_COLUMN};
use hudi_core::table::{DistanceMetric, ReadOptions, Table, VectorSearch};

/// The diagonal components Spark's `TestHoodieVectorSearchFunction` writes.
#[expect(
    clippy::approx_constant,
    reason = "the literal Spark's test corpus uses"
)]
const XY: f32 = 0.70710678;
const XYZ: f32 = 0.57735027;

/// A FixedSizeList column of `dimension`-element vectors; `None` is a null vector.
fn vectors(element: DataType, dimension: i32, rows: &[Option<Vec<f64>>]) -> ArrayRef {
    let flat: Vec<f64> = rows
        .iter()
        .flat_map(|row| row.clone().unwrap_or(vec![0.0; dimension as usize]))
        .collect();
    let values: ArrayRef = match element {
        DataType::Float32 => Arc::new(Float32Array::from_iter_values(
            flat.iter().map(|v| *v as f32),
        )),
        DataType::Float64 => Arc::new(Float64Array::from(flat)),
        _ => Arc::new(Int8Array::from_iter_values(flat.iter().map(|v| *v as i8))),
    };
    let item = Arc::new(Field::new("element", element, false));
    Arc::new(FixedSizeListArray::new(
        item,
        dimension,
        values,
        Some(rows.iter().map(Option::is_some).collect::<Vec<_>>().into()),
    ))
}

fn descriptor(element: &DataType, dimension: i32) -> String {
    match element {
        DataType::Float32 => format!("VECTOR({dimension})"),
        DataType::Float64 => format!("VECTOR({dimension}, DOUBLE)"),
        _ => format!("VECTOR({dimension}, INT8)"),
    }
}

/// Rows of `id`, a `label` and an `embedding` vector column.
fn corpus_batch(
    element: DataType,
    dimension: i32,
    rows: &[(&str, Option<Vec<f64>>, &str)],
) -> RecordBatch {
    let embedding = vectors(
        element.clone(),
        dimension,
        &rows.iter().map(|r| r.1.clone()).collect::<Vec<_>>(),
    );
    let schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("embedding", embedding.data_type().clone(), true).with_metadata(HashMap::from(
            [("hudi_type".to_string(), descriptor(&element, dimension))],
        )),
        Field::new("label", DataType::Utf8, false),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            embedding,
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.2))),
        ],
    )
    .unwrap()
}

async fn table_with(root: &Path, kind: TableTypeValue, batch: RecordBatch) -> Table {
    let mut table = Table::create(root.to_str().unwrap())
        .with_table_name("corpus")
        .with_table_type(kind)
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.append([batch]).await.unwrap();
    Table::new(root.to_str().unwrap()).await.unwrap()
}

/// Spark's 5-document corpus: unit-ish vectors in three dimensions.
fn spark_docs() -> Vec<(&'static str, Option<Vec<f64>>, &'static str)> {
    let d = f64::from(XY);
    let t = f64::from(XYZ);
    vec![
        ("doc_1", Some(vec![1.0, 0.0, 0.0]), "x-axis"),
        ("doc_2", Some(vec![0.0, 1.0, 0.0]), "y-axis"),
        ("doc_3", Some(vec![0.0, 0.0, 1.0]), "z-axis"),
        ("doc_4", Some(vec![d, d, 0.0]), "xy-diagonal"),
        ("doc_5", Some(vec![t, t, t]), "xyz-diagonal"),
    ]
}

/// `(id, distance)` per result row.
fn hits(batch: &RecordBatch) -> Vec<(String, f64)> {
    let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
    let distances = batch
        .column_by_name(DISTANCE_COLUMN)
        .unwrap()
        .as_primitive::<Float64Type>();
    (0..batch.num_rows())
        .map(|row| (ids.value(row).to_string(), distances.value(row)))
        .collect()
}

fn assert_hits(actual: &[(String, f64)], expected: &[(&str, f64)]) {
    assert_eq!(actual.len(), expected.len(), "{actual:?}");
    for ((id, distance), (expected_id, expected_distance)) in actual.iter().zip(expected) {
        assert_eq!(id, expected_id, "{actual:?}");
        assert!(
            (distance - expected_distance).abs() <= 1e-12,
            "{id}: {distance} vs {expected_distance}"
        );
    }
}

#[tokio::test]
async fn test_single_query_metrics_on_spark_corpus() {
    let dir = tempfile::tempdir().unwrap();
    let table = table_with(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        corpus_batch(DataType::Float32, 3, &spark_docs()),
    )
    .await;
    let d = f64::from(XY);
    let t = f64::from(XYZ);
    let x = [1.0, 0.0, 0.0];
    let options = ReadOptions::new();
    for (metric, expected) in [
        (
            DistanceMetric::Cosine,
            vec![
                ("doc_1", 0.0),
                ("doc_4", 1.0 - d / (2.0 * d * d).sqrt()),
                ("doc_5", 1.0 - t / (3.0 * t * t).sqrt()),
            ],
        ),
        (
            DistanceMetric::L2,
            vec![
                ("doc_1", 0.0),
                ("doc_4", ((1.0 - d).powi(2) + d * d).sqrt()),
                ("doc_5", ((1.0 - t).powi(2) + 2.0 * t * t).sqrt()),
            ],
        ),
        (
            DistanceMetric::DotProduct,
            vec![("doc_1", -1.0), ("doc_4", -d), ("doc_5", -t)],
        ),
    ] {
        let search = VectorSearch::new("embedding", 3).with_metric(metric);
        let result = table.vector_search(&search, &x, &options).await.unwrap();
        assert_hits(&hits(&result), &expected);
    }

    // Cosine is the default, the column name ignores case, and the output is every read
    // column but the vector, then the distance.
    let result = table
        .vector_search(&VectorSearch::new("EMBEDDING", 1), &x, &options)
        .await
        .unwrap();
    assert_hits(&hits(&result), &[("doc_1", 0.0)]);
    let names: Vec<&str> = result
        .schema_ref()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(names.last(), Some(&DISTANCE_COLUMN));
    assert!(
        names.contains(&"id") && names.contains(&"label"),
        "{names:?}"
    );
    assert!(!names.contains(&"embedding"), "{names:?}");

    // Spark's exact-value test: query [0, 1, 0] reaches every document.
    let result = table
        .vector_search(
            &VectorSearch::new("embedding", 100),
            &[0.0, 1.0, 0.0],
            &options,
        )
        .await
        .unwrap();
    let mut by_id: Vec<(String, f64)> = hits(&result);
    by_id.sort_by(|a, b| a.0.cmp(&b.0));
    assert_hits(
        &by_id,
        &[
            ("doc_1", 1.0),
            ("doc_2", 0.0),
            ("doc_3", 1.0),
            ("doc_4", 1.0 - d / (2.0 * d * d).sqrt()),
            ("doc_5", 1.0 - t / (3.0 * t * t).sqrt()),
        ],
    );
}

#[tokio::test]
async fn test_projection_filter_and_max_distance() {
    let dir = tempfile::tempdir().unwrap();
    let table = table_with(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        corpus_batch(DataType::Float32, 3, &spark_docs()),
    )
    .await;
    let x = [1.0, 0.0, 0.0];
    let search = VectorSearch::new("embedding", 5).with_metric(DistanceMetric::L2);

    // The pre-filter selects the corpus before the top k.
    let filtered = ReadOptions::new()
        .with_filters([("label", "!=", "x-axis")])
        .unwrap()
        .with_projection(["id"]);
    let result = table.vector_search(&search, &x, &filtered).await.unwrap();
    let ids: Vec<String> = hits(&result).into_iter().map(|h| h.0).collect();
    assert_eq!(ids, ["doc_4", "doc_5", "doc_2", "doc_3"]);
    let names: Vec<&str> = result
        .schema_ref()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(names, ["id", DISTANCE_COLUMN]);

    let within = search.clone().with_max_distance(1.0);
    let result = table
        .vector_search(&within, &x, &ReadOptions::new())
        .await
        .unwrap();
    let ids: Vec<String> = hits(&result).into_iter().map(|h| h.0).collect();
    assert_eq!(ids, ["doc_1", "doc_4", "doc_5"]);

    let none = search.clone().with_max_distance(-0.5);
    let result = table
        .vector_search(&none, &x, &ReadOptions::new())
        .await
        .unwrap();
    assert_eq!(result.num_rows(), 0);
    assert_eq!(
        result.schema_ref().fields().last().unwrap().name(),
        DISTANCE_COLUMN
    );
}

#[tokio::test]
async fn test_zero_and_nan_vectors_and_null_rows() {
    let dir = tempfile::tempdir().unwrap();
    let table = table_with(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        corpus_batch(
            DataType::Float32,
            3,
            &[
                ("has_nan", Some(vec![f64::NAN, 0.0, 0.0]), "a"),
                ("zero", Some(vec![0.0, 0.0, 0.0]), "b"),
                ("missing", None, "c"),
                ("normal", Some(vec![1.0, 0.0, 0.0]), "d"),
            ],
        ),
    )
    .await;
    let result = table
        .vector_search(
            &VectorSearch::new("embedding", 10),
            &[1.0, 0.0, 0.0],
            &ReadOptions::new(),
        )
        .await
        .unwrap();
    let rows = hits(&result);
    assert_eq!(rows.len(), 3, "a null vector is skipped: {rows:?}");
    assert_eq!(rows[0], ("normal".to_string(), 0.0));
    assert_eq!(rows[1], ("zero".to_string(), 1.0));
    assert_eq!(rows[2].0, "has_nan");
    assert!(rows[2].1.is_nan());

    // A NaN distance never passes a threshold.
    let within = VectorSearch::new("embedding", 10).with_max_distance(f64::INFINITY);
    let result = table
        .vector_search(&within, &[1.0, 0.0, 0.0], &ReadOptions::new())
        .await
        .unwrap();
    assert_eq!(result.num_rows(), 2);
}

#[tokio::test]
async fn test_int8_and_double_corpora() {
    let dir = tempfile::tempdir().unwrap();
    let table = table_with(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        corpus_batch(
            DataType::Int8,
            2,
            &[
                ("a", Some(vec![-128.0, 127.0]), "a"),
                ("b", Some(vec![3.0, 4.0]), "b"),
            ],
        ),
    )
    .await;
    let dot = VectorSearch::new("embedding", 2).with_metric(DistanceMetric::DotProduct);
    let result = table
        .vector_search(&dot, &[1.0, -1.0], &ReadOptions::new())
        .await
        .unwrap();
    assert_hits(&hits(&result), &[("b", 1.0), ("a", 255.0)]);
    for (query, message) in [
        (
            [128.0, 0.0],
            "Query vector value 128.0 is out of range for byte corpus [-128, 127]",
        ),
        (
            [1.5, 0.0],
            "Query vector value 1.5 is not a whole number. Byte corpus embeddings require \
             integer-valued query vectors.",
        ),
    ] {
        let error = table
            .vector_search(&dot, &query, &ReadOptions::new())
            .await
            .unwrap_err();
        assert!(
            matches!(&error, CoreError::InvalidValue(msg) if msg == message),
            "{error}"
        );
    }

    let dir = tempfile::tempdir().unwrap();
    let table = table_with(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        corpus_batch(
            DataType::Float64,
            2,
            &[
                ("p", Some(vec![0.1, 0.2]), "p"),
                ("q", Some(vec![1e-300, -3.0]), "q"),
            ],
        ),
    )
    .await;
    let l2 = VectorSearch::new("embedding", 2).with_metric(DistanceMetric::L2);
    let result = table
        .vector_search(&l2, &[0.1, 0.2], &ReadOptions::new())
        .await
        .unwrap();
    assert_hits(
        &hits(&result),
        &[
            ("p", 0.0),
            ("q", ((0.1_f64).powi(2) + 3.2_f64.powi(2)).sqrt()),
        ],
    );
}

#[tokio::test]
async fn test_invalid_searches_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let table = table_with(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        corpus_batch(DataType::Float32, 3, &spark_docs()),
    )
    .await;
    let options = ReadOptions::new();
    let cases = [
        (
            VectorSearch::new("embedding", 0),
            vec![1.0, 0.0, 0.0],
            "k must be a positive integer, got 0",
        ),
        (
            VectorSearch::new("embedding", 1),
            vec![1.0, 0.0],
            "Query vector dimension (2) does not match corpus embedding dimension (3) for column 'embedding'",
        ),
        (
            VectorSearch::new("nope", 1),
            vec![1.0, 0.0, 0.0],
            "Embedding column 'nope' not found in table schema. Available columns: ",
        ),
        (
            VectorSearch::new("label", 1),
            vec![1.0, 0.0, 0.0],
            "Embedding column 'label' has type Utf8, expected a vector of Float32, Float64 or Int8",
        ),
    ];
    for (search, query, message) in cases {
        let error = table
            .vector_search(&search, &query, &options)
            .await
            .unwrap_err();
        let text = match &error {
            CoreError::InvalidValue(msg) | CoreError::Schema(msg) => msg.clone(),
            other => panic!("{other}"),
        };
        assert!(text.starts_with(message), "{text}");
    }
}

/// A MOR search sees only the merged rows: an updated embedding replaces the old one.
#[tokio::test]
async fn test_mor_search_reads_merged_embeddings() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = table_with(
        dir.path(),
        TableTypeValue::MergeOnRead,
        corpus_batch(
            DataType::Float32,
            3,
            &[
                ("m1", Some(vec![1.0, 0.0, 0.0]), "a"),
                ("m2", Some(vec![0.0, 1.0, 0.0]), "b"),
                ("m3", Some(vec![0.0, 0.0, 1.0]), "c"),
            ],
        ),
    )
    .await;
    table
        .upsert([corpus_batch(
            DataType::Float32,
            3,
            &[("m3", Some(vec![0.75, 0.0, 0.0]), "c")],
        )])
        .await
        .unwrap();
    let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let search = VectorSearch::new("embedding", 10).with_metric(DistanceMetric::L2);
    let result = table
        .vector_search(&search, &[1.0, 0.0, 0.0], &ReadOptions::new())
        .await
        .unwrap();
    assert_hits(
        &hits(&result),
        &[("m1", 0.0), ("m3", 0.25), ("m2", 2.0_f64.sqrt())],
    );
}

/// A search that reads no batch, because its filter prunes every file slice, returns the
/// same columns as one that finds rows.
#[tokio::test]
async fn test_empty_result_has_the_schema_of_a_full_one() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("corpus")
        .with_record_key_fields(["id"])
        .with_partition_fields(["label"])
        .create()
        .await
        .unwrap();
    table
        .append([corpus_batch(DataType::Float32, 3, &spark_docs())])
        .await
        .unwrap();
    let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let search = VectorSearch::new("embedding", 2);
    for options in [
        ReadOptions::new(),
        ReadOptions::new().with_projection(["label", "id"]),
    ] {
        let found = table
            .vector_search(&search, &[1.0, 0.0, 0.0], &options)
            .await
            .unwrap();
        assert_eq!(found.num_rows(), 2);
        let pruned = options
            .clone()
            .with_filters([("label", "=", "none")])
            .unwrap();
        let empty = table
            .vector_search(&search, &[1.0, 0.0, 0.0], &pruned)
            .await
            .unwrap();
        assert_eq!(empty.num_rows(), 0);
        assert_eq!(empty.schema(), found.schema());
    }
}

/// Through the real read, over several file slices read in small batches, the result is a
/// stable sort of every row's distance in read order, so ties across batches and slices
/// keep the rows read first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_ties_across_batches_and_slices_keep_read_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("corpus")
        .with_record_key_fields(["id"])
        .with_partition_fields(["label"])
        .create()
        .await
        .unwrap();
    // Three distances only, spread over four partitions.
    let rows: Vec<(String, Option<Vec<f64>>, String)> = (0..40)
        .map(|i| {
            let x = f64::from(i % 3);
            (
                format!("r{i:02}"),
                Some(vec![x, 0.0, 1.0]),
                format!("p{}", i % 4),
            )
        })
        .collect();
    let borrowed: Vec<(&str, Option<Vec<f64>>, &str)> = rows
        .iter()
        .map(|(id, v, label)| (id.as_str(), v.clone(), label.as_str()))
        .collect();
    table
        .append([corpus_batch(DataType::Float32, 3, &borrowed)])
        .await
        .unwrap();
    let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let options = ReadOptions::new().with_batch_size(3).unwrap();
    let read = table.read(&options).await.unwrap();
    let mut order: Vec<(f64, String)> = Vec::new();
    for batch in &read {
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        let vectors = batch
            .column_by_name("embedding")
            .unwrap()
            .as_fixed_size_list();
        for row in 0..batch.num_rows() {
            let x = f64::from(
                vectors
                    .value(row)
                    .as_primitive::<arrow_array::types::Float32Type>()
                    .value(0),
            );
            order.push(((x - 2.0).abs(), ids.value(row).to_string()));
        }
    }
    order.sort_by(|a, b| a.0.total_cmp(&b.0));
    let search = VectorSearch::new("embedding", 20).with_metric(DistanceMetric::L2);
    let result = table
        .vector_search(&search, &[2.0, 0.0, 1.0], &options)
        .await
        .unwrap();
    let expected: Vec<(&str, f64)> = order[..20]
        .iter()
        .map(|(d, id)| (id.as_str(), *d))
        .collect();
    assert_hits(&hits(&result), &expected);
}

/// A dot-product distance can be negative, so a negative threshold keeps the rows below it;
/// a NaN threshold keeps every row, as Spark's `<=` does.
#[tokio::test]
async fn test_dot_product_with_negative_and_nan_max_distance() {
    let dir = tempfile::tempdir().unwrap();
    let table = table_with(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        corpus_batch(DataType::Float32, 3, &spark_docs()),
    )
    .await;
    let x = [1.0, 0.0, 0.0];
    let dot = VectorSearch::new("embedding", 5).with_metric(DistanceMetric::DotProduct);
    let below = dot.clone().with_max_distance(-0.6);
    let result = table
        .vector_search(&below, &x, &ReadOptions::new())
        .await
        .unwrap();
    let ids: Vec<String> = hits(&result).into_iter().map(|h| h.0).collect();
    assert_eq!(ids, ["doc_1", "doc_4"]);
    let nan = dot.with_max_distance(f64::NAN);
    let result = table
        .vector_search(&nan, &x, &ReadOptions::new())
        .await
        .unwrap();
    assert_eq!(result.num_rows(), 5);
}

#[tokio::test]
async fn test_batch_search_per_query_top_k() {
    let dir = tempfile::tempdir().unwrap();
    let table = table_with(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        corpus_batch(DataType::Float32, 3, &spark_docs()),
    )
    .await;
    let embeddings = vectors(
        DataType::Float32,
        3,
        &[Some(vec![1.0, 0.0, 0.0]), None, Some(vec![0.0, 0.0, 1.0])],
    );
    let queries = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("query_vec", embeddings.data_type().clone(), true),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["q_x", "q_null", "q_z"])),
            embeddings,
        ],
    )
    .unwrap();
    let search = VectorSearch::new("embedding", 2);
    let result = table
        .vector_search_batch(&search, &queries, "query_vec", &ReadOptions::new())
        .await
        .unwrap();
    let names: Vec<&str> = result
        .schema_ref()
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(
        &names[names.len() - 3..],
        ["_hudi_query_id", QUERY_INDEX_COLUMN, DISTANCE_COLUMN]
    );
    let d = f64::from(XY);
    let t = f64::from(XYZ);
    assert_hits(
        &hits(&result),
        &[
            ("doc_1", 0.0),
            ("doc_4", 1.0 - d / (2.0 * d * d).sqrt()),
            ("doc_3", 0.0),
            ("doc_5", 1.0 - t / (3.0 * t * t).sqrt()),
        ],
    );
    let index = result
        .column_by_name(QUERY_INDEX_COLUMN)
        .unwrap()
        .as_primitive::<Int64Type>();
    assert_eq!(index.values().to_vec(), [0, 0, 2, 2]);
    let query_ids = result
        .column_by_name("_hudi_query_id")
        .unwrap()
        .as_string::<i32>();
    assert_eq!(
        query_ids.iter().flatten().collect::<Vec<_>>(),
        ["q_x", "q_x", "q_z", "q_z"]
    );

    // Element type and dimension must match the corpus.
    for (element, dimension, message) in [
        (
            DataType::Float64,
            3,
            "has element type Float32 but query embedding column",
        ),
        (
            DataType::Float32,
            2,
            "Corpus embedding dimension (3) does not match query embedding dimension (2)",
        ),
    ] {
        let column = vectors(element, dimension, &[Some(vec![1.0; dimension as usize])]);
        let queries = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "v",
                column.data_type().clone(),
                true,
            )])),
            vec![column],
        )
        .unwrap();
        let error = table
            .vector_search_batch(&search, &queries, "v", &ReadOptions::new())
            .await
            .unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }
}

/// A query batch whose vectors are all null, or that has no rows, searches nothing and
/// returns the batch result's columns.
#[tokio::test]
async fn test_batch_search_without_query_vectors() {
    let dir = tempfile::tempdir().unwrap();
    let table = table_with(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        corpus_batch(DataType::Float32, 3, &spark_docs()),
    )
    .await;
    let nulls = vectors(DataType::Float32, 3, &[None, None]);
    let queries = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("q", DataType::Utf8, false),
            Field::new("v", nulls.data_type().clone(), true),
        ])),
        vec![Arc::new(StringArray::from(vec!["a", "b"])), nulls],
    )
    .unwrap();
    let search = VectorSearch::new("embedding", 2);
    for queries in [queries.clone(), queries.slice(0, 0)] {
        let result = table
            .vector_search_batch(&search, &queries, "v", &ReadOptions::new())
            .await
            .unwrap();
        assert_eq!(result.num_rows(), 0);
        let names: Vec<&str> = result
            .schema_ref()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(
            &names[names.len() - 3..],
            ["q", QUERY_INDEX_COLUMN, DISTANCE_COLUMN]
        );
    }
}

/// A sliced `List` query column keeps its own rows: each query vector comes from the
/// slice's offsets, not from the start of the values buffer.
#[tokio::test]
async fn test_batch_search_reads_a_sliced_list_query_column() {
    let dir = tempfile::tempdir().unwrap();
    let table = table_with(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        corpus_batch(DataType::Float32, 3, &spark_docs()),
    )
    .await;
    // Rows: [0, 1, 0], [1, 0, 0], [0, 0, 1]; the slice keeps the last two.
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let lists = arrow_array::ListArray::new(
        item,
        arrow_buffer::OffsetBuffer::from_lengths([3, 3, 3]),
        Arc::new(Float32Array::from(vec![
            0.0, 1.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0, 1.0,
        ])),
        None,
    );
    let queries = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("q", DataType::Utf8, false),
            Field::new("v", lists.data_type().clone(), true),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["y", "x", "z"])),
            Arc::new(lists),
        ],
    )
    .unwrap()
    .slice(1, 2);
    let result = table
        .vector_search_batch(
            &VectorSearch::new("embedding", 1),
            &queries,
            "v",
            &ReadOptions::new(),
        )
        .await
        .unwrap();
    assert_hits(&hits(&result), &[("doc_1", 0.0), ("doc_3", 0.0)]);
}

/// As in Spark, cosine is 1 only when the product of the norms is zero: a zero query
/// against a vector with a NaN element has a NaN distance, which sorts last and fails any
/// threshold, and so does one against a vector whose norm overflows.
#[tokio::test]
async fn test_zero_query_against_nan_and_infinite_norms() {
    let dir = tempfile::tempdir().unwrap();
    let table = table_with(
        dir.path(),
        TableTypeValue::CopyOnWrite,
        corpus_batch(
            DataType::Float64,
            2,
            &[
                ("nan", Some(vec![f64::NAN, 1.0]), "a"),
                ("huge", Some(vec![1e200, 0.0]), "b"),
                ("zero", Some(vec![0.0, 0.0]), "c"),
            ],
        ),
    )
    .await;
    let search = VectorSearch::new("embedding", 5);
    let result = table
        .vector_search(&search, &[0.0, 0.0], &ReadOptions::new())
        .await
        .unwrap();
    let rows = hits(&result);
    assert_eq!(rows[0], ("zero".to_string(), 1.0));
    assert_eq!(rows.len(), 3);
    assert!(rows[1..].iter().all(|(_, d)| d.is_nan()), "{rows:?}");
    let within = search.with_max_distance(5.0);
    let result = table
        .vector_search(&within, &[0.0, 0.0], &ReadOptions::new())
        .await
        .unwrap();
    assert_eq!(hits(&result), [("zero".to_string(), 1.0)]);
}
