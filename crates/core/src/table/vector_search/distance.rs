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
//! Vector distances, computed in `f64` the way Hudi Spark's `VectorDistanceUtils` computes
//! them after widening each element.

use std::cmp::Ordering;
use std::str::FromStr;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int8Type};
use arrow_array::{Array, FixedSizeListArray};
use arrow_schema::DataType;

use crate::error::{CoreError, Result};

/// How [`super::VectorSearch`] measures the distance between two vectors; smaller is closer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DistanceMetric {
    /// `1 - a·b / (|a| |b|)` clamped to `[0, 2]`, and `1` when either vector is zero.
    #[default]
    Cosine,
    /// The Euclidean distance `|a - b|`.
    L2,
    /// The negated inner product `-(a·b)`.
    DotProduct,
}

impl FromStr for DistanceMetric {
    type Err = CoreError;

    /// Parse a metric name as Spark's `hudi_vector_search` does: `cosine`, `l2` or
    /// `euclidean`, `dot_product` or `inner_product`, ignoring case.
    fn from_str(name: &str) -> Result<Self> {
        match name.to_ascii_lowercase().as_str() {
            "cosine" => Ok(Self::Cosine),
            "l2" | "euclidean" => Ok(Self::L2),
            "dot_product" | "inner_product" => Ok(Self::DotProduct),
            other => Err(CoreError::InvalidValue(format!(
                "Unsupported distance metric: '{other}'. Supported: cosine, l2, dot_product"
            ))),
        }
    }
}

/// One query vector with what every distance to it reuses.
#[derive(Debug)]
pub(super) struct Query {
    values: Vec<f64>,
    norm: f64,
}

impl Query {
    pub(super) fn new(values: Vec<f64>) -> Self {
        let norm = values.iter().map(|v| v * v).sum::<f64>().sqrt();
        Self { values, norm }
    }

    pub(super) fn dimension(&self) -> usize {
        self.values.len()
    }
}

trait Element: Copy {
    fn widen(self) -> f64;
}

impl Element for f32 {
    fn widen(self) -> f64 {
        f64::from(self)
    }
}

impl Element for f64 {
    fn widen(self) -> f64 {
        self
    }
}

impl Element for i8 {
    fn widen(self) -> f64 {
        f64::from(self)
    }
}

/// Sums `term(a[i], b[i])` over four lanes, so the loop vectorizes.
#[inline]
fn sum<T: Element>(a: &[T], b: &[f64], term: impl Fn(f64, f64) -> f64) -> f64 {
    let mut lanes = [0.0_f64; 4];
    let mut a_chunks = a.chunks_exact(4);
    let mut b_chunks = b.chunks_exact(4);
    for (x, y) in a_chunks.by_ref().zip(b_chunks.by_ref()) {
        for (lane, (x, y)) in lanes.iter_mut().zip(x.iter().zip(y)) {
            *lane += term(x.widen(), *y);
        }
    }
    let tail: f64 = a_chunks
        .remainder()
        .iter()
        .zip(b_chunks.remainder())
        .map(|(x, y)| term(x.widen(), *y))
        .sum();
    (lanes[0] + lanes[1]) + (lanes[2] + lanes[3]) + tail
}

fn distance<T: Element>(metric: DistanceMetric, vector: &[T], query: &Query) -> f64 {
    match metric {
        DistanceMetric::Cosine => {
            let dot = sum(vector, &query.values, |x, y| x * y);
            let norm = sum(vector, &query.values, |x, _| x * x).sqrt();
            let denominator = norm * query.norm;
            if denominator == 0.0 {
                1.0
            } else {
                let distance = 1.0 - dot / denominator;
                // `f64::clamp` keeps NaN, as Java's `Math.min(2, Math.max(0, x))` does.
                distance.clamp(0.0, 2.0)
            }
        }
        DistanceMetric::L2 => sum(vector, &query.values, |x, y| (x - y) * (x - y)).sqrt(),
        DistanceMetric::DotProduct => -sum(vector, &query.values, |x, y| x * y),
    }
}

/// The distance from each non-null vector of `list` to `query`, `None` for a null vector.
/// `list` must hold `Float32`, `Float64` or `Int8` vectors of the query's dimension.
pub(super) fn distances(
    metric: DistanceMetric,
    list: &FixedSizeListArray,
    query: &Query,
) -> Result<Vec<Option<f64>>> {
    let dimension = query.dimension();
    if list.value_length() as usize != dimension {
        return Err(CoreError::Schema(format!(
            "Query vector dimension ({dimension}) does not match corpus embedding dimension ({})",
            list.value_length()
        )));
    }
    fn each<T: Element>(
        metric: DistanceMetric,
        list: &FixedSizeListArray,
        values: &[T],
        query: &Query,
    ) -> Vec<Option<f64>> {
        let dimension = query.dimension();
        (0..list.len())
            .map(|row| {
                list.is_valid(row).then(|| {
                    distance(
                        metric,
                        &values[row * dimension..(row + 1) * dimension],
                        query,
                    )
                })
            })
            .collect()
    }
    let values = list.values();
    match values.data_type() {
        DataType::Float32 => Ok(each(
            metric,
            list,
            values.as_primitive::<Float32Type>().values(),
            query,
        )),
        DataType::Float64 => Ok(each(
            metric,
            list,
            values.as_primitive::<Float64Type>().values(),
            query,
        )),
        DataType::Int8 => Ok(each(
            metric,
            list,
            values.as_primitive::<Int8Type>().values(),
            query,
        )),
        other => Err(CoreError::Schema(format!(
            "vector elements of type {other} cannot be searched"
        ))),
    }
}

/// Ascending distance with NaN last, as Spark orders `_hudi_distance`; `-0.0` equals `0.0`.
pub(super) fn compare(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b)
        .unwrap_or_else(|| a.is_nan().cmp(&b.is_nan()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Float32Array, Float64Array, Int8Array};
    use arrow_schema::Field;
    use std::sync::Arc;

    /// The diagonal components Spark's `TestHoodieVectorSearchFunction` writes.
    #[expect(
        clippy::approx_constant,
        reason = "the literal Spark's test corpus uses"
    )]
    const XY: f32 = 0.70710678;
    const XYZ: f32 = 0.57735027;

    fn list(values: ArrayRef, dimension: i32, valid: Option<Vec<bool>>) -> FixedSizeListArray {
        let item = Arc::new(Field::new("element", values.data_type().clone(), true));
        FixedSizeListArray::new(item, dimension, values, valid.map(Into::into))
    }

    /// The corpus of Spark's `TestHoodieVectorSearchFunction`.
    fn spark_corpus() -> FixedSizeListArray {
        let docs: [[f32; 3]; 5] = [
            [1.0, 0.0, 0.0],
            [0.0, 1.0, 0.0],
            [0.0, 0.0, 1.0],
            [XY, XY, 0.0],
            [XYZ, XYZ, XYZ],
        ];
        let values: Vec<f32> = docs.iter().flatten().copied().collect();
        list(Arc::new(Float32Array::from(values)), 3, None)
    }

    fn all(metric: DistanceMetric, corpus: &FixedSizeListArray, query: &[f64]) -> Vec<f64> {
        distances(metric, corpus, &Query::new(query.to_vec()))
            .unwrap()
            .into_iter()
            .map(|d| d.unwrap())
            .collect()
    }

    #[test]
    fn test_metric_names_match_spark() {
        for (name, metric) in [
            ("cosine", DistanceMetric::Cosine),
            ("COSINE", DistanceMetric::Cosine),
            ("l2", DistanceMetric::L2),
            ("Euclidean", DistanceMetric::L2),
            ("dot_product", DistanceMetric::DotProduct),
            ("inner_product", DistanceMetric::DotProduct),
        ] {
            assert_eq!(name.parse::<DistanceMetric>().unwrap(), metric);
        }
        let error = "Manhattan".parse::<DistanceMetric>().unwrap_err();
        assert!(
            matches!(&error, CoreError::InvalidValue(msg)
                if msg == "Unsupported distance metric: 'manhattan'. Supported: cosine, l2, dot_product"),
            "{error}"
        );
    }

    #[test]
    fn test_zero_antiparallel_and_nan_vectors() {
        let corpus = list(
            Arc::new(Float64Array::from(vec![
                0.0,
                0.0,
                -2.0,
                0.0,
                f64::NAN,
                1.0,
                9.0,
                9.0,
            ])),
            2,
            Some(vec![true, true, true, false]),
        );
        let query = Query::new(vec![1.0, 0.0]);
        let cosine = distances(DistanceMetric::Cosine, &corpus, &query).unwrap();
        assert_eq!(cosine[0], Some(1.0));
        assert_eq!(cosine[1], Some(2.0));
        assert!(cosine[2].unwrap().is_nan());
        assert_eq!(cosine[3], None);
        // A zero query is at cosine distance 1 from every vector.
        let zero = all(DistanceMetric::Cosine, &spark_corpus(), &[0.0, 0.0, 0.0]);
        assert_eq!(zero, [1.0; 5]);
        let l2 = distances(DistanceMetric::L2, &corpus, &query).unwrap();
        assert!(l2[2].unwrap().is_nan());
    }

    /// Int8 elements widen to their signed values; a dimension past a multiple of four
    /// exercises the tail of the lane sum.
    #[test]
    fn test_int8_vectors_and_odd_dimensions() {
        let values: Vec<i8> = vec![-128, 127, 3, -1, 5, 1, 1, 1, 1, 1];
        let corpus = list(Arc::new(Int8Array::from(values)), 5, None);
        let query = [2.0, 1.0, -1.0, 0.5, 4.0];
        let dot = all(DistanceMetric::DotProduct, &corpus, &query);
        assert_eq!(dot[0], -(-256.0 + 127.0 - 3.0 - 0.5 + 20.0));
        assert_eq!(dot[1], -(2.0 + 1.0 - 1.0 + 0.5 + 4.0));
        let l2 = all(DistanceMetric::L2, &corpus, &query);
        let expected: f64 = [-130.0_f64, 126.0, 4.0, -1.5, 1.0]
            .iter()
            .map(|d| d * d)
            .sum::<f64>()
            .sqrt();
        assert!((l2[0] - expected).abs() <= 1e-12);
    }

    #[test]
    fn test_distances_reject_another_dimension() {
        let error = distances(
            DistanceMetric::L2,
            &spark_corpus(),
            &Query::new(vec![1.0, 0.0]),
        )
        .unwrap_err();
        assert!(error.to_string().contains("dimension (2)"), "{error}");
    }

    #[test]
    fn test_compare_sorts_nan_last_and_zeros_equal() {
        let mut values = [f64::NAN, 1.0, -0.0, f64::NEG_INFINITY, 0.0, -1.0];
        values.sort_by(|a, b| compare(*a, *b));
        assert_eq!(values[0], f64::NEG_INFINITY);
        assert_eq!(values[1], -1.0);
        assert_eq!(compare(-0.0, 0.0), Ordering::Equal);
        assert_eq!(values[4], 1.0);
        assert!(values[5].is_nan());
    }
}
