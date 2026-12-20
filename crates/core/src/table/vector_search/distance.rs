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

/// Independent accumulators per sum, so the loops vectorize; the order of additions is
/// fixed, so a distance does not depend on the batch it is computed in.
const LANES: usize = 8;

/// Sums `term(a[i], b[i])`.
#[inline]
fn sum<T: Element>(a: &[T], b: &[f64], term: impl Fn(f64, f64) -> f64) -> f64 {
    let mut lanes = [0.0_f64; LANES];
    let mut a_chunks = a.chunks_exact(LANES);
    let mut b_chunks = b.chunks_exact(LANES);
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
    lanes.iter().sum::<f64>() + tail
}

/// Sums `a[i] * b[i]` and `a[i] * a[i]` in one pass.
#[inline]
fn dot_and_norm_squared<T: Element>(a: &[T], b: &[f64]) -> (f64, f64) {
    let mut dots = [0.0_f64; LANES];
    let mut squares = [0.0_f64; LANES];
    let mut a_chunks = a.chunks_exact(LANES);
    let mut b_chunks = b.chunks_exact(LANES);
    for (x, y) in a_chunks.by_ref().zip(b_chunks.by_ref()) {
        for (((dot, square), x), y) in dots.iter_mut().zip(squares.iter_mut()).zip(x).zip(y) {
            let x = x.widen();
            *dot += x * y;
            *square += x * x;
        }
    }
    let (mut dot, mut square) = (0.0, 0.0);
    for (x, y) in a_chunks.remainder().iter().zip(b_chunks.remainder()) {
        let x = x.widen();
        dot += x * y;
        square += x * x;
    }
    (
        dots.iter().sum::<f64>() + dot,
        squares.iter().sum::<f64>() + square,
    )
}

/// Java's cosine distance from the dot product and the two norms.
fn cosine(dot: f64, norm: f64, query_norm: f64) -> f64 {
    let denominator = norm * query_norm;
    if denominator == 0.0 {
        1.0
    } else {
        // `f64::clamp` keeps NaN, as Java's `Math.min(2, Math.max(0, x))` does.
        (1.0 - dot / denominator).clamp(0.0, 2.0)
    }
}

/// The distance from every row of `values` to `query`, `None` for a null vector. With
/// `norms`, each row's norm comes from there rather than from another pass.
fn each<T: Element>(
    metric: DistanceMetric,
    list: &FixedSizeListArray,
    values: &[T],
    query: &Query,
    norms: Option<&[Option<f64>]>,
) -> Vec<Option<f64>> {
    let dimension = list.value_length() as usize;
    let rows = values.chunks_exact(dimension).take(list.len()).enumerate();
    let valid = |row: usize| list.is_valid(row);
    match (metric, norms) {
        (DistanceMetric::Cosine, Some(norms)) => rows
            .zip(norms)
            .map(|((_, vector), norm)| {
                norm.map(|norm| cosine(sum(vector, &query.values, |x, y| x * y), norm, query.norm))
            })
            .collect(),
        (DistanceMetric::Cosine, None) => rows
            .map(|(row, vector)| {
                valid(row).then(|| {
                    let (dot, square) = dot_and_norm_squared(vector, &query.values);
                    cosine(dot, square.sqrt(), query.norm)
                })
            })
            .collect(),
        (DistanceMetric::L2, _) => rows
            .map(|(row, vector)| {
                valid(row).then(|| sum(vector, &query.values, |x, y| (x - y) * (x - y)).sqrt())
            })
            .collect(),
        (DistanceMetric::DotProduct, _) => rows
            .map(|(row, vector)| valid(row).then(|| -sum(vector, &query.values, |x, y| x * y)))
            .collect(),
    }
}

/// Sums `a[i] * a[i]`.
#[inline]
fn norm_squared<T: Element>(a: &[T]) -> f64 {
    let mut lanes = [0.0_f64; LANES];
    let mut chunks = a.chunks_exact(LANES);
    for x in chunks.by_ref() {
        for (lane, x) in lanes.iter_mut().zip(x) {
            let x = x.widen();
            *lane += x * x;
        }
    }
    let tail: f64 = chunks
        .remainder()
        .iter()
        .map(|x| x.widen() * x.widen())
        .sum();
    lanes.iter().sum::<f64>() + tail
}

/// The norm of each non-null vector of `list`, `None` for a null vector, for cosine
/// distances to several queries.
pub(super) fn norms(list: &FixedSizeListArray) -> Result<Vec<Option<f64>>> {
    fn each<T: Element>(list: &FixedSizeListArray, values: &[T]) -> Vec<Option<f64>> {
        values
            .chunks_exact(list.value_length() as usize)
            .take(list.len())
            .enumerate()
            .map(|(row, vector)| list.is_valid(row).then(|| norm_squared(vector).sqrt()))
            .collect()
    }
    let values = list.values();
    match values.data_type() {
        DataType::Float32 => Ok(each(list, values.as_primitive::<Float32Type>().values())),
        DataType::Float64 => Ok(each(list, values.as_primitive::<Float64Type>().values())),
        DataType::Int8 => Ok(each(list, values.as_primitive::<Int8Type>().values())),
        other => Err(CoreError::Schema(format!(
            "vector elements of type {other} cannot be searched"
        ))),
    }
}

/// The distance from each non-null vector of `list` to `query`, `None` for a null vector.
/// `list` must hold `Float32`, `Float64` or `Int8` vectors of the query's dimension; with
/// `norms` from [`norms`], cosine reads each row's norm from there.
pub(super) fn distances(
    metric: DistanceMetric,
    list: &FixedSizeListArray,
    query: &Query,
    norms: Option<&[Option<f64>]>,
) -> Result<Vec<Option<f64>>> {
    if list.value_length() as usize != query.dimension() {
        return Err(CoreError::Schema(format!(
            "Query vector dimension ({}) does not match corpus embedding dimension ({})",
            query.dimension(),
            list.value_length()
        )));
    }
    let values = list.values();
    match values.data_type() {
        DataType::Float32 => Ok(each(
            metric,
            list,
            values.as_primitive::<Float32Type>().values(),
            query,
            norms,
        )),
        DataType::Float64 => Ok(each(
            metric,
            list,
            values.as_primitive::<Float64Type>().values(),
            query,
            norms,
        )),
        DataType::Int8 => Ok(each(
            metric,
            list,
            values.as_primitive::<Int8Type>().values(),
            query,
            norms,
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
        distances(metric, corpus, &Query::new(query.to_vec()), None)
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
        let cosine = distances(DistanceMetric::Cosine, &corpus, &query, None).unwrap();
        assert_eq!(cosine[0], Some(1.0));
        assert_eq!(cosine[1], Some(2.0));
        assert!(cosine[2].unwrap().is_nan());
        assert_eq!(cosine[3], None);
        // A zero query is at cosine distance 1 from every vector.
        let zero = all(DistanceMetric::Cosine, &spark_corpus(), &[0.0, 0.0, 0.0]);
        assert_eq!(zero, [1.0; 5]);
        let l2 = distances(DistanceMetric::L2, &corpus, &query, None).unwrap();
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
            None,
        )
        .unwrap_err();
        assert!(error.to_string().contains("dimension (2)"), "{error}");
    }

    /// The distance Spark computes for `vector` and `query`, naively in `f64`.
    fn oracle(metric: DistanceMetric, vector: &[f64], query: &[f64]) -> f64 {
        let dot: f64 = vector.iter().zip(query).map(|(a, b)| a * b).sum();
        let norm = |v: &[f64]| v.iter().map(|x| x * x).sum::<f64>().sqrt();
        match metric {
            DistanceMetric::Cosine => {
                let denominator = norm(vector) * norm(query);
                if denominator == 0.0 {
                    1.0
                } else {
                    (1.0 - dot / denominator).clamp(0.0, 2.0)
                }
            }
            DistanceMetric::L2 => vector
                .iter()
                .zip(query)
                .map(|(a, b)| (a - b) * (a - b))
                .sum::<f64>()
                .sqrt(),
            DistanceMetric::DotProduct => -dot,
        }
    }

    /// Every kernel, for one query and with the row norms a search of several queries
    /// shares, against the naive formulas, over dimensions on both sides of the lane width
    /// and with zero, NaN and infinite rows and queries.
    #[test]
    fn test_kernels_match_a_naive_oracle() {
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % 2001) as f64 / 100.0 - 10.0
        };
        for dimension in [1_usize, 3, 8, 13, 64] {
            let mut raw: Vec<f64> = (0..9 * dimension).map(|_| next().round()).collect();
            let special = |first: f64, second: f64| {
                let mut row = vec![0.0; dimension];
                row[0] = first;
                if dimension > 1 {
                    row[1] = second;
                }
                row
            };
            let mut queries: Vec<Vec<f64>> = (0..3)
                .map(|_| (0..dimension).map(|_| next()).collect())
                .collect();
            queries.push(vec![0.0; dimension]);
            queries.push(special(f64::NAN, 1.0));
            raw.extend(special(0.0, 0.0));
            let floats = {
                let mut raw = raw.clone();
                raw.extend(special(f64::NAN, 1.0));
                raw.extend(special(1e200, 0.0));
                raw.extend(special(f64::INFINITY, 0.0));
                raw
            };
            let corpora: [ArrayRef; 3] = [
                Arc::new(Float32Array::from_iter_values(
                    floats.iter().map(|v| *v as f32),
                )),
                Arc::new(Float64Array::from(floats.clone())),
                Arc::new(Int8Array::from_iter_values(raw.iter().map(|v| *v as i8))),
            ];
            for values in corpora {
                let widened: Vec<f64> = arrow::compute::cast(&values, &DataType::Float64)
                    .unwrap()
                    .as_primitive::<Float64Type>()
                    .values()
                    .to_vec();
                let corpus = list(values, dimension as i32, None);
                let shared = norms(&corpus).unwrap();
                for metric in [
                    DistanceMetric::Cosine,
                    DistanceMetric::L2,
                    DistanceMetric::DotProduct,
                ] {
                    for (q, query) in queries.iter().enumerate() {
                        let query_values = Query::new(query.clone());
                        let alone = distances(metric, &corpus, &query_values, None).unwrap();
                        let together =
                            distances(metric, &corpus, &query_values, Some(&shared)).unwrap();
                        for (row, vector) in widened.chunks_exact(dimension).enumerate() {
                            let expected = oracle(metric, vector, query);
                            for actual in [alone[row], together[row]] {
                                let actual = actual.unwrap();
                                let tolerance = 1e-12 * expected.abs().max(1.0);
                                assert!(
                                    if expected.is_nan() {
                                        actual.is_nan()
                                    } else {
                                        actual == expected || (actual - expected).abs() <= tolerance
                                    },
                                    "{metric:?} d={dimension} q={q} row={row}: {actual} vs \
                                     {expected}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    /// Cosine is 1 only when the product of the norms is zero, as in Spark: a zero vector
    /// against a NaN or infinite one has a NaN distance, the same with or without shared
    /// row norms.
    #[test]
    fn test_cosine_with_zero_nan_and_infinite_norms() {
        let corpus = list(
            Arc::new(Float64Array::from(vec![
                f64::NAN,
                1.0,
                1e200,
                0.0,
                0.0,
                0.0,
            ])),
            2,
            None,
        );
        let shared = norms(&corpus).unwrap();
        for (query, expected) in [
            (vec![0.0, 0.0], [f64::NAN, f64::NAN, 1.0]),
            (vec![f64::NAN, 1.0], [f64::NAN, f64::NAN, f64::NAN]),
        ] {
            let query = Query::new(query);
            for norms in [None, Some(shared.as_slice())] {
                let actual: Vec<f64> = distances(DistanceMetric::Cosine, &corpus, &query, norms)
                    .unwrap()
                    .into_iter()
                    .map(Option::unwrap)
                    .collect();
                for (actual, expected) in actual.iter().zip(expected) {
                    assert_eq!(actual.is_nan(), expected.is_nan(), "{actual:?}");
                    if !expected.is_nan() {
                        assert_eq!(*actual, expected);
                    }
                }
            }
        }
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
