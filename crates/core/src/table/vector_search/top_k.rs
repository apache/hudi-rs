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
//! The nearest rows to one query, kept in bounded memory across the batches of a scan.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow::compute::{concat_batches, take_record_batch};
use arrow_array::{ArrayRef, Float64Array, RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;

use super::distance::compare;
use crate::Result;

/// The `k` nearest rows seen so far for one query, nearest first. On equal distances the
/// row read first stays ahead.
#[derive(Default)]
pub(super) struct TopK {
    k: usize,
    rows: Option<RecordBatch>,
    distances: Vec<f64>,
}

impl TopK {
    pub(super) fn new(k: usize) -> Self {
        Self {
            k,
            rows: None,
            distances: Vec::new(),
        }
    }

    /// Keep the rows of `other`, which follow this one's in read order, that are among
    /// the `k` nearest of both.
    pub(super) fn merge(&mut self, other: TopK) -> Result<()> {
        let Some(rows) = other.rows else {
            return Ok(());
        };
        let distances: Vec<Option<f64>> = other.distances.into_iter().map(Some).collect();
        self.offer(&rows, &distances, None)
    }

    /// The number of rows kept.
    pub(super) fn kept(&self) -> usize {
        self.distances.len()
    }

    /// The bytes the kept rows and their distances hold.
    pub(super) fn memory_size(&self) -> usize {
        self.rows
            .as_ref()
            .map_or(0, RecordBatch::get_array_memory_size)
            + self.distances.len() * std::mem::size_of::<f64>()
    }

    /// Keep the rows of `batch` that are among the `k` nearest so far. `distances` holds
    /// each row's distance, `None` for a null vector.
    pub(super) fn offer(
        &mut self,
        batch: &RecordBatch,
        distances: &[Option<f64>],
        max_distance: Option<f64>,
    ) -> Result<()> {
        let worst = (self.distances.len() == self.k)
            .then(|| self.distances.last().copied())
            .flatten();
        let mut candidates: Vec<(f64, usize)> = distances
            .iter()
            .enumerate()
            .filter_map(|(row, distance)| {
                let distance = (*distance)?;
                // Spark's `<=` orders NaN above every number and equal to itself.
                if max_distance.is_some_and(|max| compare(distance, max) == Ordering::Greater) {
                    return None;
                }
                if worst.is_some_and(|w| compare(distance, w) != Ordering::Less) {
                    return None;
                }
                Some((distance, row))
            })
            .collect();
        if candidates.is_empty() {
            return Ok(());
        }
        // Rows are unique, so ordering ties by row keeps them in read order without a
        // stable sort, and only the `k` nearest need sorting.
        let nearest = |a: &(f64, usize), b: &(f64, usize)| compare(a.0, b.0).then(a.1.cmp(&b.1));
        if candidates.len() > self.k {
            candidates.select_nth_unstable_by(self.k, nearest);
            candidates.truncate(self.k);
        }
        candidates.sort_unstable_by(nearest);

        let kept = self.distances.len();
        let mut merged = Vec::with_capacity(self.k.min(kept + candidates.len()));
        let (mut i, mut j) = (0, 0);
        while merged.len() < self.k && (i < kept || j < candidates.len()) {
            let take_kept = j == candidates.len()
                || (i < kept && compare(self.distances[i], candidates[j].0) != Ordering::Greater);
            if take_kept {
                merged.push((self.distances[i], i));
                i += 1;
            } else {
                merged.push((candidates[j].0, kept + j));
                j += 1;
            }
        }
        let new_rows = take_record_batch(
            batch,
            &UInt32Array::from_iter_values(candidates.iter().map(|(_, row)| *row as u32)),
        )?;
        let combined = match &self.rows {
            Some(rows) => concat_batches(&new_rows.schema(), [rows, &new_rows])?,
            None => new_rows,
        };
        self.rows = Some(take_record_batch(
            &combined,
            &UInt32Array::from_iter_values(merged.iter().map(|(_, index)| *index as u32)),
        )?);
        self.distances = merged.into_iter().map(|(distance, _)| distance).collect();
        Ok(())
    }

    /// The kept rows in `schema`: the corpus columns, `extra`, then the distance.
    pub(super) fn into_batch(
        self,
        corpus_schema: &SchemaRef,
        schema: SchemaRef,
        extra: &[ArrayRef],
    ) -> Result<RecordBatch> {
        let rows = match self.rows {
            Some(rows) => rows,
            None => RecordBatch::new_empty(corpus_schema.clone()),
        };
        let mut columns = rows.columns().to_vec();
        columns.extend(extra.iter().cloned());
        columns.push(Arc::new(Float64Array::from(self.distances)));
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int64Array;
    use arrow_array::cast::AsArray;
    use arrow_schema::{DataType, Field, Schema};

    /// A xorshift generator, so the test needs no random-number crate.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
    }

    /// The kept rows match a full sort of every distance, ties in read order and NaN last,
    /// and never exceed `k` rows, whatever the batch sizes.
    #[test]
    fn test_top_k_matches_a_full_sort_and_stays_bounded() {
        let schema = Arc::new(Schema::new(vec![Field::new("row", DataType::Int64, false)]));
        for (seed, k, max_distance) in [
            (7, 1, None),
            (11, 5, None),
            (13, 64, Some(20.0)),
            (17, 10_000, None),
            (19, 3, Some(-1.0)),
            (23, 4, Some(f64::NAN)),
        ] {
            let mut rng = Rng(seed);
            let mut top = TopK::new(k);
            let mut all: Vec<(f64, i64)> = Vec::new();
            let mut next_row = 0_i64;
            for _ in 0..40 {
                let rows = (rng.next() % 300) as usize;
                let mut distances = Vec::with_capacity(rows);
                for _ in 0..rows {
                    // Few distinct values, so ties are common.
                    let distance = match rng.next() % 50 {
                        0 => None,
                        1 => Some(f64::NAN),
                        n => Some((n % 37) as f64 - 3.0),
                    };
                    if let Some(d) = distance
                        && max_distance.is_none_or(|max| compare(d, max) != Ordering::Greater)
                    {
                        all.push((d, next_row + distances.len() as i64));
                    }
                    distances.push(distance);
                }
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(Int64Array::from_iter_values(
                        next_row..next_row + rows as i64,
                    ))],
                )
                .unwrap();
                next_row += rows as i64;
                top.offer(&batch, &distances, max_distance).unwrap();
                let kept = top.rows.as_ref().map_or(0, RecordBatch::num_rows);
                assert!(kept <= k && kept == top.distances.len());
            }
            all.sort_by(|a, b| compare(a.0, b.0));
            all.truncate(k);
            let rows: Vec<i64> = top.rows.as_ref().map_or(Vec::new(), |batch| {
                batch
                    .column(0)
                    .as_primitive::<arrow_array::types::Int64Type>()
                    .values()
                    .to_vec()
            });
            assert_eq!(
                rows,
                all.iter().map(|(_, row)| *row).collect::<Vec<_>>(),
                "k={k}"
            );
            for (kept, (expected, _)) in top.distances.iter().zip(&all) {
                assert!(compare(*kept, *expected) == Ordering::Equal, "k={k}");
            }
        }
    }

    /// Merging partial results in read order keeps the `k` nearest, the earlier part's row
    /// ahead on a tie, whatever order the parts were computed in.
    #[test]
    fn test_merge_keeps_read_order_on_ties() {
        let schema = Arc::new(Schema::new(vec![Field::new("row", DataType::Int64, false)]));
        let part = |rows: Vec<i64>, distances: Vec<f64>| {
            let batch =
                RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(rows))])
                    .unwrap();
            let mut top = TopK::new(3);
            let distances: Vec<Option<f64>> = distances.into_iter().map(Some).collect();
            top.offer(&batch, &distances, None).unwrap();
            top
        };
        let mut merged = part(vec![0, 1, 2], vec![2.0, 1.0, f64::NAN]);
        merged.merge(part(vec![3, 4], vec![1.0, 0.5])).unwrap();
        merged.merge(TopK::new(3)).unwrap();
        merged.merge(part(vec![5], vec![1.0])).unwrap();
        let rows = merged.rows.as_ref().unwrap();
        let ids = rows
            .column(0)
            .as_primitive::<arrow_array::types::Int64Type>();
        assert_eq!(ids.values().to_vec(), [4, 1, 3]);
        assert_eq!(merged.distances, [0.5, 1.0, 1.0]);
    }
}
