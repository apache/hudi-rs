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
//! Brute-force k-nearest-neighbor search over a vector column, with the results of Hudi
//! Spark's `hudi_vector_search` and `hudi_vector_search_batch` table-valued functions.

#[cfg(test)]
mod bench;
mod distance;
mod top_k;

use std::sync::Arc;

use arrow::compute::{cast, concat_batches};
use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use futures::{StreamExt, TryStreamExt};

pub use distance::DistanceMetric;
use distance::{Query, distances, norms};
use top_k::TopK;

use crate::Result;
use crate::error::CoreError;
use crate::table::{ReadOptions, SliceStreamFuture, Table};
use crate::util::concurrency::{cpu_job_slots, run_cpu_jobs, spawn_aborting};

/// The output column holding each row's distance to its query.
pub const DISTANCE_COLUMN: &str = "_hudi_distance";
/// The output column of a batch search holding the position of the query row.
pub const QUERY_INDEX_COLUMN: &str = "_hudi_query_index";
/// The prefix a batch search puts on a query column whose name a corpus column has.
pub const QUERY_COLUMN_PREFIX: &str = "_hudi_query_";

/// The parameters of a vector search: the embedding column, how many rows to return, the
/// distance metric, and an optional distance threshold.
///
/// See [`Table::vector_search`] for an example.
#[derive(Clone, Debug)]
pub struct VectorSearch {
    column: String,
    k: usize,
    metric: DistanceMetric,
    max_distance: Option<f64>,
}

impl VectorSearch {
    /// Search the vector column `column`, matched ignoring case, for the `k` nearest rows by
    /// cosine distance.
    pub fn new(column: impl Into<String>, k: usize) -> Self {
        Self {
            column: column.into(),
            k,
            metric: DistanceMetric::default(),
            max_distance: None,
        }
    }

    /// Measure distance with `metric`.
    pub fn with_metric(mut self, metric: DistanceMetric) -> Self {
        self.metric = metric;
        self
    }

    /// Leave out rows farther than `max_distance` from the query. As in Spark, a NaN
    /// distance is farther than any number, and a NaN threshold keeps every row.
    pub fn with_max_distance(mut self, max_distance: f64) -> Self {
        self.max_distance = Some(max_distance);
        self
    }
}

impl Table {
    /// Find the rows whose vectors in `search`'s column are nearest to `query`.
    ///
    /// Reads the table with `options`, so its filters select the rows searched; only
    /// snapshot reads are supported. Every distance is computed in `f64` after widening the
    /// elements, and rows whose vector is null are skipped. Returns at most `k` rows,
    /// nearest first, with every column read except the vector column and a
    /// [`DISTANCE_COLUMN`] of `Float64`; a NaN distance sorts last, and rows at equal
    /// distance keep read order. Two file slices are read at once, each on its own task, and
    /// their batches are searched in parallel on the process's CPU job slots. Each slice
    /// keeps up to as many batches in flight as there are CPU job slots, so memory holds two
    /// opened slices, up to twice that many batches, and `k` rows per query for the result
    /// and for each slice and batch in flight.
    ///
    /// Only vector columns, Arrow `FixedSizeList`s, are searched; Spark also searches plain
    /// array columns.
    ///
    /// # Errors
    ///
    /// Fails when `k` is zero, the column is missing or not a vector of `Float32`, `Float64`
    /// or `Int8`, `query` has another dimension, `options` ask for an incremental read, or,
    /// for an `Int8` column, a query value is not a whole number in `[-128, 127]`.
    ///
    /// # Example
    ///
    /// ```
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use arrow_array::{ArrayRef, FixedSizeListArray, Float32Array, Int32Array, RecordBatch};
    /// # use arrow_schema::{DataType, Field, Schema};
    /// use hudi_core::table::{DistanceMetric, ReadOptions, Table, VectorSearch};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> hudi_core::error::Result<()> {
    /// # let dir = tempfile::tempdir()?;
    /// # let uri = dir.path().to_str().unwrap();
    /// # let mut table = Table::create(uri)
    /// #     .with_table_name("docs")
    /// #     .with_record_key_fields(["id"])
    /// #     .create()
    /// #     .await?;
    /// # let item = Arc::new(Field::new("element", DataType::Float32, false));
    /// # let embedding = Field::new("embedding", DataType::FixedSizeList(item.clone(), 2), true)
    /// #     .with_metadata(HashMap::from([("hudi_type".into(), "VECTOR(2)".into())]));
    /// # let values = Float32Array::from(vec![1.0, 0.0, 0.0, 1.0]);
    /// # let batch = RecordBatch::try_new(
    /// #     Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false), embedding])),
    /// #     vec![
    /// #         Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
    /// #         Arc::new(FixedSizeListArray::new(item, 2, Arc::new(values), None)),
    /// #     ],
    /// # )?;
    /// # table.append([batch]).await?;
    /// let search = VectorSearch::new("embedding", 1).with_metric(DistanceMetric::L2);
    /// let nearest = table
    ///     .vector_search(&search, &[0.9, 0.1], &ReadOptions::new())
    ///     .await?;
    /// assert_eq!(nearest.num_rows(), 1);
    /// assert!(nearest.column_by_name("_hudi_distance").is_some());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn vector_search(
        &self,
        search: &VectorSearch,
        query: &[f64],
        options: &ReadOptions,
    ) -> Result<RecordBatch> {
        let corpus = self.search_corpus(search).await?;
        if query.len() != corpus.dimension {
            return Err(CoreError::Schema(format!(
                "Query vector dimension ({}) does not match corpus embedding dimension ({}) for \
                 column '{}'",
                query.len(),
                corpus.dimension,
                corpus.column
            )));
        }
        if corpus.element == DataType::Int8 {
            for v in query {
                if *v < f64::from(i8::MIN) || *v > f64::from(i8::MAX) {
                    return Err(CoreError::InvalidValue(format!(
                        "Query vector value {v:?} is out of range for byte corpus [-128, 127]"
                    )));
                }
                if v.trunc() != *v {
                    return Err(CoreError::InvalidValue(format!(
                        "Query vector value {v:?} is not a whole number. Byte corpus embeddings \
                         require integer-valued query vectors."
                    )));
                }
            }
        }
        let (schema, mut top) = self
            .scan_nearest(search, &corpus, vec![Query::new(query.to_vec())], options)
            .await?;
        let output = output_schema(&schema, &[]);
        top.pop()
            .unwrap_or_else(|| TopK::new(search.k))
            .into_batch(&schema, output, &[])
    }

    /// Find, for each row of `queries`, the rows nearest to its vector in `query_column`, as
    /// [`Self::vector_search`] does for one query.
    ///
    /// The query vectors, a `FixedSizeList`, `List` or `LargeList` column, must have the
    /// corpus vectors' element type and dimension; a query row whose vector is null is
    /// skipped. Each result row holds the corpus columns, the other query columns, with
    /// [`QUERY_COLUMN_PREFIX`] on a name a corpus column has, a [`QUERY_INDEX_COLUMN`] of
    /// `Int64`, and the [`DISTANCE_COLUMN`]. Rows are ordered by query index, then distance.
    ///
    /// The query index is the query row's position in `queries`, counting rows with a null
    /// vector. Spark's is an opaque id from `monotonically_increasing_id`.
    ///
    /// # Errors
    ///
    /// As [`Self::vector_search`], and when `query_column` is missing or its element type or
    /// dimension differs from the corpus column's.
    pub async fn vector_search_batch(
        &self,
        search: &VectorSearch,
        queries: &RecordBatch,
        query_column: &str,
        options: &ReadOptions,
    ) -> Result<RecordBatch> {
        let corpus = self.search_corpus(search).await?;
        let (query_index, vectors) = query_vectors(queries, query_column, &corpus)?;
        let positions: Vec<usize> = (0..vectors.len())
            .filter(|row| vectors[*row].is_some())
            .collect();
        let query_list: Vec<Query> = vectors.into_iter().flatten().map(Query::new).collect();
        let (corpus_schema, top) = self
            .scan_nearest(search, &corpus, query_list, options)
            .await?;

        let mut corpus_names: Vec<&str> = corpus_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        corpus_names.push(corpus.column.as_str());
        let query_indices: Vec<usize> = (0..queries.num_columns())
            .filter(|i| *i != query_index)
            .collect();
        let mut extra_fields: Vec<FieldRef> = query_indices
            .iter()
            .map(|i| {
                let field = queries.schema_ref().field(*i);
                let name = if corpus_names.contains(&field.name().as_str()) {
                    format!("{QUERY_COLUMN_PREFIX}{}", field.name())
                } else {
                    field.name().clone()
                };
                Arc::new(field.clone().with_name(name))
            })
            .collect();
        extra_fields.push(Arc::new(Field::new(
            QUERY_INDEX_COLUMN,
            DataType::Int64,
            false,
        )));
        let schema = output_schema(&corpus_schema, &extra_fields);
        let mut batches = Vec::with_capacity(positions.len());
        for (top, position) in top.into_iter().zip(positions) {
            let rows = top.kept();
            let repeat = UInt32Array::from(vec![position as u32; rows]);
            let mut extra: Vec<ArrayRef> = query_indices
                .iter()
                .map(|i| arrow::compute::take(queries.column(*i), &repeat, None))
                .collect::<std::result::Result<_, _>>()?;
            extra.push(Arc::new(Int64Array::from(vec![position as i64; rows])));
            batches.push(top.into_batch(&corpus_schema, schema.clone(), &extra)?);
        }
        Ok(concat_batches(&schema, &batches)?)
    }

    /// The vector column `search` names, checked as Spark's `HoodieVectorSearchPlanBuilder`
    /// checks the embedding column.
    async fn search_corpus(&self, search: &VectorSearch) -> Result<Corpus> {
        if search.k == 0 {
            return Err(CoreError::InvalidValue(
                "k must be a positive integer, got 0".to_string(),
            ));
        }
        let schema = self.get_schema().await?;
        let field = schema
            .fields()
            .iter()
            .find(|f| f.name().eq_ignore_ascii_case(&search.column))
            .ok_or_else(|| {
                let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
                CoreError::Schema(format!(
                    "Embedding column '{}' not found in table schema. Available columns: {}",
                    search.column,
                    names.join(", ")
                ))
            })?;
        match field.data_type() {
            DataType::FixedSizeList(item, dimension)
                if matches!(
                    item.data_type(),
                    DataType::Float32 | DataType::Float64 | DataType::Int8
                ) =>
            {
                Ok(Corpus {
                    column: field.name().clone(),
                    element: item.data_type().clone(),
                    dimension: *dimension as usize,
                })
            }
            other => Err(CoreError::Schema(format!(
                "Embedding column '{}' has type {other}, expected a vector of Float32, Float64 \
                 or Int8",
                search.column
            ))),
        }
    }

    /// Stream the table and keep the nearest rows to each query. Returns the schema of the
    /// corpus columns the result carries, the columns read less the vector column, and one
    /// [`TopK`] per query.
    async fn scan_nearest(
        &self,
        search: &VectorSearch,
        corpus: &Corpus,
        queries: Vec<Query>,
        options: &ReadOptions,
    ) -> Result<(SchemaRef, Vec<TopK>)> {
        let mut read = options.clone();
        if let Some(projection) = read.projection.as_mut()
            && !projection.contains(&corpus.column)
        {
            projection.push(corpus.column.clone());
        }
        // The schema the read's batches carry, so a search that reads no batch returns the
        // same columns as one that does.
        let data_schema = self.data_schema_for_read().await?;
        let fields: Vec<FieldRef> = match &read.projection {
            Some(projection) => projection
                .iter()
                .map(|name| data_schema.field_with_name(name).cloned().map(Arc::new))
                .collect::<std::result::Result<_, _>>()?,
            None => data_schema.fields().iter().cloned().collect(),
        };
        let corpus_schema: SchemaRef = Arc::new(Schema::new(
            fields
                .into_iter()
                .filter(|f| f.name() != &corpus.column)
                .collect::<Vec<_>>(),
        ));
        if queries.is_empty() {
            return Ok((corpus_schema, Vec::new()));
        }
        let scan = Arc::new(Scan {
            column: corpus.column.clone(),
            metric: search.metric,
            max_distance: search.max_distance,
            k: search.k,
            queries,
        });
        let slices = self.read_snapshot_slices(&read).await?;
        Ok((corpus_schema, search_slices(scan, slices).await?))
    }
}

/// How many file slices a search reads at once.
const SLICES_IN_FLIGHT: usize = 2;

/// Search `slices`, [`SLICES_IN_FLIGHT`] at a time, each read on its own task so that
/// decoding one slice does not wait for another. Partial results merge in read order, so
/// rows at equal distance keep the order a sequential scan gives them.
async fn search_slices(scan: Arc<Scan>, slices: Vec<SliceStreamFuture>) -> Result<Vec<TopK>> {
    let mut per_slice = futures::stream::iter(slices)
        .map(|slice| spawn_aborting(search_slice(scan.clone(), slice)))
        .buffered(SLICES_IN_FLIGHT);
    let mut top = scan.no_rows();
    while let Some(partial) = per_slice.try_next().await? {
        top = merge_in_read_order(&scan, top, partial).await?;
    }
    Ok(top)
}

/// The nearest rows of one slice. Batches are searched side by side as CPU jobs while the
/// next ones are read, up to [`cpu_job_slots`] batches at a time.
async fn search_slice(scan: Arc<Scan>, slice: SliceStreamFuture) -> Result<Vec<TopK>> {
    let mut partials = slice
        .await?
        .map_ok(|batch| {
            let scan = scan.clone();
            async move { one_cpu_job(move || scan.search(&batch)).await }
        })
        .try_buffered(cpu_job_slots());
    let mut top = scan.no_rows();
    while let Some(partial) = partials.try_next().await? {
        top = merge_in_read_order(&scan, top, partial).await?;
    }
    Ok(top)
}

/// Merge `partial`, whose rows follow `top`'s in read order, into `top`: on the calling task
/// when [`Scan::merges_on_task`] says so, as a CPU job otherwise.
async fn merge_in_read_order(scan: &Scan, top: Vec<TopK>, partial: Vec<TopK>) -> Result<Vec<TopK>> {
    let on_task = scan.merges_on_task(&top, &partial);
    let merge = move || {
        let mut top = top;
        for (top, partial) in top.iter_mut().zip(partial) {
            top.merge(partial)?;
        }
        Ok(top)
    };
    if on_task {
        merge()
    } else {
        one_cpu_job(merge).await
    }
}

/// The most bytes of kept rows a single-query scan merges on its own task: a merge copies
/// the rows it keeps, and a copy this small takes less time than a CPU job's hand-off.
const MERGE_ON_TASK_MAX_BYTES: usize = 256 * 1024;

struct Corpus {
    column: String,
    element: DataType,
    dimension: usize,
}

/// The query vectors of `queries`, widened, with the index of their column.
fn query_vectors(
    queries: &RecordBatch,
    query_column: &str,
    corpus: &Corpus,
) -> Result<(usize, Vec<Option<Vec<f64>>>)> {
    let schema = queries.schema();
    let (index, field) = schema
        .fields()
        .iter()
        .enumerate()
        .find(|(_, f)| f.name().eq_ignore_ascii_case(query_column))
        .ok_or_else(|| {
            CoreError::Schema(format!(
                "Embedding column '{query_column}' not found in the query batch"
            ))
        })?;
    let (item, dimension) = match field.data_type() {
        DataType::FixedSizeList(item, dimension) => (item, Some(*dimension as usize)),
        DataType::List(item) | DataType::LargeList(item) => (item, None),
        other => {
            return Err(CoreError::Schema(format!(
                "Embedding column '{query_column}' has type {other}, expected an array type"
            )));
        }
    };
    if item.data_type() != &corpus.element {
        return Err(CoreError::Schema(format!(
            "Corpus embedding column '{}' has element type {} but query embedding column \
             '{query_column}' has element type {}. Both must use the same element type.",
            corpus.column,
            corpus.element,
            item.data_type()
        )));
    }
    if let Some(dimension) = dimension
        && dimension != corpus.dimension
    {
        return Err(CoreError::Schema(format!(
            "Corpus embedding dimension ({}) does not match query embedding dimension \
             ({dimension})",
            corpus.dimension
        )));
    }
    let column = queries.column(index);
    let vectors = (0..column.len())
        .map(|row| {
            if column.is_null(row) {
                return Ok(None);
            }
            let vector = match column.data_type() {
                DataType::FixedSizeList(..) => column.as_fixed_size_list().value(row),
                DataType::List(_) => column.as_list::<i32>().value(row),
                _ => column.as_list::<i64>().value(row),
            };
            if vector.len() != corpus.dimension {
                return Err(CoreError::Schema(format!(
                    "Hudi vector search: vector dimension mismatch ({} vs {}). Ensure all \
                     embeddings have the same number of dimensions as the query vector.",
                    corpus.dimension,
                    vector.len()
                )));
            }
            let widened = cast(&vector, &DataType::Float64)?;
            Ok(Some(
                widened.as_primitive::<Float64Type>().values().to_vec(),
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((index, vectors))
}

/// What a scan searches every batch for.
struct Scan {
    column: String,
    metric: DistanceMetric,
    max_distance: Option<f64>,
    k: usize,
    queries: Vec<Query>,
}

impl Scan {
    /// An empty result for each query.
    fn no_rows(&self) -> Vec<TopK> {
        self.queries.iter().map(|_| TopK::new(self.k)).collect()
    }

    /// Whether `partial` is merged into `top` on the calling task rather than as a CPU job.
    /// A scan merges once per batch; for a single query whose two results hold at most
    /// [`MERGE_ON_TASK_MAX_BYTES`], the merge is less work than handing it to a CPU job.
    /// With several queries a merge is one per query and stays a CPU job, as does one whose
    /// rows carry more bytes, such as wide payload columns.
    fn merges_on_task(&self, top: &[TopK], partial: &[TopK]) -> bool {
        self.queries.len() == 1
            && top
                .iter()
                .chain(partial)
                .map(TopK::memory_size)
                .sum::<usize>()
                <= MERGE_ON_TASK_MAX_BYTES
    }

    /// The nearest rows of `batch` to each query. One query's distances are alive at a
    /// time; cosine norms of the rows are computed once for several queries.
    fn search(&self, batch: &RecordBatch) -> Result<Vec<TopK>> {
        let index = batch.schema().index_of(&self.column)?;
        let list = batch
            .column(index)
            .as_fixed_size_list_opt()
            .ok_or_else(|| {
                CoreError::Schema(format!(
                    "Embedding column '{}' read as {}",
                    self.column,
                    batch.column(index).data_type()
                ))
            })?;
        let keep: Vec<usize> = (0..batch.num_columns()).filter(|i| *i != index).collect();
        let rows = batch.project(&keep)?;
        let shared = (self.metric == DistanceMetric::Cosine && self.queries.len() > 1)
            .then(|| norms(list))
            .transpose()?;
        self.queries
            .iter()
            .map(|query| {
                let distances = distances(self.metric, list, query, shared.as_deref())?;
                let mut top = TopK::new(self.k);
                top.offer(&rows, &distances, self.max_distance)?;
                Ok(top)
            })
            .collect()
    }
}

/// Run `job` as a CPU job on the process's shared job slots.
async fn one_cpu_job<T, F>(job: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    run_cpu_jobs(vec![job])
        .await?
        .pop()
        .ok_or_else(|| CoreError::ReadFileSliceError("vector search job returned nothing".into()))
}

/// The corpus columns, then `extra`, then the distance.
fn output_schema(corpus: &SchemaRef, extra: &[FieldRef]) -> SchemaRef {
    let mut fields: Vec<FieldRef> = corpus.fields().iter().cloned().collect();
    fields.extend(extra.iter().cloned());
    fields.push(Arc::new(Field::new(
        DISTANCE_COLUMN,
        DataType::Float64,
        false,
    )));
    Arc::new(Schema::new(fields))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow_array::{FixedSizeListArray, Float32Array, StringArray};
    use futures::FutureExt;

    use super::*;

    fn scan(queries: usize, k: usize) -> Scan {
        Scan {
            column: "v".into(),
            metric: DistanceMetric::L2,
            max_distance: None,
            k,
            queries: (0..queries).map(|_| Query::new(vec![1.0])).collect(),
        }
    }

    fn ids(top: TopK) -> Vec<String> {
        let corpus = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let result = top
            .into_batch(&corpus, output_schema(&corpus, &[]), &[])
            .unwrap();
        // An id padded to widen its row is named by its first character.
        result
            .column(0)
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(|id| id[..1].to_string())
            .collect()
    }

    /// One row whose id is `id` followed by `pad` bytes.
    fn padded_row(id: &str, pad: usize) -> RecordBatch {
        one_row(&format!("{id}{}", "x".repeat(pad)))
    }

    fn kept(rows: &RecordBatch) -> TopK {
        let mut top = TopK::new(10);
        top.offer(rows, &[Some(0.0)], None).unwrap();
        top
    }

    /// A single query merges on the slice's task while both results stay within the byte
    /// bound; more queries, or a result past the bound, merge as CPU jobs.
    #[test]
    fn test_only_a_single_query_with_small_results_merges_on_task() {
        let small = [kept(&one_row("a"))];
        let wide = [kept(&padded_row("a", MERGE_ON_TASK_MAX_BYTES))];
        assert!(scan(1, 10).merges_on_task(&small, &small));
        assert!(!scan(1, 10).merges_on_task(&small, &wide));
        assert!(!scan(1, 10).merges_on_task(&wide, &small));
        assert!(!scan(2, 10).merges_on_task(&small, &small));
    }

    /// A slice's batches merge in read order, on the slice's task or as CPU jobs: rows at
    /// equal distance in later batches lose the tie.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_a_slice_merges_its_batches_in_read_order() {
        for (queries, pad) in [(1, 0), (2, 0), (1, MERGE_ON_TASK_MAX_BYTES / 2)] {
            let slice: SliceStreamFuture = async move {
                let batches = ["a", "b", "c"].map(|id| Ok(padded_row(id, pad)));
                Ok(futures::stream::iter(batches).boxed())
            }
            .boxed();
            let scan = Arc::new(scan(queries, 2));
            let top = search_slice(scan, slice).await.unwrap();
            assert_eq!(top.len(), queries);
            for top in top {
                assert_eq!(
                    ids(top),
                    ["a", "b"],
                    "{queries} queries, rows padded by {pad}"
                );
            }
        }
    }

    fn one_row(id: &str) -> RecordBatch {
        let item = Arc::new(Field::new("element", DataType::Float32, false));
        let schema = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("v", DataType::FixedSizeList(item.clone(), 1), false),
        ]);
        let vectors =
            FixedSizeListArray::new(item, 1, Arc::new(Float32Array::from(vec![1.0])), None);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(StringArray::from(vec![id])), Arc::new(vectors)],
        )
        .unwrap()
    }

    /// The second slice is read while the first is still being read: the first slice's
    /// only batch arrives after the second slice yields one, which a scan reading one slice
    /// after the other never gets to. The first slice's row still comes first on the tie.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_slices_are_read_side_by_side_and_merged_in_read_order() {
        let (sent, received) = tokio::sync::oneshot::channel::<()>();
        let first: SliceStreamFuture = async move {
            let batch = async move {
                received
                    .await
                    .map_err(|e| CoreError::ReadFileSliceError(e.to_string()))?;
                Ok(one_row("first"))
            };
            Ok(futures::stream::once(batch).boxed())
        }
        .boxed();
        let second: SliceStreamFuture = async move {
            let batch = async move {
                let _ = sent.send(());
                Ok(one_row("second"))
            };
            Ok(futures::stream::once(batch).boxed())
        }
        .boxed();
        let scan = Arc::new(Scan {
            column: "v".into(),
            metric: DistanceMetric::L2,
            max_distance: None,
            k: 2,
            queries: vec![Query::new(vec![1.0])],
        });
        let mut top = tokio::time::timeout(
            Duration::from_secs(30),
            search_slices(scan, vec![first, second]),
        )
        .await
        .expect("the second slice was not read until the first one ended")
        .unwrap();
        let corpus = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let result = top
            .pop()
            .unwrap()
            .into_batch(&corpus, output_schema(&corpus, &[]), &[])
            .unwrap();
        let ids: Vec<&str> = result
            .column(0)
            .as_string::<i32>()
            .iter()
            .flatten()
            .collect();
        assert_eq!(ids, ["first", "second"]);
    }
}
