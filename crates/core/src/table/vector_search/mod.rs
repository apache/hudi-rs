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

mod distance;
mod top_k;

use std::sync::Arc;

use arrow::compute::{cast, concat_batches};
use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use futures::TryStreamExt;

pub use distance::DistanceMetric;
use distance::{Query, distances};
use top_k::TopK;

use crate::Result;
use crate::error::CoreError;
use crate::table::{ReadOptions, Table};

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
    /// distance keep read order. Memory holds `k` rows besides the batch being read.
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
        let mut state = Scan {
            column: corpus.column.clone(),
            metric: search.metric,
            max_distance: search.max_distance,
            top: queries.iter().map(|_| TopK::new(search.k)).collect(),
            queries,
        };
        let mut stream = self.read_stream(&read).await?;
        while let Some(batch) = stream.try_next().await? {
            // Distances cost a pass over every element of the batch.
            state = tokio::task::spawn_blocking(move || state.add(&batch).map(|()| state))
                .await
                .map_err(|e| match e.try_into_panic() {
                    Ok(panic) => std::panic::resume_unwind(panic),
                    Err(e) => {
                        CoreError::ReadFileSliceError(format!("vector search task failed: {e}"))
                    }
                })??;
        }
        Ok((corpus_schema, state.top))
    }
}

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

/// The search state carried across the batches of one scan.
struct Scan {
    column: String,
    metric: DistanceMetric,
    max_distance: Option<f64>,
    queries: Vec<Query>,
    top: Vec<TopK>,
}

impl Scan {
    fn add(&mut self, batch: &RecordBatch) -> Result<()> {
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
        for (query, top) in self.queries.iter().zip(&mut self.top) {
            let distances = distances(self.metric, list, query)?;
            top.offer(&rows, &distances, self.max_distance)?;
        }
        Ok(())
    }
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
