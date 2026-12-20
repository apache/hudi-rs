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
//! Custom DataFusion execution plan for reading Hudi tables through
//! [`FileGroupReader`], supporting all base file formats and MOR log merging.

use std::fmt;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, FieldRef, Schema, SchemaRef};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};
use datafusion_common::DataFusionError::Execution;
use datafusion_common::stats::Precision;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{ColumnStatistics, DataFusionError, Result, Statistics};
use datafusion_physical_expr::PhysicalExpr;
use futures::stream::{self, BoxStream, TryStreamExt};
use futures::{Stream, StreamExt};

use crate::{external_error, inexact_usize_from_u64, slices_per_partition, view_type};
use hudi_core::file_group::file_slice::FileSlice;
use hudi_core::file_group::reader::FileGroupReader;
use hudi_core::table::ReadOptions;

/// DataFusion execution plan that reads Hudi file slices through
/// [`FileGroupReader`].
///
/// Used for non-Parquet base file formats (Lance) and MOR snapshot
/// queries where base + log file merging is required. Parquet-only
/// COW and MOR read-optimized queries continue to use DataFusion's
/// native `ParquetSource` path for row-group/page-level pruning.
#[derive(Debug, Clone)]
pub struct HudiScanExec {
    // The provider's cache owns the same listing. Partition ranges let several
    // plans reuse it without copying file names and log metadata per slice.
    file_slices: Arc<Vec<FileSlice>>,
    file_slice_partitions: Vec<Range<usize>>,
    file_group_reader: Arc<FileGroupReader>,
    read_options: ReadOptions,
    input_partitions: usize,
    file_slice_read_concurrency: usize,
    projected_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    limit: Option<usize>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl HudiScanExec {
    /// Reserve for as many slices as the pool will grant, down to one.
    ///
    /// Returns how many may be read at once. Reaching the pool's limit lowers
    /// the fan-out; it never fails the scan — a read under memory pressure is
    /// supposed to get slower, not to stop. One slice is admitted whether or not
    /// the pool grants it, because refusing to read is not a degraded read and
    /// the reservation is an estimate, not a measurement.
    /// How many slices to attempt, before the memory pool lowers it further.
    ///
    /// A slice whose log size the listing did not record cannot be estimated.
    /// Reading that gap as zero bytes would reserve only the per-slice floor for
    /// exactly the slices least is known about, understating pressure on the
    /// pool — and it would contradict `slices_in_flight`, which admits one slice
    /// in the same situation. The rule is the same in both places so that an
    /// unmeasured slice means one thing throughout the scan.
    fn planned_slices(configured: usize, file_slices: &[FileSlice]) -> usize {
        if file_slices.iter().any(|s| s.log_size_bytes().is_none()) {
            return 1;
        }
        configured.min(file_slices.len()).max(1)
    }

    fn reserve_for_slices(
        reservation: &mut MemoryReservation,
        per_slice_bytes: usize,
        planned: usize,
    ) -> usize {
        if per_slice_bytes == 0 {
            return planned;
        }
        for n in (1..=planned).rev() {
            if reservation.try_grow(per_slice_bytes * n).is_ok() {
                return n;
            }
        }
        1
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        file_slices: Arc<Vec<FileSlice>>,
        file_group_reader: Arc<FileGroupReader>,
        read_options: ReadOptions,
        input_partitions: usize,
        file_slice_read_concurrency: usize,
        schema: SchemaRef,
        projection: Option<Vec<usize>>,
        limit: Option<usize>,
    ) -> Self {
        let projected_schema = if let Some(ref proj) = projection {
            let fields: Vec<_> = proj.iter().map(|&i| schema.field(i).clone()).collect();
            Arc::new(arrow_schema::Schema::new(fields))
        } else {
            schema.clone()
        };

        // Empty input is normalized to one empty partition so that
        // `Partitioning::UnknownPartitioning(0)` doesn't propagate downstream
        // (DataFusion's planners typically expect at least one partition; some
        // operators panic on zero). `execute(0)` then returns an empty stream
        // via the `if file_slices.is_empty()` short-circuit below.
        let chunk_size = slices_per_partition(file_slices.len(), input_partitions);
        let partitions: Vec<_> = (0..file_slices.len().max(1))
            .step_by(chunk_size)
            .map(|start| start..(start + chunk_size).min(file_slices.len()))
            .collect();
        let n_partitions = partitions.len();

        let properties = PlanProperties::new(
            datafusion::physical_expr::EquivalenceProperties::new(projected_schema.clone()),
            Partitioning::UnknownPartitioning(n_partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );

        Self {
            file_slices,
            file_slice_partitions: partitions,
            file_group_reader,
            read_options,
            input_partitions,
            file_slice_read_concurrency: file_slice_read_concurrency.max(1),
            projected_schema,
            projection,
            limit,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn read_options(&self) -> &ReadOptions {
        &self.read_options
    }

    #[cfg(test)]
    pub(crate) fn file_slices(&self) -> &Arc<Vec<FileSlice>> {
        &self.file_slices
    }
}

/// Cast the string and binary columns of `batch` to the view types `schema`
/// declares for them; every other column passes through as the reader made it.
///
/// Columns are matched by position, since the reader produced this batch for
/// this projection. When a cast is needed, a batch whose width or cast column
/// name differs from the declared schema is an error: casting across a
/// misaligned position would hide the misalignment. Each field keeps the batch's
/// nullability, because a meta field the table does not populate is declared
/// non-nullable yet read back as nulls.
fn cast_batch_to_schema(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let to_view = |from: &DataType, to: &DataType| view_type(from).as_ref() == Some(to);
    let needs_cast = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .any(|(col, declared)| to_view(col.data_type(), declared.data_type()));
    if !needs_cast {
        return Ok(batch);
    }
    if batch.num_columns() != schema.fields().len() {
        return Err(Execution(format!(
            "Batch has {} columns but the declared schema has {}",
            batch.num_columns(),
            schema.fields().len()
        )));
    }
    let batch_schema = batch.schema();
    let mut fields: Vec<FieldRef> = Vec::with_capacity(batch.num_columns());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (i, (actual, col)) in batch_schema
        .fields()
        .iter()
        .zip(batch.columns())
        .enumerate()
    {
        let Some(declared) = schema
            .fields()
            .get(i)
            .filter(|declared| to_view(col.data_type(), declared.data_type()))
        else {
            fields.push(actual.clone());
            columns.push(col.clone());
            continue;
        };
        if actual.name() != declared.name() {
            return Err(Execution(format!(
                "Batch column '{}' does not match the declared column '{}' at the same position",
                actual.name(),
                declared.name()
            )));
        }
        let cast = arrow::compute::cast(col, declared.data_type()).map_err(|e| {
            Execution(format!(
                "Failed to cast column '{}' from {} to {}: {e}",
                actual.name(),
                col.data_type(),
                declared.data_type()
            ))
        })?;
        fields.push(Arc::new(
            actual
                .as_ref()
                .clone()
                .with_data_type(declared.data_type().clone()),
        ));
        columns.push(cast);
    }
    RecordBatch::try_new_with_options(
        Arc::new(Schema::new_with_metadata(
            fields,
            batch_schema.metadata().clone(),
        )),
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| {
        Execution(format!(
            "Failed to rebuild batch in the declared schema: {e}"
        ))
    })
}

struct LimitBatchStream {
    inner: BoxStream<'static, Result<RecordBatch>>,
    remaining: usize,
}

impl LimitBatchStream {
    fn new<S>(stream: S, limit: usize) -> Self
    where
        S: Stream<Item = Result<RecordBatch>> + Send + 'static,
    {
        Self {
            inner: stream.boxed(),
            remaining: limit,
        }
    }
}

impl Stream for LimitBatchStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.remaining == 0 {
            return Poll::Ready(None);
        }

        match this.inner.as_mut().poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                let row_count = batch.num_rows();
                if row_count > this.remaining {
                    let limited = batch.slice(0, this.remaining);
                    this.remaining = 0;
                    Poll::Ready(Some(Ok(limited)))
                } else {
                    this.remaining -= row_count;
                    Poll::Ready(Some(Ok(batch)))
                }
            }
            other => other,
        }
    }
}

struct BaselineMetricStream {
    inner: BoxStream<'static, Result<RecordBatch>>,
    baseline_metrics: BaselineMetrics,
}

impl BaselineMetricStream {
    fn new<S>(stream: S, baseline_metrics: BaselineMetrics) -> Self
    where
        S: Stream<Item = Result<RecordBatch>> + Send + 'static,
    {
        Self {
            inner: stream.boxed(),
            baseline_metrics,
        }
    }
}

impl Stream for BaselineMetricStream {
    type Item = Result<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let _timer = this.baseline_metrics.elapsed_compute().timer();
        let poll = this.inner.as_mut().poll_next(cx);
        this.baseline_metrics.record_poll(poll)
    }
}

impl DisplayAs for HudiScanExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match t {
            DisplayFormatType::Default | DisplayFormatType::Verbose => {
                write!(
                    f,
                    "HudiScanExec: input_partitions={}, partitions={}, file_slices={}, file_slice_read_concurrency={}, projection={:?}, limit={:?}",
                    self.input_partitions,
                    self.file_slice_partitions.len(),
                    self.file_slices.len(),
                    self.file_slice_read_concurrency,
                    self.projection,
                    self.limit,
                )?;
                let variant = self.file_group_reader.variant_scan();
                if !variant.predicates().is_empty() {
                    write!(f, ", variant_predicates={}", variant.predicates().len())?;
                }
                if let Some((name, _)) = variant.projection() {
                    write!(f, ", variant_projection={name}")?;
                }
                Ok(())
            }
            _ => {
                write!(f, "HudiScanExec")
            }
        }
    }
}

impl ExecutionPlan for HudiScanExec {
    fn name(&self) -> &str {
        "HudiScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            Err(Execution(
                "HudiScanExec is a leaf node and does not accept children".to_string(),
            ))
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    // Default `cardinality_effect()` (`Unknown`) is intentional. The
    // `CardinalityEffect::Equal` variant describes pass-through nodes that
    // preserve their input cardinality; for a leaf scan whose row count
    // comes from `partition_statistics()`, `Unknown` is the conservative
    // and correct value.

    // We deliberately do NOT override `repartitioned`. Partition count is
    // fixed at `scan()` time from `state.target_partitions` (or the
    // `hoodie.read.input.partitions` config) and we re-chunk file slices
    // accordingly. Re-chunking after the fact would require redistributing
    // already-bound `FileSlice` lists, which is not currently worth the
    // complexity. Default `Ok(None)` declines re-partitioning.
    fn execute(
        &self,
        partition: usize,
        context: Arc<datafusion::execution::TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let indices = self
            .file_slice_partitions
            .get(partition)
            .ok_or_else(|| {
                Execution(format!(
                    "HudiScanExec partition {partition} out of range (have {})",
                    self.file_slice_partitions.len()
                ))
            })?
            .clone();
        let file_slices = &self.file_slices[indices.clone()];

        let projected_schema = self.projected_schema.clone();
        let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);

        if file_slices.is_empty() || self.limit == Some(0) {
            let stream = BaselineMetricStream::new(futures::stream::empty(), baseline_metrics);
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                projected_schema,
                stream,
            )));
        }

        let reader = self.file_group_reader.clone();
        let options = self.read_options.clone();
        // The reader yields string and binary columns in their storage types
        // while the plan may declare view types for them.
        let declared = projected_schema.clone();
        // The plan-time budget cannot see what else is running. Registering with
        // the pool lets this scan account for what it is about to hold and, when
        // the pool is already under pressure, read fewer slices at once instead
        // of allocating anyway. Dropping the reservation with the stream returns
        // the bytes.
        let mut reservation = MemoryConsumer::new(format!("HudiScanExec[{partition}]"))
            .register(context.memory_pool());
        let planned = Self::planned_slices(self.file_slice_read_concurrency, file_slices);
        let per_slice = file_slices
            .iter()
            .map(|s| {
                hudi_core::file_group::admission::estimated_slice_bytes(
                    s.log_size_bytes().unwrap_or(0),
                )
            })
            .max()
            .unwrap_or(0) as usize;
        let concurrency = Self::reserve_for_slices(&mut reservation, per_slice, planned);

        let file_slices = Arc::clone(&self.file_slices);
        let stream = stream::iter(indices)
            .map(move |idx| {
                let file_slices = Arc::clone(&file_slices);
                let reader = reader.clone();
                let options = options.clone();
                let declared = declared.clone();
                async move {
                    let inner_stream = reader
                        .read_file_slice_stream(&file_slices[idx], &options)
                        .await
                        .map_err(|e| external_error("Failed to read file slice", e))?;
                    Ok::<_, DataFusionError>(
                        inner_stream
                            .map_err(|e| external_error("Failed to read batch", e))
                            .and_then(move |batch| {
                                futures::future::ready(cast_batch_to_schema(batch, &declared))
                            }),
                    )
                }
            })
            // Scan output is unordered; SQL ordering is provided by explicit
            // SortExec nodes. Keep both stages on the same small knob: one cap
            // for async stream construction and one cap for active slice
            // streams. Raising this can multiply memory pressure across input
            // partitions on wide MOR scans.
            .buffer_unordered(concurrency)
            .try_flatten_unordered(concurrency)
            .boxed();
        let stream = if let Some(limit) = self.limit {
            LimitBatchStream::new(stream, limit).boxed()
        } else {
            stream
        };
        let stream = BaselineMetricStream::new(stream, baseline_metrics);
        // Held for the life of the stream: the bytes are returned when the scan
        // finishes or is dropped, not when this function returns.
        let stream = stream.map(move |item| {
            let _keep = &reservation;
            item
        });

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            projected_schema,
            stream,
        )))
    }

    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        let column_statistics =
            vec![ColumnStatistics::new_unknown(); self.projected_schema.fields().len()];

        let slices = match partition {
            None => self.file_slices.as_slice(),
            Some(idx) => match self.file_slice_partitions.get(idx) {
                Some(indices) => &self.file_slices[indices.clone()],
                None => return Ok(Arc::new(Statistics::new_unknown(&self.projected_schema))),
            },
        };

        Ok(Arc::new(Self::aggregate_partitions(
            std::iter::once(slices),
            column_statistics,
        )))
    }

    fn try_swapping_with_projection(
        &self,
        projection: &datafusion::physical_plan::projection::ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        use arrow_schema::Field;
        use datafusion::physical_plan::projection::ProjectionExec;
        use datafusion_physical_expr::expressions::Column;

        if self.file_group_reader.variant_scan().projection().is_some() {
            return Ok(None);
        }
        let mut selected = None;
        let mut expressions = projection.expr().to_vec();
        for output in &mut expressions {
            if output.expr.downcast_ref::<Column>().is_some() {
                continue;
            }
            let Some((column, path)) = crate::variant::projected_path(output.expr.as_ref()) else {
                return Ok(None);
            };
            let index = column.index();
            if selected
                .as_ref()
                .is_some_and(|(old, selected_path)| *old != index || selected_path != &path)
            {
                return Ok(None);
            }
            selected = Some((index, path));
            output.expr = Arc::new(column.clone());
        }
        let Some((index, path)) = selected else {
            return Ok(None);
        };
        // A second projection of the original Variant still needs the complete value.
        if projection.expr().iter().any(|p| {
            p.expr
                .downcast_ref::<Column>()
                .is_some_and(|column| column.index() == index)
        }) {
            return Ok(None);
        }
        let field = self.projected_schema.field(index);
        if field.extension_type_name() != Some("arrow.parquet.variant") {
            return Ok(None);
        }
        let mut fields = self.projected_schema.fields().to_vec();
        fields[index] = Arc::new(Field::new(field.name(), path.target_type().clone(), true));
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            self.projected_schema.metadata().clone(),
        ));
        let properties = self.properties.as_ref().clone().with_eq_properties(
            datafusion::physical_expr::EquivalenceProperties::new(schema.clone()),
        );
        let variant = self
            .file_group_reader
            .variant_scan()
            .clone()
            .with_projection(field.name(), path);
        let scan = Self {
            file_group_reader: Arc::new(
                self.file_group_reader
                    .as_ref()
                    .clone()
                    .with_variant_scan(variant),
            ),
            projected_schema: schema,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
            ..self.clone()
        };
        Ok(Some(Arc::new(
            ProjectionExec::try_new_with_schema_metadata(
                expressions,
                Arc::new(scan),
                &projection.schema(),
            )?,
        )))
    }

    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(Self {
            file_slices: Arc::clone(&self.file_slices),
            file_slice_partitions: self.file_slice_partitions.clone(),
            file_group_reader: self.file_group_reader.clone(),
            read_options: self.read_options.clone(),
            input_partitions: self.input_partitions,
            file_slice_read_concurrency: self.file_slice_read_concurrency,
            projected_schema: self.projected_schema.clone(),
            projection: self.projection.clone(),
            limit,
            properties: self.properties.clone(),
            // `with_fetch` is a planner-time clone used before execution. Metrics
            // belong to the cloned plan instance and must start empty.
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }

    fn fetch(&self) -> Option<usize> {
        self.limit
    }
}

impl HudiScanExec {
    fn aggregate_partitions<'a, I>(
        partitions: I,
        column_statistics: Vec<ColumnStatistics>,
    ) -> Statistics
    where
        I: IntoIterator<Item = &'a [FileSlice]>,
    {
        let mut total_rows: u64 = 0;
        let mut total_byte_size: u64 = 0;
        let mut have_row_estimate = false;
        let mut have_byte_estimate = false;

        for slices in partitions {
            for file_slice in slices {
                if let Some(meta) = file_slice
                    .base_file
                    .as_ref()
                    .and_then(|b| b.file_metadata.as_ref())
                {
                    if meta.num_records > 0 {
                        total_rows = total_rows.saturating_add(meta.num_records as u64);
                        have_row_estimate = true;
                    }
                    if meta.size > 0 {
                        total_byte_size = total_byte_size.saturating_add(meta.size);
                        have_byte_estimate = true;
                    }
                }
                for log_file in &file_slice.log_files {
                    if let Some(meta) = &log_file.file_metadata
                        && meta.size > 0
                    {
                        total_byte_size = total_byte_size.saturating_add(meta.size);
                        have_byte_estimate = true;
                    }
                }
            }
        }

        let num_rows = if have_row_estimate {
            inexact_usize_from_u64(total_rows)
        } else {
            Precision::Absent
        };
        let total_byte_size = if have_byte_estimate {
            inexact_usize_from_u64(total_byte_size)
        } else {
            Precision::Absent
        };

        Statistics {
            num_rows,
            total_byte_size,
            column_statistics,
        }
    }
}

#[cfg(test)]
mod memory_pool_tests {
    use super::*;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};

    const SLICE: usize = 100 * 1024 * 1024;

    fn reservation(pool_bytes: usize) -> MemoryReservation {
        let pool = Arc::new(GreedyMemoryPool::new(pool_bytes)) as Arc<dyn MemoryPool>;
        MemoryConsumer::new("test").register(&pool)
    }

    /// A pool with room for everything planned changes nothing.
    #[test]
    fn a_pool_with_room_grants_the_planned_fan_out() {
        let mut r = reservation(SLICE * 8);
        assert_eq!(HudiScanExec::reserve_for_slices(&mut r, SLICE, 4), 4);
    }

    /// A pool with room for fewer slices lowers the fan-out rather than failing.
    /// This is the behaviour the requirement names: slower, not failed.
    #[test]
    fn a_tight_pool_lowers_the_fan_out_instead_of_failing() {
        let mut r = reservation(SLICE * 2 + SLICE / 2);
        let granted = HudiScanExec::reserve_for_slices(&mut r, SLICE, 8);
        assert_eq!(granted, 2, "room for two slices must grant two, not eight");
        assert!(granted > 0, "a lowered fan-out is still a fan-out");
    }

    /// A pool with no room still admits one slice. Refusing to read is not a
    /// degraded read, and the reservation is an estimate rather than a
    /// measurement — declining to start on it would fail scans that would fit.
    #[test]
    fn an_exhausted_pool_still_admits_one_slice() {
        let mut r = reservation(1);
        assert_eq!(HudiScanExec::reserve_for_slices(&mut r, SLICE, 8), 1);
    }

    /// Nothing to estimate means nothing to reserve: a slice with no log files
    /// costs no merge map, and the plan-time budget already bounded the rest.
    #[test]
    fn a_zero_estimate_reserves_nothing_and_keeps_the_plan() {
        let mut r = reservation(1);
        assert_eq!(HudiScanExec::reserve_for_slices(&mut r, 0, 6), 6);
    }

    /// A slice whose log files were listed without sizes must not be treated as
    /// costing nothing.
    ///
    /// `slices_in_flight` admits one slice when any log size is unknown. The
    /// reservation used to read the same gap as zero bytes and reserve only the
    /// 33 MiB floor, so the two halves of the same budget disagreed about what an
    /// unmeasured slice costs. This pins them together.
    #[test]
    fn an_unmeasured_log_file_plans_one_slice() {
        use hudi_core::file_group::base_file::BaseFile;
        use hudi_core::file_group::log_file::LogFile;
        use hudi_core::storage::file_metadata::FileMetadata;
        use std::str::FromStr;

        let slice_with = |sized: bool| {
            let base = BaseFile::from_str(
                "54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_0-7-24_20250109233025121.parquet",
            )
            .unwrap();
            let mut slice = FileSlice::new(base, "".to_string());
            let mut log = LogFile::from_str(
                ".54e9a5e9-ee5d-4ed2-acee-720b5810d380-0_20250109233025121.log.1_0-51-115",
            )
            .unwrap();
            if sized {
                log.file_metadata = Some(FileMetadata::new("log.1", 1024));
            }
            slice.log_files.insert(log);
            slice
        };

        let measured = vec![slice_with(true), slice_with(true)];
        assert_eq!(
            HudiScanExec::planned_slices(4, &measured),
            2,
            "with every log size known the ceiling stands, bounded by slice count"
        );

        let mut mixed = measured.clone();
        mixed.push(slice_with(false));
        assert_eq!(
            HudiScanExec::planned_slices(4, &mixed),
            1,
            "one unmeasured slice is enough to fall back to admitting one"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Int32Array;
    use arrow_schema::Schema;
    use arrow_schema::{DataType, Field};
    use hudi_core::config::util::empty_options;
    use hudi_core::file_group::base_file::BaseFile;
    use hudi_core::storage::file_metadata::FileMetadata;
    use std::fs::canonicalize;
    use std::path::Path;
    use std::str::FromStr;
    use url::Url;

    fn int_batch(values: Vec<i32>) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "value",
                DataType::Int32,
                false,
            )])),
            vec![Arc::new(Int32Array::from(values))],
        )
        .unwrap()
    }

    fn int_values(batch: &RecordBatch) -> Vec<i32> {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        (0..values.len()).map(|idx| values.value(idx)).collect()
    }

    fn file_slice_with_meta(
        file_name: &str,
        size: u64,
        num_records: i64,
        byte_size: i64,
    ) -> FileSlice {
        let mut bf = BaseFile::from_str(file_name).unwrap();
        bf.file_metadata = Some(FileMetadata {
            name: file_name.to_string(),
            size,
            byte_size,
            num_records,
        });
        FileSlice::new(bf, String::new())
    }

    #[test]
    fn test_aggregate_partitions_sums_rows_and_bytes() {
        let partitions = [
            vec![
                file_slice_with_meta("fileA-0_0-1-1_20250101000000000.parquet", 100, 10, 200),
                file_slice_with_meta("fileB-0_0-1-1_20250101000000000.parquet", 300, 20, 600),
            ],
            vec![file_slice_with_meta(
                "fileC-0_0-1-1_20250101000000000.parquet",
                500,
                30,
                1000,
            )],
        ];

        let stats = HudiScanExec::aggregate_partitions(
            partitions.iter().map(Vec::as_slice),
            vec![ColumnStatistics::new_unknown(); 2],
        );

        assert_eq!(stats.num_rows, Precision::Inexact(60));
        assert_eq!(stats.total_byte_size, Precision::Inexact(900));
        assert_eq!(stats.column_statistics.len(), 2);
    }

    #[test]
    fn test_aggregate_partitions_returns_absent_when_metadata_missing() {
        let mut bf = BaseFile::from_str("fileA-0_0-1-1_20250101000000000.parquet").unwrap();
        bf.file_metadata = None;
        let slices = [vec![FileSlice::new(bf, String::new())]];

        let stats = HudiScanExec::aggregate_partitions(
            slices.iter().map(Vec::as_slice),
            vec![ColumnStatistics::new_unknown()],
        );

        assert!(matches!(stats.num_rows, Precision::Absent));
        assert!(matches!(stats.total_byte_size, Precision::Absent));
    }

    #[test]
    fn test_aggregate_partitions_byte_size_only_when_records_unknown() {
        // Mirrors the Lance case: file listing reports `size` but
        // FileStatsEstimator has not populated `num_records`.
        let slices = [vec![file_slice_with_meta(
            "fileA-0_0-1-1_20250101000000000.lance",
            500,
            0,
            0,
        )]];

        let stats = HudiScanExec::aggregate_partitions(
            slices.iter().map(Vec::as_slice),
            vec![ColumnStatistics::new_unknown()],
        );

        assert!(matches!(stats.num_rows, Precision::Absent));
        assert_eq!(stats.total_byte_size, Precision::Inexact(500));
    }

    /// Only a string or binary column declared as a view type is cast, and only
    /// under its own name; any other difference passes through as the reader
    /// made it.
    #[test]
    fn cast_batch_to_schema_casts_only_same_named_string_columns_to_views() {
        use arrow_array::{Int32Array, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("name", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["a", "b"])),
            ],
        )
        .unwrap();

        let declared = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8View, true),
        ]));
        let cast = cast_batch_to_schema(batch.clone(), &declared).unwrap();
        assert_eq!(cast.schema(), declared);
        assert_eq!(
            cast.column(1)
                .as_any()
                .downcast_ref::<arrow_array::StringViewArray>()
                .unwrap()
                .value(1),
            "b"
        );

        let misaligned = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("title", DataType::Utf8View, true),
        ]));
        let err = cast_batch_to_schema(batch.clone(), &misaligned)
            .unwrap_err()
            .to_string();
        assert!(err.contains("does not match the declared column"), "{err}");

        let widened = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, true),
        ]));
        let cast = cast_batch_to_schema(batch.clone(), &widened).unwrap();
        assert_eq!(cast.schema().field(0).data_type(), &DataType::Int32);
        assert_eq!(cast.schema().field(1).data_type(), &DataType::Utf8View);

        let no_views = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let untouched = cast_batch_to_schema(batch.clone(), &no_views).unwrap();
        assert_eq!(untouched.schema(), batch.schema());

        let id_as_view = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8View, false),
            Field::new("name", DataType::Utf8View, true),
        ]));
        let cast = cast_batch_to_schema(batch.clone(), &id_as_view).unwrap();
        assert_eq!(cast.schema().field(0).data_type(), &DataType::Int32);
        assert_eq!(cast.schema().field(1).data_type(), &DataType::Utf8View);

        let wider = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8View, true),
            Field::new("extra", DataType::Utf8View, true),
        ]));
        let err = cast_batch_to_schema(batch, &wider).unwrap_err().to_string();
        assert!(
            err.contains("Batch has 2 columns but the declared schema has 3"),
            "{err}"
        );
    }

    /// A meta field the table does not populate is declared non-nullable but
    /// read back with nulls; only its type may change, not its nullability.
    #[test]
    fn cast_batch_to_schema_keeps_the_batch_nullability() {
        use arrow_array::StringArray;
        use arrow_schema::{DataType, Field, Schema};
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "_hoodie_commit_time",
                DataType::Utf8,
                true,
            )])),
            vec![Arc::new(StringArray::from(vec![None::<&str>, Some("1")]))],
        )
        .unwrap();
        let declared = Arc::new(Schema::new(vec![Field::new(
            "_hoodie_commit_time",
            DataType::Utf8View,
            false,
        )]));

        let cast = cast_batch_to_schema(batch, &declared).unwrap();
        assert_eq!(cast.schema().field(0).data_type(), &DataType::Utf8View);
        assert!(cast.schema().field(0).is_nullable());
        assert_eq!(cast.column(0).null_count(), 1);
    }

    #[tokio::test]
    async fn test_limit_batch_stream_truncates_and_stops() {
        let batches = vec![
            Ok(int_batch(vec![1, 2, 3])),
            Ok(int_batch(vec![4, 5, 6])),
            Ok(int_batch(vec![7, 8, 9])),
        ];

        let limited = LimitBatchStream::new(stream::iter(batches), 4)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(limited.len(), 2);
        assert_eq!(int_values(&limited[0]), vec![1, 2, 3]);
        assert_eq!(int_values(&limited[1]), vec![4]);
    }

    #[tokio::test]
    async fn test_metrics_override_is_wired() {
        let base_url =
            Url::from_file_path(canonicalize(Path::new("tests/data/table_props_valid")).unwrap())
                .unwrap();
        let reader = Arc::new(
            FileGroupReader::new_with_options(base_url.as_str(), empty_options())
                .await
                .unwrap(),
        );
        let exec = HudiScanExec::new(
            Arc::new(vec![]),
            reader,
            ReadOptions::new(),
            1,
            1,
            Arc::new(Schema::empty()),
            None,
            None,
        );

        assert!(exec.metrics().is_some());
        assert_eq!(exec.properties.output_partitioning().partition_count(), 1);
        assert_eq!(exec.file_slice_partitions[0], 0..0);
    }

    #[tokio::test]
    async fn test_partition_statistics_uses_only_its_range_of_shared_slices() {
        use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

        let base_path = canonicalize(Path::new("tests/data/table_props_valid")).unwrap();
        let base_url = Url::from_file_path(base_path).unwrap();
        let reader = Arc::new(
            FileGroupReader::new_with_options(base_url.as_str(), empty_options())
                .await
                .unwrap(),
        );
        let file_slices = (1..=5)
            .map(|rows| {
                file_slice_with_meta(
                    &format!("file-{rows}_0-1-1_20250101000000000.parquet"),
                    100,
                    rows,
                    200,
                )
            })
            .collect();
        let exec = HudiScanExec::new(
            Arc::new(file_slices),
            reader,
            ReadOptions::new(),
            2,
            1,
            Arc::new(Schema::empty()),
            None,
            None,
        );
        assert_eq!(exec.properties.output_partitioning().partition_count(), 2);
        let stats = StatisticsContext::new();
        for (partition, expected) in [(Some(0), 6), (Some(1), 9), (None, 15)] {
            let actual = stats
                .compute(&exec, &StatisticsArgs::new().with_partition(partition))
                .unwrap();
            assert_eq!(actual.num_rows, Precision::Inexact(expected));
        }
    }
}
