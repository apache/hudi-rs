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

//! The merge-on-read file group reader, after Java's `HoodieFileGroupReader`.

use crate::Result;
use crate::config::table::BaseFileFormatValue;
use crate::error::CoreError;
use crate::file_group::base_file::hfile::HFileBaseFileReader;
use crate::file_group::base_file::parquet::ParquetBaseFileReader;
use crate::file_group::base_file::reader::{
    BaseFileReadOptions, BaseFileReader, create_base_file_reader,
};
use crate::file_group::reader_v2::buffer::BufferType;
use crate::file_group::reader_v2::buffer::loader::{
    DefaultFileGroupRecordBufferLoader, FileGroupRecordBufferLoader,
};
use crate::file_group::reader_v2::buffer::record_positions::ROW_INDEX_TEMPORARY_COLUMN_NAME;
use crate::file_group::reader_v2::buffered_record_converter::BufferedRecordConverter;
use crate::file_group::reader_v2::input_split::InputSplit;
use crate::file_group::reader_v2::iterator_mode::IteratorMode;
use crate::file_group::reader_v2::merge_iterator::{
    FileGroupMergeStream, StreamStatsHandle, new_stream_stats_handle,
};
use crate::file_group::reader_v2::output_converter::OutputConverter;
use crate::file_group::reader_v2::profiling::profile_once;
use crate::file_group::reader_v2::read_stats::HoodieReadStats;
use crate::file_group::reader_v2::reader_context::ReaderContext;
use crate::file_group::reader_v2::reader_parameters::ReaderParameters;
use crate::file_group::reader_v2::schema_handler::FileGroupReaderSchemaHandler;
use crate::storage::{RowFilterBuilder, RowGroupSelector, Storage};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::{StreamExt, TryStreamExt};
use parquet::file::metadata::ParquetMetaData;
use std::str::FromStr;
use std::sync::Arc;

/// Reads one file group: base file, log scan, merge, then projection to the requested schema.
/// Mirrors Java's `HoodieFileGroupReader`. Single-use.
pub struct HoodieFileGroupReader {
    // ── Context (mirrors Java's HoodieReaderContext<T>) ────────────────
    /// Reader context carrying merge mode, instant range, and config maps.
    reader_context: Arc<ReaderContext>,

    /// Storage for reading base files and log files.
    storage: Arc<Storage>,

    // ── Input ──────────────────────────────────────────────────────────
    /// Describes what to read: base file, log files, partition path.
    input_split: InputSplit,

    // ── Configuration ──────────────────────────────────────────────────
    /// Reader flags: use_record_position, emit_delete, sort_output, etc.
    reader_parameters: ReaderParameters,

    /// The current iterator mode.
    #[expect(
        dead_code,
        reason = "Java's iterator mode picks the record converter; this engine emits engine records only, so nothing branches on it yet"
    )]
    iterator_mode: IteratorMode,

    // ── Schema (mirrors Java's readerContext.getSchemaHandler()) ───────
    /// Holds the `required_schema` the base read projects to, and makes the output converter.
    schema_handler: FileGroupReaderSchemaHandler,

    // ── Strategy ───────────────────────────────────────────────────────
    /// Buffer loader: selects buffer impl + triggers log scan.
    record_buffer_loader: DefaultFileGroupRecordBufferLoader,

    // ── Mutable state (populated during read) ──────────────────────────
    /// Projects merged records to the requested schema; taken when the stream is built.
    output_converter: Option<Box<dyn OutputConverter>>,

    /// Read statistics accumulator.
    read_stats: HoodieReadStats,

    /// Merge timings and counts the stream collects; [`Self::read`] copies them to `read_stats`.
    stream_stats: StreamStatsHandle,

    /// Valid block instants from log scanning.
    valid_block_instants: Vec<String>,

    /// Merge columns left unread from the base file: null, or an empty string from
    /// [`stand_in_columns`] where the column cannot be null. Set after the log scan.
    skip_base_columns: Vec<String>,

    /// Footer fetched alongside the log scan; when `None`, the open fetches it.
    prefetched_base_footer: Option<BaseFooter>,
    /// Rows per base batch: `MERGE_CHUNK_ROWS`, or the caller's batch size for a skip-merge read
    /// with log files, or the larger of the two for the vectorized merge by position.
    base_batch_rows: usize,

    /// Converter for engine records to `BufferedRecord`.
    /// Mirrors Java's `BufferedRecordConverter<T> bufferedRecordConverter`.
    buffered_record_converter: Option<Box<dyn BufferedRecordConverter>>,
}

/// A parquet base file's footer and size, with the first row group's chunks if fetched too.
type BaseFooter = (
    Arc<ParquetMetaData>,
    u64,
    Option<crate::file_group::base_file::parquet::SeededRowGroup>,
);

/// Rows per base batch, and so per merged chunk. It bounds how long one poll of the stream runs,
/// since merging a chunk is synchronous; measure with a spilled merge map before raising it.
const MERGE_CHUNK_ROWS: usize = 1024;

/// Read options with the reader's batch size, what is pushed down and, for a merge by position,
/// the row-position column.
fn base_read_options(
    row_filter: Option<RowFilterBuilder>,
    row_group_selector: Option<RowGroupSelector>,
    key_predicate: Option<crate::file_group::base_file::reader::KeyPredicate>,
    use_record_position: bool,
) -> BaseFileReadOptions {
    let mut options = BaseFileReadOptions::new();
    options = options.with_batch_size(MERGE_CHUNK_ROWS);
    if let Some(row_filter) = row_filter {
        options = options.with_row_filter(row_filter);
    }
    if let Some(row_group_selector) = row_group_selector {
        options = options.with_row_group_selector(row_group_selector);
    }
    if let Some(key_predicate) = key_predicate {
        options = options.with_key_predicate(key_predicate);
    }
    if use_record_position {
        options = options.with_row_index_column(ROW_INDEX_TEMPORARY_COLUMN_NAME);
    }
    options
}

/// A base file's batches with their schema, which the merge needs before the first batch.
struct BaseSource {
    schema: SchemaRef,
    batches: crate::file_group::reader_v2::merge_iterator::BaseBatchStream,
}

impl BaseSource {
    /// A base file that contributes nothing: no base file at all, or one the
    /// instant range excludes.
    fn empty(schema: SchemaRef) -> Self {
        Self {
            schema,
            batches: futures::stream::empty().boxed(),
        }
    }
}

/// Whether an unread merge column can be filled: nulls if nullable, empty strings if a string.
fn can_stand_in(field: &arrow_schema::Field) -> bool {
    field.is_nullable()
        || matches!(
            field.data_type(),
            arrow_schema::DataType::Utf8 | arrow_schema::DataType::LargeUtf8
        )
}

/// `batch` in `schema`, with empty strings in each `skipped` column that cannot be null.
fn stand_in_columns(
    batch: &arrow_array::RecordBatch,
    schema: &SchemaRef,
    skipped: &[String],
) -> Result<arrow_array::RecordBatch> {
    let rows = batch.num_rows();
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| -> arrow_array::ArrayRef {
            if !skipped.iter().any(|c| c == f.name()) || f.is_nullable() {
                return batch.column(i).clone();
            }
            match f.data_type() {
                arrow_schema::DataType::LargeUtf8 => Arc::new(arrow_array::LargeStringArray::new(
                    arrow_buffer::OffsetBuffer::new_zeroed(rows),
                    arrow_buffer::Buffer::from_vec(Vec::<u8>::new()),
                    None,
                )),
                _ => Arc::new(arrow_array::StringArray::new(
                    arrow_buffer::OffsetBuffer::new_zeroed(rows),
                    arrow_buffer::Buffer::from_vec(Vec::<u8>::new()),
                    None,
                )),
            }
        })
        .collect();
    arrow_array::RecordBatch::try_new(schema.clone(), columns)
        .map_err(|e| CoreError::ReadFileSliceError(format!("base column stand-in failed: {e}")))
}

/// `schema` without the internal row-position column, which must never reach a caller.
fn without_row_index(schema: SchemaRef) -> SchemaRef {
    if schema
        .column_with_name(ROW_INDEX_TEMPORARY_COLUMN_NAME)
        .is_none()
    {
        return schema;
    }
    Arc::new(arrow_schema::Schema::new(
        schema
            .fields()
            .iter()
            .filter(|f| f.name() != ROW_INDEX_TEMPORARY_COLUMN_NAME)
            .cloned()
            .collect::<Vec<_>>(),
    ))
}

impl HoodieFileGroupReader {
    pub(super) fn projects_variant_before_merge(&self) -> bool {
        self.schema_handler.variant_projection.is_some()
    }

    /// Create a reader and compute its required schema. `data_schema` is the full table schema;
    /// a `requested_schema` of `None` means all columns.
    pub fn new(
        reader_context: Arc<ReaderContext>,
        storage: Arc<Storage>,
        input_split: InputSplit,
        reader_parameters: ReaderParameters,
        data_schema: Option<SchemaRef>,
        requested_schema: Option<SchemaRef>,
    ) -> Result<Self> {
        log::debug!(
            "HoodieFileGroupReader::new partition={} base_file={} log_files={} \
             ordering_fields={:?} latest_commit_time={} record_key_field={}",
            input_split.partition_path,
            input_split.base_file_path.as_deref().unwrap_or("<none>"),
            input_split.log_file_paths.len(),
            reader_context.ordering_field_names(),
            reader_context.latest_commit_time,
            reader_context.record_key_field(),
        );
        for (i, lf) in input_split.log_file_paths.iter().enumerate() {
            log::debug!("  log_file[{i}]: {lf}");
        }

        // Schemas passed in replace the handler on `reader_context`; otherwise that one is used.
        let mut schema_handler = if data_schema.is_some() || requested_schema.is_some() {
            let mut handler = FileGroupReaderSchemaHandler::new();
            let projection = &reader_context.schema_handler.variant_projection;
            let merge_schema = |schema: SchemaRef| -> Result<SchemaRef> {
                match projection {
                    Some(p) => {
                        let index = schema.index_of(&p.column)?;
                        schema
                            .field(index)
                            .try_extension_type::<parquet::variant::VariantType>()?;
                        Ok(p.scalar_schema(&schema, index))
                    }
                    None => Ok(schema),
                }
            };
            if let Some(ds) = data_schema {
                handler = handler
                    .with_table_schema(ds.clone())
                    .with_data_schema(merge_schema(ds)?);
            }
            if let Some(rs) = requested_schema {
                handler = handler.with_requested_schema(merge_schema(rs)?);
            }
            handler.variant_projection = projection.clone();
            handler
        } else {
            reader_context.schema_handler.clone()
        };

        // Only a range bounded below needs `_hoodie_commit_time`: the caller narrows rows by it
        // after the merge.
        let has_instant_range = reader_context
            .instant_range
            .as_ref()
            .is_some_and(crate::timeline::selector::InstantRange::is_bounded_below);

        // All record key fields, so that a composite virtual key is read in full.
        let needs_merge = input_split.has_log_files() && !reader_context.skips_merge();
        schema_handler.prepare_required_schema(
            needs_merge,
            &reader_context.record_key_fields(),
            reader_context.ordering_field_names(),
            &reader_context.table_config,
            has_instant_range,
            &reader_context.merge_mode,
        )?;

        // Schema-on-read evolution is not implemented, so a table that enables it is refused.
        if reader_context
            .table_config
            .get("hoodie.schema.on.read.enable")
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false)
        {
            return Err(CoreError::Unsupported(format!(
                "schema-on-read (InternalSchema) is not supported in hudi-rs. \
                 Table at '{}' has hoodie.schema.on.read.enable=true, which requires \
                 InternalSchema-based evolution (column renames / type changes) that \
                 hudi-rs does not implement; only schema-on-write backward-compatible \
                 evolution is supported.",
                reader_context.table_path,
            )));
        }

        // Java reorders meta and data columns for a bootstrap merge, which is not implemented.
        if reader_context.needs_bootstrap_merge {
            return Err(CoreError::Unsupported(format!(
                "Bootstrap merge is not yet supported in hudi-rs. \
                 Table at '{}' has bootstrap base files that require \
                 meta/data column reordering.",
                reader_context.table_path,
            )));
        }

        let output_converter = schema_handler.get_output_converter();

        // The reader context is shared, so the prepared schema handler goes onto a new copy of it.
        let reader_context = {
            let mut updated = (*reader_context).clone();
            if needs_merge && let Some(schema) = &schema_handler.table_schema {
                updated.record_context.bind_ordering_units(schema);
            }
            updated.schema_handler = schema_handler.clone();
            Arc::new(updated)
        };

        Ok(Self {
            reader_context,
            storage,
            input_split,
            reader_parameters,
            iterator_mode: IteratorMode::EngineRecord,
            schema_handler,
            record_buffer_loader: DefaultFileGroupRecordBufferLoader::new(),
            output_converter,
            read_stats: HoodieReadStats::default(),
            stream_stats: new_stream_stats_handle(),
            valid_block_instants: Vec::new(),
            skip_base_columns: Vec::new(),
            prefetched_base_footer: None,
            base_batch_rows: MERGE_CHUNK_ROWS,
            buffered_record_converter: None,
        })
    }

    /// Builder for the tests, which drive the engine without `adapter`.
    #[cfg(test)]
    pub fn builder() -> HoodieFileGroupReaderBuilder {
        HoodieFileGroupReaderBuilder::default()
    }

    // Main read API

    /// The reader for this slice's base file format.
    fn base_file_reader(&self) -> Result<std::sync::Arc<dyn BaseFileReader>> {
        // An unset format means the caller did not say; parquet is the default.
        let format = if self.reader_context.base_file_format.is_empty() {
            BaseFileFormatValue::Parquet
        } else {
            BaseFileFormatValue::from_str(&self.reader_context.base_file_format)?
        };
        if matches!(format, BaseFileFormatValue::HFile) {
            return Ok(std::sync::Arc::new(HFileBaseFileReader::new(
                self.storage.clone(),
            )));
        }
        if matches!(format, BaseFileFormatValue::Parquet) {
            return Ok(std::sync::Arc::new(self.parquet_base_file_reader()));
        }
        Ok(create_base_file_reader(&self.storage, &format)?)
    }

    /// The parquet base-file reader, with the page selector when the read has one.
    fn parquet_base_file_reader(&self) -> ParquetBaseFileReader {
        let reader = ParquetBaseFileReader::new(self.storage.clone());
        match &self.reader_context.page_selector {
            Some(selector) => reader.with_page_selector(selector.clone()),
            None => reader,
        }
    }

    /// Stream the merged output, one chunk per base batch, merging only when polled.
    /// Single-use: the output converter and the record buffer move into the stream.
    pub(crate) async fn open_stream(
        &mut self,
    ) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>> {
        if self.reader_context.skips_merge() && self.input_split.has_log_files() {
            return self.open_unmerged().await;
        }
        // Stage timing (perf harness): opening the base file. Only the open —
        // the per-row-group decode is paid lazily, inside the merge.
        let base = if self.input_split.has_log_files() {
            None
        } else {
            Some(profile_once!(
                self.read_stats.base_read_us,
                self.base_file_source().await
            )?)
        };
        Ok(self.init_record_iterators(base).await?.into_stream())
    }

    /// The merged output as one batch, with the same rows as [`Self::open_stream`]. Single-use.
    pub async fn read(&mut self) -> Result<RecordBatch> {
        if self.reader_context.skips_merge() && self.input_split.has_log_files() {
            let schema = self
                .output_converter
                .as_ref()
                .map(|c| c.target_schema())
                .or_else(|| self.schema_handler.required_schema.clone());
            let batches: Vec<_> = self.open_unmerged().await?.try_collect().await?;
            let schema = schema
                .or_else(|| batches.first().map(RecordBatch::schema))
                .unwrap_or_else(|| Arc::new(arrow_schema::Schema::empty()));
            return Ok(arrow::compute::concat_batches(&schema, &batches)?);
        }
        // Times only the open: the decode runs while the stream is driven.
        let base = if self.input_split.has_log_files() {
            None
        } else {
            Some(profile_once!(
                self.read_stats.base_read_us,
                self.base_file_source().await
            )?)
        };
        let batch = self
            .init_record_iterators(base)
            .await?
            .collect_into_one_batch()
            .await?;
        // The stream is exhausted, so its merge statistics are complete.
        self.drain_stream_stats();
        Ok(batch)
    }

    async fn open_unmerged(
        &mut self,
    ) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>> {
        self.base_batch_rows = self.caller_batch_rows();
        let base = self.base_file_source().await?;
        let converter = self.output_converter.take();
        let required = self.schema_handler.required_schema.clone();
        let range = self.reader_context.log_instant_range.clone().or_else(|| {
            self.reader_context
                .instant_range
                .clone()
                .filter(crate::timeline::selector::InstantRange::is_bounded_below)
        });
        let base = base.batches.map(move |item| {
            let batch = item?;
            if let Some(range) = &range
                && batch
                    .column_by_name(crate::metadata::meta_field::MetaField::CommitTime.as_ref())
                    .is_some()
            {
                let mask = crate::file_group::reader::commit_time_membership_mask(range, &batch)?;
                return Ok(arrow_select::filter::filter_record_batch(&batch, &mask)?);
            }
            Ok(batch)
        });
        let context = self.reader_context.clone();
        let storage = self.storage.clone();
        let paths = self.input_split.log_file_paths.clone();
        let logs = futures::stream::once(async move {
            DefaultFileGroupRecordBufferLoader::load_unmerged_logs(&context, storage, paths).await
        })
        .try_flatten();
        Ok(base
            .chain(logs)
            .map(move |item| {
                let mut batch = item?;
                if let Some(schema) = &required {
                    batch =
                        crate::schema::batch_evolution::project_batch_to_schema(&batch, schema)?;
                }
                match &converter {
                    Some(converter) => converter.apply(batch),
                    None => Ok(batch),
                }
            })
            .boxed())
    }

    /// Copy the accumulated streaming stage-stats into [`Self::read_stats`].
    /// Called by [`Self::read`] after the iterator is exhausted.
    fn drain_stream_stats(&mut self) {
        let s = self
            .stream_stats
            .lock()
            .expect("stream_stats mutex poisoned");
        self.read_stats.final_merge_us = s.final_merge_us;
        self.read_stats.output_build_us = s.output_build_us;
        self.read_stats.merge_map_peak_entries = s.merge_map_peak_entries;
        self.read_stats.num_inserts = s.num_inserts;
        self.read_stats.num_updates = s.num_updates;
        self.read_stats.num_deletes = s.num_deletes;
    }

    /// Fetch the base file's footer while the logs are scanned; `None` when there is nothing to
    /// fetch. A failed fetch also yields `None`, and the open then reports the error.
    fn base_footer_prefetch(
        &self,
    ) -> Option<futures::future::BoxFuture<'static, Option<BaseFooter>>> {
        let path = self.input_split.base_file_path.clone()?;
        if !crate::file_group::reader_v2::buffer::loader::base_file_is_parquet(
            &self.reader_context.base_file_format,
        ) || !self.base_file_in_range().unwrap_or(false)
        {
            return None;
        }
        // With the read's page selector, so the page index comes with the
        // footer, off the critical path like the footer itself.
        let reader = self.parquet_base_file_reader();
        let size = self.input_split.base_file_size;
        // Seed the first row group's columns only when nothing is pushed down: pruning or a row
        // filter could leave the seeded bytes unused.
        let seed_columns: Vec<String> = if self.base_read_pushdown_is_safe()
            && (self.reader_context.row_group_selector.is_some()
                || self.reader_context.row_filter_builder.is_some())
        {
            Vec::new()
        } else {
            let schema = if self.use_record_position() {
                &self.schema_handler.requested_schema
            } else {
                &self.schema_handler.required_schema
            };
            schema
                .as_ref()
                .map(|schema| schema.fields().iter().map(|f| f.name().clone()).collect())
                .unwrap_or_default()
        };
        let prefetch = async move {
            let (footer, size) = reader
                .fetch_metadata(&path, size)
                .await
                .inspect_err(|e| log::debug!("prefetching the footer of '{path}' failed: {e}"))
                .ok()?;
            let seed = if seed_columns.is_empty() {
                None
            } else {
                reader
                    .seed_row_group(&path, size, &footer, &seed_columns)
                    .await
            };
            Some((footer, size, seed))
        };
        // Spawned where possible: joined on one task, the scan's decoding would hold it up.
        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                let task = crate::util::concurrency::AbortOnDrop(handle.spawn(prefetch));
                Some(Box::pin(async move { task.await.ok().flatten() }))
            }
            _ => Some(Box::pin(prefetch)),
        }
    }

    /// The batch size the caller asked for, or `MERGE_CHUNK_ROWS` when it set
    /// none (or an unusable one).
    fn caller_batch_rows(&self) -> usize {
        self.reader_context
            .hoodie_reader_config
            .get(crate::config::read::HudiReadConfig::StreamBatchSize.as_ref())
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(MERGE_CHUNK_ROWS)
    }

    /// Whether the base file is opened after the log scan, so that the scan can say which base
    /// columns the merge does not need.
    fn defers_base_open(&self) -> bool {
        self.input_split.has_log_files()
            && self.input_split.base_file_path.is_some()
            && self.schema_handler.required_schema.is_some()
    }

    async fn init_record_iterators(
        &mut self,
        base: Option<BaseSource>,
    ) -> Result<FileGroupMergeStream> {
        log::debug!(
            "[HoodieFileGroupReader] initRecordIterators: partition={} base_file={} log_files={}",
            self.input_split.partition_path,
            self.input_split
                .base_file_path
                .as_deref()
                .unwrap_or("<none>"),
            self.input_split.log_file_paths.len(),
        );

        // The post-projection output schema is the same regardless of
        // CoW vs MOR — it is the schema every emitted chunk carries.
        let output_converter = self.output_converter.take();
        let post_projection_schema = output_converter.as_ref().map(|c| c.target_schema());

        // Step 2: If no records to merge (no log files), build an Eager
        // iterator that yields the base file batches directly.
        if self.input_split.is_base_only() {
            log::debug!("[HoodieFileGroupReader] no log files → Eager iterator");
            let base = match base {
                Some(base) => base,
                None => self.base_file_source().await?,
            };
            let BaseSource {
                schema: base_source_schema,
                batches: base_source,
            } = base;

            // The schema travels with the source, so no row group is decoded to learn it.
            let merge_schema: SchemaRef = if let Some(rs) = &self.schema_handler.required_schema {
                rs.clone()
            } else {
                base_source_schema.clone()
            };

            let output_schema = post_projection_schema.unwrap_or(merge_schema);
            return Ok(FileGroupMergeStream::new_eager(
                base_source,
                output_schema,
                output_converter,
                self.stream_stats.clone(),
            ));
        }

        // Step 3: MOR path — load record buffer (scan log files + create buffer).
        // Mirrors Java: this.recordBuffer = recordBufferLoader.getRecordBuffer(...).getLeft();
        log::debug!(
            "[HoodieFileGroupReader] scanning {} log file(s) with latest_commit_time={}",
            self.input_split.log_file_paths.len(),
            self.reader_context.latest_commit_time,
        );
        // Without a merge schema the base file is opened alongside the scan; otherwise only its
        // footer is fetched alongside it.
        debug_assert!(base.is_none());
        let opens_with_scan = !self.defers_base_open();
        let (footer, prefetched) = if opens_with_scan {
            (None, self.prefetched_base_footer.take())
        } else {
            (self.base_footer_prefetch(), None)
        };
        let mut read_stats = std::mem::take(&mut self.read_stats);
        let scan = self.record_buffer_loader.get_record_buffer(
            self.reader_context.clone(),
            self.storage.clone(),
            &self.input_split,
            &self.reader_parameters,
            &mut read_stats,
        );
        // The first failure drops the other branch's reads.
        let joined = if opens_with_scan {
            let open = async {
                let start = std::time::Instant::now();
                let opened = self.open_base_source(prefetched).await?;
                Ok((opened, start.elapsed().as_micros() as u64))
            };
            futures::try_join!(scan, open).map(|(scanned, opened)| (scanned, None, Some(opened)))
        } else if let Some(footer) = footer {
            // A failed scan returns at once, dropping (and so aborting) the
            // prefetch, whose bytes the read can no longer use.
            futures::try_join!(scan, futures::FutureExt::map(footer, Ok::<_, CoreError>))
                .map(|(scanned, footer)| (scanned, footer, None))
        } else {
            scan.await.map(|scanned| (scanned, None, None))
        };
        self.read_stats = read_stats;
        let (load_result, footer, opened) = joined?;
        let opened = opened.map(|(opened, open_us)| {
            self.read_stats.base_read_us = open_us;
            opened
        });
        self.prefetched_base_footer = footer;

        let mut record_buffer = load_result.record_buffer;
        self.valid_block_instants = load_result.valid_block_instants;

        // Skip a base column only if neither the merge nor the output needs it and no filter is
        // pushed, since a filter may read any merge column.
        let base = match opened {
            Some(base) => base,
            None => {
                let merge_schema =
                    self.schema_handler.required_schema.clone().ok_or_else(|| {
                        CoreError::ReadFileSliceError(
                            "internal: a deferred base open needs the merge schema".to_string(),
                        )
                    })?;
                let unneeded = record_buffer.base_columns_unneeded(&merge_schema)?;
                if record_buffer.merges_base_by_position(&merge_schema)? {
                    self.base_batch_rows = self.caller_batch_rows().max(MERGE_CHUNK_ROWS);
                }
                let unfiltered = self.reader_context.row_filter_builder.is_none()
                    && self.reader_context.row_group_selector.is_none()
                    && self.reader_context.key_predicate.is_none();
                self.skip_base_columns = match &post_projection_schema {
                    Some(output) if unfiltered => unneeded
                        .into_iter()
                        .filter(|c| {
                            !output
                                .fields()
                                .iter()
                                .any(|f| f.name().eq_ignore_ascii_case(c))
                        })
                        .filter(|c| merge_schema.field_with_name(c).is_ok_and(can_stand_in))
                        .collect(),
                    _ => Vec::new(),
                };
                self.read_stats.base_columns_skipped = self.skip_base_columns.len() as u64;
                profile_once!(self.read_stats.base_read_us, self.base_file_source().await)?
            }
        };
        let BaseSource {
            schema: base_source_schema,
            batches: base_source,
        } = base;
        log::debug!(
            "[HoodieFileGroupReader] base file source: schema_cols={} skipped={:?}",
            base_source_schema.fields().len(),
            self.skip_base_columns,
        );

        // Reported after the scan, which can turn a merge by position into a merge by key.
        crate::file_group::reader_v2::gaps::report_for_read(
            &self.reader_context,
            &self.reader_parameters,
            self.use_record_position(),
            record_buffer.get_buffer_type() == BufferType::PositionBasedMerge,
        );

        log::debug!(
            "[HoodieFileGroupReader] log scan complete: buffer_size={} valid_instants={:?} \
             stats: log_blocks={} log_records={} corrupt={} rollbacks={}",
            record_buffer.size(),
            self.valid_block_instants,
            self.read_stats.total_log_blocks,
            self.read_stats.total_log_records,
            self.read_stats.total_corrupt_log_blocks,
            self.read_stats.total_rollback_blocks,
        );

        // Step 4: Determine merge_schema. The base source's schema travels
        // with it, so this needs no row-group decode.
        let merge_schema: SchemaRef = if let Some(rs) = &self.schema_handler.required_schema {
            rs.clone()
        } else if self.input_split.base_file_path.is_some() {
            // The row-position column is the reader's own and never an output column.
            without_row_index(base_source_schema.clone())
        } else {
            // Log-only file group: take the schema of any record that is not a delete.
            let mut schema = None;
            for r in record_buffer.get_log_records().values() {
                if let Some(batch) = r.get_record() {
                    schema = Some(batch.schema());
                    break;
                }
            }
            schema.ok_or_else(|| {
                CoreError::ReadFileSliceError("No schema available for merge output".to_string())
            })?
        };

        let output_schema = post_projection_schema.unwrap_or_else(|| merge_schema.clone());

        // The stream owns the buffer and the base source from here on.
        log::debug!("[HoodieFileGroupReader] returning Buffered iterator");

        // Final once the logs are scanned, so it is recorded before the first chunk.
        self.stream_stats
            .lock()
            .expect("stream_stats mutex poisoned")
            .merge_map_peak_entries = record_buffer.merge_map_peak_entries();

        Ok(FileGroupMergeStream::new_buffered(
            record_buffer,
            base_source,
            merge_schema,
            output_schema,
            output_converter,
            self.stream_stats.clone(),
        ))
    }

    /// Whether a predicate may be pushed into the base read: only when no log merge can change its
    /// outcome. Reads the split's own log files, never the flag on [`ReaderContext`].
    fn base_read_pushdown_is_safe(&self) -> bool {
        !self.input_split.has_log_files() || self.reader_context.mor_pk_safe
    }

    /// Whether base and log records are merged by base-file row position. Must agree with the
    /// loader's choice of buffer, or the buffer finds no row-position column.
    fn use_record_position(&self) -> bool {
        if !self.reader_parameters.use_record_position || self.reader_parameters.emit_delete {
            return false;
        }
        if !self.input_split.has_log_files() || self.input_split.base_file_path.is_none() {
            return false;
        }
        // Without the base file's commit time, the positions in a log block cannot be checked.
        if self.input_split.base_file_commit_time.is_none() {
            return false;
        }
        if self.reader_context.skips_merge() {
            return false;
        }
        // Only the parquet reader can produce the row-position column.
        crate::file_group::reader_v2::buffer::loader::base_file_is_parquet(
            &self.reader_context.base_file_format,
        )
    }

    /// Open the base file as a stream of batches. The stream is empty when there is no base file
    /// or when the instant range excludes it.
    async fn base_file_source(&mut self) -> Result<BaseSource> {
        let prefetched = self.prefetched_base_footer.take();
        self.open_base_source(prefetched).await
    }

    /// [`Self::base_file_source`] with the footer prefetch, if any, already
    /// taken, so the open can run while the log scan holds the read stats.
    async fn open_base_source(&self, prefetched: Option<BaseFooter>) -> Result<BaseSource> {
        let Some(path) = self.input_split.base_file_path.clone() else {
            // No base file: report the required schema when there is one.
            let schema = self
                .schema_handler
                .required_schema
                .clone()
                .unwrap_or_else(|| Arc::new(arrow_schema::Schema::empty()));
            return Ok(BaseSource::empty(schema));
        };

        if self.buffered_record_converter.is_none() {
            log::debug!(
                "[HoodieFileGroupReader] base_file_source: no bufferedRecordConverter set \
                 (batch-level read does not require per-record conversion)"
            );
        }

        // One verdict for both the row filter and the row-group selector, so that an edit cannot
        // change it for only one of them.
        let pushdown_is_safe = self.base_read_pushdown_is_safe();
        let mut row_filter = if pushdown_is_safe {
            self.reader_context.row_filter_builder.clone()
        } else {
            if self.reader_context.row_filter_builder.is_some() {
                log::debug!(
                    "merging read with a non-PK predicate — skipping parquet \
                     RowFilter pushdown for base file '{path}' \
                     (post-merge filter still runs)"
                );
            }
            None
        };
        let mut row_group_selector = if pushdown_is_safe {
            self.reader_context.row_group_selector.clone()
        } else {
            // Counted, so that a refused selector can be told from one that was never installed.
            if self.reader_context.row_group_selector.is_some() {
                self.storage.read_volume().record_selector_suppressed();
                log::debug!(
                    "merging read with a non-PK predicate — skipping row-group \
                     pruning for base file '{path}' (post-merge filter still runs)"
                );
            }
            None
        };

        // Needs no gate: a merge is per key, so leaving out other keys cannot change its result.
        let key_predicate = self.reader_context.key_predicate.clone();

        // The row-position column goes into the base source's schema only, never into the
        // required schema; the position buffer drops it.
        let use_position = self.use_record_position();

        // Without a projection the file is read whole, and the schema and instant range are
        // settled afterwards.
        let Some(required_schema) = self.schema_handler.required_schema.clone() else {
            let mut options = base_read_options(
                row_filter.clone(),
                row_group_selector.clone(),
                key_predicate.clone(),
                use_position,
            );
            if let Some(size) = self.input_split.base_file_size {
                options = options.with_known_file_size(size);
            }
            let batch = self
                .base_file_reader()?
                .read_data(&path, options)
                .await
                .map_err(|e| {
                    CoreError::ReadFileSliceError(format!(
                        "Failed to read base file '{path}': {e:?}"
                    ))
                })?;
            let schema = batch.schema();
            if !self.base_file_in_range()? {
                return Ok(BaseSource::empty(schema));
            }
            return Ok(BaseSource {
                schema: schema.clone(),
                batches: futures::stream::once(async move { Ok(batch) }).boxed(),
            });
        };

        let base_read_schema: SchemaRef = if use_position {
            let mut fields: Vec<arrow_schema::FieldRef> =
                required_schema.fields().iter().cloned().collect();
            fields.push(Arc::new(arrow_schema::Field::new(
                ROW_INDEX_TEMPORARY_COLUMN_NAME,
                arrow_schema::DataType::Int64,
                false,
            )));
            Arc::new(arrow_schema::Schema::new(fields))
        } else {
            required_schema.clone()
        };

        // Decided from the file's commit instant alone, before the file is opened.
        if !self.base_file_in_range()? {
            return Ok(BaseSource::empty(base_read_schema));
        }

        // `choose` runs inside the open, so one footer fetch serves the schema and the stream.
        let table_side = self
            .schema_handler
            .table_schema
            .clone()
            .unwrap_or_else(|| required_schema.clone());
        let repair_risk_columns = self.reader_context.repair_risk_columns.clone();
        let skip_columns = self.skip_base_columns.clone();
        let batch_rows = self.base_batch_rows;
        let volume = self.storage.read_volume();
        let choose_path = path.clone();
        // The open speaks storage errors; a schema decision that fails here is
        // kept whole and returned as itself once the open gives up.
        let choose_error: Arc<std::sync::Mutex<Option<CoreError>>> = Arc::default();
        let choose_error_slot = choose_error.clone();
        let fail = move |e: CoreError| {
            let message = e.to_string();
            *choose_error_slot.lock().unwrap_or_else(|p| p.into_inner()) = Some(e);
            crate::storage::error::StorageError::InvalidColumn(message)
        };
        let choose =
            move |schemas: &crate::file_group::base_file::reader::FooterSchemas|
                  -> crate::storage::error::Result<BaseFileReadOptions> {
                // The file's own schema, without the Arrow schema a writer may have embedded.
                let file_schema = &schemas.file;
                // Read the required columns that the file has, under the file's names and types;
                // `project_batch_to_schema` then evolves each batch to the required schema.
                let mut present: Vec<arrow_schema::FieldRef> =
                    Vec::with_capacity(required_schema.fields().len());
                for rf in required_schema.fields() {
                    // Left unread; `stand_in_columns` fills it after evolution.
                    if skip_columns.iter().any(|c| c == rf.name()) {
                        continue;
                    }
                    let idx = crate::schema::batch_evolution::index_of_ci(file_schema, rf.name())
                        .map_err(&fail)?;
                    if let Some(idx) = idx {
                        present.push(file_schema.fields()[idx].clone());
                    }
                }
                log::debug!(
                    "[base-file-evolution] path={} file_cols={} required_cols={} intersect_cols={}",
                    choose_path,
                    file_schema.fields().len(),
                    required_schema.fields().len(),
                    present.len()
                );

                // A pushed predicate sees physical values, wrong where the file labels millis as
                // micros. Checked against the table schema: a filter column may be unprojected.
                let repair_conflict = if pushdown_is_safe && !repair_risk_columns.is_empty() {
                    crate::schema::batch_evolution::reinterpreted_columns(
                        file_schema,
                        &table_side,
                        &repair_risk_columns,
                    )
                    .map_err(&fail)?
                } else {
                    Vec::new()
                };

                // Withdraw both together: either one would drop rows that match.
                if !repair_conflict.is_empty() {
                    // Counted for every withdrawal; `row_group_selector_suppressed`
                    // can only speak for a selector the caller actually installed.
                    volume.record_pushdown_suppressed_by_repair();
                    if row_group_selector.is_some() {
                        volume.record_selector_suppressed();
                    }
                    log::debug!(
                        "base file '{choose_path}' needs a value-reinterpreting logical-type \
                     repair on {repair_conflict:?} — skipping parquet RowFilter \
                     pushdown and row-group pruning (post-merge filter still runs)"
                    );
                    row_filter = None;
                    row_group_selector = None;
                }

                Ok(
                    base_read_options(row_filter, row_group_selector, key_predicate, use_position)
                        .with_batch_size(batch_rows)
                        .with_projection(present.iter().map(|f| f.name())),
                )
            };

        // Open the base file as a stream. The whole file never lives in memory;
        // one batch does.
        let mut open_options = BaseFileReadOptions::new();
        if use_position {
            open_options = open_options.with_row_index_column(ROW_INDEX_TEMPORARY_COLUMN_NAME);
        }
        if let Some(size) = self.input_split.base_file_size {
            open_options = open_options.with_known_file_size(size);
        }
        let opened = match prefetched {
            // Only a parquet base file is prefetched, and the prefetch has learned its size.
            Some((footer, size, seed)) => {
                self.parquet_base_file_reader()
                    .read_stream_with_footer(
                        &path,
                        open_options.with_known_file_size(size),
                        Box::new(choose),
                        footer,
                        seed,
                    )
                    .await
            }
            None => {
                self.base_file_reader()?
                    .read_stream_with_schema(&path, open_options, Box::new(choose))
                    .await
            }
        };
        let base_stream = opened.map_err(|e| {
            match choose_error
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take()
            {
                Some(schema_error) => schema_error,
                None => CoreError::ReadFileSliceError(format!(
                    "Failed to open base file stream '{path}': {e:?}"
                )),
            }
        })?;

        // A column left unread is evolved as nullable, then replaced by a
        // stand-in that satisfies its real nullability (see `stand_in_columns`).
        let skipped = self.skip_base_columns.clone();
        let evolve_to = if skipped.is_empty() {
            base_read_schema.clone()
        } else {
            Arc::new(arrow_schema::Schema::new_with_metadata(
                base_read_schema
                    .fields()
                    .iter()
                    .map(|f| {
                        if skipped.iter().any(|c| c == f.name()) {
                            Arc::new(f.as_ref().clone().with_nullable(true))
                        } else {
                            f.clone()
                        }
                    })
                    .collect::<Vec<_>>(),
                base_read_schema.metadata().clone(),
            ))
        };
        let read_schema = base_read_schema.clone();
        let rebuilds_variant = self.input_split.has_log_files() && evolve_to.fields().iter().any(|target| {
            target.has_valid_extension_type::<parquet::variant::VariantType>()
                && base_stream.schema().field_with_name(target.name()).is_ok_and(|source|
                    matches!(source.data_type(), arrow_schema::DataType::Struct(fields) if fields.find("typed_value").is_some()))
        });
        let scalar = self.schema_handler.variant_projection.clone();
        let parallel_evolution = rebuilds_variant || scalar.is_some();
        let evolve = move |batch: RecordBatch| {
            let batch = match &scalar {
                Some(projection) => projection.project_batch(&batch)?,
                None => batch,
            };
            let batch =
                crate::schema::batch_evolution::project_batch_to_schema(&batch, &evolve_to)?;
            if skipped.is_empty() {
                Ok(batch)
            } else {
                stand_in_columns(&batch, &read_schema, &skipped)
            }
        };
        let batches = if parallel_evolution {
            crate::util::concurrency::map_batches_ordered(
                base_stream
                    .into_stream()
                    .map(|batch| batch.map_err(Into::into))
                    .boxed(),
                evolve,
            )
        } else {
            base_stream
                .into_stream()
                .map(move |batch| evolve(batch?))
                .boxed()
        };

        Ok(BaseSource {
            schema: base_read_schema,
            batches,
        })
    }

    /// Whether the base file's commit instant is inside the read's range. Decided for the whole
    /// file, since a virtual-key table stores no commit time per row.
    fn base_file_in_range(&self) -> Result<bool> {
        let Some(instant_range) = &self.reader_context.instant_range else {
            return Ok(true);
        };

        // Not for the metadata table, as in `HoodieReaderContext#applyInstantRangeFilter`.
        if crate::util::path::is_metadata_table_path(&self.reader_context.table_path) {
            return Ok(true);
        }

        // Fall back to the commit time in the file name when the split does not carry it.
        let file_commit_time = self.input_split.base_file_commit_time.clone().or_else(|| {
            self.input_split
                .base_file_path
                .as_deref()
                .and_then(Self::base_commit_time_from_path)
        });

        let timezone = self.reader_context.timezone();
        let keep = Self::base_file_in_instant_range(
            file_commit_time.as_deref(),
            instant_range,
            &timezone,
        )?;
        if !keep {
            log::debug!(
                "[HoodieFileGroupReader] base file commit {file_commit_time:?} outside the \
                 instant range — excluding the whole base file"
            );
        }
        Ok(keep)
    }

    /// The commit instant in a base file's name, `<fileId>_<writeToken>_<commit>.<ext>`.
    fn base_commit_time_from_path(path: &str) -> Option<String> {
        let file_name = path.rsplit('/').next().unwrap_or(path);
        file_name
            .parse::<crate::file_group::base_file::BaseFile>()
            .ok()
            .map(|bf| bf.commit_time)
    }

    /// Whether a base file committed at `base_file_commit_time` is in range. An unknown commit
    /// time keeps the file.
    fn base_file_in_instant_range(
        base_file_commit_time: Option<&str>,
        instant_range: &crate::timeline::selector::InstantRange,
        timezone: &str,
    ) -> Result<bool> {
        match base_file_commit_time {
            // An instant that does not parse is compared as a string, as Java always does.
            Some(commit_time) => match instant_range.is_in_range(commit_time, timezone) {
                Ok(in_range) => Ok(in_range),
                Err(e) => {
                    let in_range = instant_range.is_in_range_lexicographic(commit_time);
                    log::debug!(
                        "[HoodieFileGroupReader] base_file_in_instant_range: commit instant \
                         '{commit_time}' is not a parseable datetime ({e}); using lexicographic \
                         comparison (JVM InstantComparison parity) -> in_range={in_range}"
                    );
                    Ok(in_range)
                }
            },
            None => Ok(true),
        }
    }

    // Setters

    /// Set the output converter.
    /// Mirrors Java: `this.outputConverter = readerContext.getSchemaHandler().getOutputConverter()`.
    #[expect(
        dead_code,
        reason = "Java assigns `outputConverter` once in the `HoodieFileGroupReader` constructor, as `new` does here; nothing overrides it afterwards"
    )]
    pub fn set_output_converter(&mut self, converter: Box<dyn OutputConverter>) {
        self.output_converter = Some(converter);
    }

    /// Set the buffered record converter.
    /// Mirrors Java: `this.bufferedRecordConverter = BufferedRecordConverter.createConverter(...)`.
    #[expect(
        dead_code,
        reason = "Java's `HoodieFileGroupReader` constructor sets `bufferedRecordConverter` through `BufferedRecordConverter.createConverter`; no caller installs one here yet"
    )]
    pub fn set_buffered_record_converter(&mut self, converter: Box<dyn BufferedRecordConverter>) {
        self.buffered_record_converter = Some(converter);
    }

    // Accessors

    /// The statistics this read collected. After [`Self::open_stream`] the merge statistics stay
    /// zero: only [`Self::read`] copies them back from the stream.
    pub fn read_stats(&self) -> &HoodieReadStats {
        &self.read_stats
    }

    /// Returns the valid block instants from log scanning.
    /// Mirrors Java's `getValidBlockInstants()`.
    #[expect(
        dead_code,
        reason = "Java's `HoodieFileGroupReader.getValidBlockInstants` (Lombok `@Getter`), which log compaction reads; this crate has no log compaction yet"
    )]
    pub fn valid_block_instants(&self) -> &[String] {
        &self.valid_block_instants
    }
}

// Builder

/// Builder for `HoodieFileGroupReader`, used only by the test harness.
#[derive(Default)]
pub struct HoodieFileGroupReaderBuilder {
    reader_context: Option<Arc<ReaderContext>>,
    storage: Option<Arc<Storage>>,
    input_split: Option<InputSplit>,
    reader_parameters: ReaderParameters,
    data_schema: Option<SchemaRef>,
    requested_schema: Option<SchemaRef>,
    /// Set by `with_row_filter_builder`; copied onto the reader context in `build()`.
    row_filter_builder: Option<RowFilterBuilder>,
    /// Set by `with_row_group_selector`; copied onto a cloned reader_context in
    /// `build()`, exactly like `row_filter_builder`.
    row_group_selector: Option<RowGroupSelector>,
    /// Set by `with_mor_pk_safe`; copied onto the cloned reader_context.
    mor_pk_safe: Option<bool>,
    /// Set by `with_repair_risk_columns`; copied onto the cloned reader_context.
    /// Absent leaves the repair guard OFF.
    repair_risk_columns: Option<Vec<String>>,
}

/// Reached only from tests — see the builder's own note.
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "only tests build the engine this way; `FileGroupReader` goes through `adapter`"
    )
)]
impl HoodieFileGroupReaderBuilder {
    pub fn with_reader_context(mut self, ctx: Arc<ReaderContext>) -> Self {
        self.reader_context = Some(ctx);
        self
    }

    pub fn with_storage(mut self, storage: Arc<Storage>) -> Self {
        self.storage = Some(storage);
        self
    }

    pub fn with_input_split(mut self, input_split: InputSplit) -> Self {
        self.input_split = Some(input_split);
        self
    }

    pub fn with_reader_parameters(mut self, params: ReaderParameters) -> Self {
        self.reader_parameters = params;
        self
    }

    /// Set the data schema (full table schema).
    /// Mirrors Java's `Builder.withDataSchema(Schema dataSchema)`.
    #[expect(
        dead_code,
        reason = "Java's `HoodieFileGroupReader.Builder.withDataSchema`; `harness` passes schemas on the reader context's schema handler instead"
    )]
    pub fn with_data_schema(mut self, schema: SchemaRef) -> Self {
        self.data_schema = Some(schema);
        self
    }

    /// Set the requested schema (column projection).
    /// Mirrors Java's `Builder.withRequestedSchema(Schema requestedSchema)`.
    #[expect(
        dead_code,
        reason = "Java's `HoodieFileGroupReader.Builder.withRequestedSchema`; `harness` passes schemas on the reader context's schema handler instead"
    )]
    pub fn with_requested_schema(mut self, schema: SchemaRef) -> Self {
        self.requested_schema = Some(schema);
        self
    }

    /// Install a parquet `RowFilter` builder, gated by `base_read_pushdown_is_safe`.
    /// Pair it with [`Self::with_repair_risk_columns`], or a mislabelled file drops matching rows.
    pub fn with_row_filter_builder(mut self, b: RowFilterBuilder) -> Self {
        self.row_filter_builder = Some(b);
        self
    }

    /// Install a row-group selector, gated like [`Self::with_row_filter_builder`].
    pub fn with_row_group_selector(mut self, selector: RowGroupSelector) -> Self {
        self.row_group_selector = Some(selector);
        self
    }

    /// Mark the pushed predicate as reading only record key columns, so that it may be pushed into
    /// a read that merges.
    pub fn with_mor_pk_safe(mut self, mor_pk_safe: bool) -> Self {
        self.mor_pk_safe = Some(mor_pk_safe);
        self
    }

    /// Set the predicate columns a file may mislabel, from `batch_evolution::repair_risk_columns`.
    /// Left unset, the check is off and such a file drops matching rows.
    pub fn with_repair_risk_columns(mut self, columns: Vec<String>) -> Self {
        self.repair_risk_columns = Some(columns);
        self
    }

    pub fn build(self) -> Result<HoodieFileGroupReader> {
        let reader_context = self
            .reader_context
            .ok_or_else(|| CoreError::ReadFileSliceError("reader_context is required".into()))?;
        let storage = self
            .storage
            .ok_or_else(|| CoreError::ReadFileSliceError("storage is required".into()))?;
        let input_split = self
            .input_split
            .ok_or_else(|| CoreError::ReadFileSliceError("input_split is required".into()))?;

        // The caller's values go onto a copy of the shared reader context.
        let reader_context = if self.row_filter_builder.is_some()
            || self.row_group_selector.is_some()
            || self.mor_pk_safe.is_some()
            || self.repair_risk_columns.is_some()
        {
            let mut updated = (*reader_context).clone();
            if let Some(b) = self.row_filter_builder {
                updated.row_filter_builder = Some(b);
            }
            if let Some(selector) = self.row_group_selector {
                updated.row_group_selector = Some(selector);
            }
            if let Some(s) = self.mor_pk_safe {
                updated.mor_pk_safe = s;
            }
            if let Some(cols) = self.repair_risk_columns {
                updated.repair_risk_columns = cols;
            }
            Arc::new(updated)
        } else {
            reader_context
        };

        let reader = HoodieFileGroupReader::new(
            reader_context,
            storage,
            input_split,
            self.reader_parameters,
            self.data_schema,
            self.requested_schema,
        )?;

        Ok(reader)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HudiConfigs;
    use crate::config::table::HudiTableConfig;
    use crate::storage::util::parse_uri;
    use arrow_array::Array;
    use std::collections::HashMap;

    use crate::timeline::selector::InstantRange;

    // The instant is the file's own, so a null `_hoodie_commit_time` column does not matter.
    #[test]
    fn base_file_in_instant_range_uses_file_commit_not_row_column() {
        // Range = up_to(latest) = (-INF, latest]  (the gluten snapshot cap).
        let latest = "20260710235017614";
        let range = InstantRange::up_to(latest, "UTC");

        // At the inclusive end of the range: kept.
        assert!(
            HoodieFileGroupReader::base_file_in_instant_range(Some(latest), &range, "UTC").unwrap(),
            "base file at the latest completed instant must be kept"
        );

        // A base file from a later (inflight / rolled-back) commit → excluded.
        assert!(
            !HoodieFileGroupReader::base_file_in_instant_range(
                Some("20260710235017615"),
                &range,
                "UTC"
            )
            .unwrap(),
            "base file newer than the range end must be excluded (C-PENDING-ROLLBACK)"
        );

        // No parseable base-file commit (log-only / unknown) → keep (Java default).
        assert!(
            HoodieFileGroupReader::base_file_in_instant_range(None, &range, "UTC").unwrap(),
            "unknown base-file commit must default to keep"
        );
    }

    // Short instants such as '001' do not parse, so they are compared as strings.
    #[test]
    fn base_file_in_instant_range_unparseable_commit_uses_lexicographic() {
        // "001" <= end lexicographically -> kept (same outcome Java's string compare gives).
        let range = InstantRange::up_to("20260710235017614", "UTC");
        assert!(
            HoodieFileGroupReader::base_file_in_instant_range(Some("001"), &range, "UTC").unwrap(),
            "unparseable instant within the range must be kept, not error"
        );
        // "001" <= open start "100" lexicographically -> EXCLUDED, exactly as Java would.
        let range = InstantRange::within_open_closed("100", "20260710235017614", "UTC");
        assert!(
            !HoodieFileGroupReader::base_file_in_instant_range(Some("001"), &range, "UTC").unwrap(),
            "unparseable instant before the open start must be excluded (Java string-compare \
             parity), not kept unconditionally"
        );
    }

    #[test]
    fn base_file_in_instant_range_open_start_excludes_base_at_start() {
        // within_open_closed(base, log] — mirrors `instant_range_excludes_base`:
        // the base file's own instant (== open start) is excluded.
        let range =
            InstantRange::within_open_closed("20240101120000000", "20240101130000000", "UTC");
        assert!(
            !HoodieFileGroupReader::base_file_in_instant_range(
                Some("20240101120000000"),
                &range,
                "UTC"
            )
            .unwrap(),
            "open start must exclude a base file whose commit == start"
        );
        assert!(
            HoodieFileGroupReader::base_file_in_instant_range(
                Some("20240101123000000"),
                &range,
                "UTC"
            )
            .unwrap(),
            "a base file inside (start, end] must be kept"
        );
    }

    /// Write `batch` to `<dir>/<name>` as a parquet file. Minimal inline
    /// ArrowWriter helper (reader/mod.rs has no parquet-writing helper of its own).
    fn write_parquet_file(dir: &std::path::Path, name: &str, batch: &RecordBatch) {
        use parquet::arrow::ArrowWriter;
        let file = std::fs::File::create(dir.join(name)).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
    }

    /// As [`write_parquet_file`], with several row groups, so that a read can keep some of them.
    fn write_parquet_file_in_row_groups(
        dir: &std::path::Path,
        name: &str,
        batch: &RecordBatch,
        rows_per_group: usize,
    ) {
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(rows_per_group))
            .build();
        let file = std::fs::File::create(dir.join(name)).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props)).unwrap();
        writer.write(batch).unwrap();
        writer.close().unwrap();
    }

    /// Build a `HoodieFileGroupReader` rooted at `dir`, with a base file at
    /// `base_name` and `required` set as the `required_schema` driving the read.
    async fn test_file_group_reader_for_base_file(
        dir: &std::path::Path,
        base_name: &str,
        required: SchemaRef,
    ) -> HoodieFileGroupReader {
        let base_path = dir.to_str().unwrap().to_string();
        let hudi_configs = Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath.as_ref(),
            base_path,
        )]));
        let storage = Storage::new(Arc::new(HashMap::new()), hudi_configs).unwrap();

        let input_split =
            InputSplit::new(Some(base_name.to_string()), None, Vec::new(), String::new());

        let mut reader_context = ReaderContext::empty();
        reader_context.latest_commit_time =
            crate::file_group::reader_v2::MAX_INSTANT_TIME.to_string();
        reader_context.merge_mode = "COMMIT_TIME_ORDERING".to_string();
        reader_context.rebuild_record_context(String::new());

        let mut reader = HoodieFileGroupReader::new(
            Arc::new(reader_context),
            storage,
            input_split,
            ReaderParameters::default(),
            None,
            None,
        )
        .unwrap();

        // Drive base_file_source with the exact required schema under test,
        // bypassing prepare_required_schema's meta/key-field augmentation.
        reader.schema_handler.required_schema = Some(required);
        reader
    }

    /// Drain a base file source into one concatenated `RecordBatch`, under the
    /// schema the source reports.
    async fn drain_base_source(source: BaseSource) -> RecordBatch {
        let BaseSource { schema, batches } = source;
        let batches: Vec<RecordBatch> = batches.map(|r| r.unwrap()).collect().await;
        if batches.is_empty() {
            RecordBatch::new_empty(schema)
        } else {
            arrow::compute::concat_batches(&schema, &batches).unwrap()
        }
    }

    /// A file with older types evolves to the required schema: a missing column becomes null, an
    /// int widens, and a float becomes the exact double.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_base_file_source_schema_on_write_evolution() {
        use arrow_array::{Float32Array, Int32Array};
        // -- write a parquet base file with OLD schema --
        let tmp = tempfile::tempdir().unwrap();
        let file_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("_hoodie_record_key", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, true),
            arrow_schema::Field::new("price", arrow_schema::DataType::Float32, true),
        ]));
        let batch = RecordBatch::try_new(
            file_schema.clone(),
            vec![
                Arc::new(arrow_array::StringArray::from(vec!["k1"])),
                Arc::new(Int32Array::from(vec![7])),
                Arc::new(Float32Array::from(vec![0.1f32])),
            ],
        )
        .unwrap();
        let base_name = "f1-0_0-1-1_001.parquet";
        write_parquet_file(tmp.path(), base_name, &batch);

        // -- required schema = NEW shape --
        let required = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("_hoodie_record_key", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, true),
            arrow_schema::Field::new("price", arrow_schema::DataType::Float64, true),
            arrow_schema::Field::new("tag", arrow_schema::DataType::Utf8, true),
        ]));

        // Assert the evolution invariants on a drained base-file source.
        let assert_evolved = |out: &RecordBatch| {
            assert_eq!(out.schema(), required);
            let id = out
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            assert_eq!(id.value(0), 7);
            let price = out
                .column(2)
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .unwrap();
            assert_eq!(
                price.value(0),
                0.1f64,
                "float→double must be value-exact (gold C6)"
            );
            assert!(out.column(3).is_null(0), "added column null-filled");
        };

        let dir = tmp.path().to_path_buf();
        let mut reader =
            test_file_group_reader_for_base_file(&dir, base_name, required.clone()).await;
        let streamed = drain_base_source(reader.base_file_source().await.unwrap()).await;
        assert_evolved(&streamed);
    }

    /// The position buffer finds the row-position column by name, so the base source must carry it
    /// for a merge by position, and only then.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_base_file_source_carries_row_positions_for_position_merge() {
        use arrow_array::{Int32Array, Int64Array};

        let tmp = tempfile::tempdir().unwrap();
        let file_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("_hoodie_record_key", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            file_schema.clone(),
            vec![
                Arc::new(arrow_array::StringArray::from(vec!["k1", "k2", "k3"])),
                Arc::new(Int32Array::from(vec![7, 8, 9])),
            ],
        )
        .unwrap();
        let base_name = "f1-0_0-1-1_20240101120000000.parquet";
        write_parquet_file(tmp.path(), base_name, &batch);

        let required = file_schema.clone();
        let dir = tmp.path().to_path_buf();

        let build = |use_record_position: bool| {
            let dir = dir.clone();
            let required = required.clone();
            async move {
                let mut reader =
                    test_file_group_reader_for_base_file(&dir, base_name, required).await;
                // Position merge only applies to a slice that has log records to
                // merge, and only when the base file's instant is known.
                reader.input_split = InputSplit::new(
                    Some(base_name.to_string()),
                    Some("20240101120000000".to_string()),
                    vec![".f1-0_20240101130000000.log.1_0-1-1".to_string()],
                    String::new(),
                );
                reader.reader_parameters = ReaderParameters {
                    use_record_position,
                    ..Default::default()
                };
                reader
            }
        };

        let mut positional = build(true).await;
        let eager = drain_base_source(positional.base_file_source().await.unwrap()).await;
        let positions = eager
            .column_by_name(ROW_INDEX_TEMPORARY_COLUMN_NAME)
            .expect("position merge needs the row-position column on the base source")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("row positions are Int64");
        assert_eq!(positions.values(), &[0, 1, 2]);

        let mut keyed = build(false).await;
        let without = drain_base_source(keyed.base_file_source().await.unwrap()).await;
        assert_eq!(
            without.schema(),
            required,
            "a key-based merge must not pay for the row-position column"
        );
    }

    #[tokio::test]
    async fn test_make_base_file_batches_case_insensitive_column_match() {
        use arrow_array::Int32Array;
        // A case-sensitive match would null-fill `id` and lose the values stored under `ID`.
        let tmp = tempfile::tempdir().unwrap();
        let file_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("_hoodie_record_key", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("ID", arrow_schema::DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            file_schema.clone(),
            vec![
                Arc::new(arrow_array::StringArray::from(vec!["k1"])),
                Arc::new(Int32Array::from(vec![7])),
            ],
        )
        .unwrap();
        let base_name = "f1-0_0-1-1_001.parquet";
        write_parquet_file(tmp.path(), base_name, &batch);

        let required = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("_hoodie_record_key", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, true),
        ]));

        let mut reader =
            test_file_group_reader_for_base_file(tmp.path(), base_name, required.clone()).await;
        let source = reader.base_file_source().await.unwrap();
        let out = drain_base_source(source).await;
        assert_eq!(out.schema(), required);
        let id = out.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        assert!(
            !id.is_null(0),
            "case-differing column must not be silently null-filled"
        );
        assert_eq!(
            id.value(0),
            7,
            "real value must survive case-insensitive column match"
        );
    }

    // The builder puts the pushdown settings on the shared reader context.

    fn dummy_reader_context(table_type: &str) -> Arc<ReaderContext> {
        let mut ctx = ReaderContext::empty();
        ctx.table_config
            .insert("hoodie.table.type".to_string(), table_type.to_string());
        Arc::new(ctx)
    }

    fn dummy_input_split() -> InputSplit {
        // Bare split: no base file, no log files. Sufficient for builder
        // plumbing assertions — we never call read().
        InputSplit::new(None, None, vec![], "p1".to_string())
    }

    /// A split that merges. Without log files the gate is open whatever `mor_pk_safe` says.
    fn merging_input_split() -> InputSplit {
        InputSplit::new(
            Some("base.parquet".to_string()),
            None,
            vec![".log.1".to_string()],
            "p1".to_string(),
        )
    }

    fn make_row_filter_builder() -> RowFilterBuilder {
        // Closure that always returns None — we only care that the builder
        // was installed, not what it produces.
        std::sync::Arc::new(|_parquet_schema, _projected_schema| None)
    }

    #[test]
    fn builder_routes_row_filter_builder_into_reader_context() {
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();
        let reader = HoodieFileGroupReader::builder()
            .with_reader_context(dummy_reader_context("MERGE_ON_READ"))
            .with_storage(storage)
            .with_input_split(dummy_input_split())
            .with_row_filter_builder(make_row_filter_builder())
            .build()
            .unwrap();
        assert!(
            reader.reader_context.row_filter_builder.is_some(),
            "with_row_filter_builder should land on reader_context"
        );
    }

    #[test]
    fn builder_mor_pk_safe_true_unlocks_pushdown_on_mor() {
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();
        let reader = HoodieFileGroupReader::builder()
            .with_reader_context(dummy_reader_context("MERGE_ON_READ"))
            .with_storage(storage)
            .with_input_split(merging_input_split())
            .with_row_filter_builder(make_row_filter_builder())
            .with_mor_pk_safe(true)
            .build()
            .unwrap();
        assert!(reader.reader_context.mor_pk_safe);
        assert!(
            reader.base_read_pushdown_is_safe(),
            "MOR + mor_pk_safe=true must push"
        );
    }

    #[test]
    fn builder_mor_pk_safe_false_blocks_pushdown_on_mor() {
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();
        let reader = HoodieFileGroupReader::builder()
            .with_reader_context(dummy_reader_context("MERGE_ON_READ"))
            .with_storage(storage)
            .with_input_split(merging_input_split())
            .with_row_filter_builder(make_row_filter_builder())
            // mor_pk_safe defaults to false
            .build()
            .unwrap();
        assert!(!reader.reader_context.mor_pk_safe);
        assert!(
            !reader.base_read_pushdown_is_safe(),
            "MOR without PK-safety must NOT push (mirrors Java's morFilters gate)"
        );
    }

    /// Without log files nothing merges, so the gate is open whatever `mor_pk_safe` says.
    #[test]
    fn base_only_mor_slice_allows_pushdown_regardless_of_pk_safety() {
        for mor_pk_safe in [false, true] {
            let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();
            let reader = HoodieFileGroupReader::builder()
                .with_reader_context(dummy_reader_context("MERGE_ON_READ"))
                .with_storage(storage)
                .with_input_split(InputSplit::new(
                    Some("base.parquet".to_string()),
                    None,
                    // No log files => no merge => nothing can flip the predicate.
                    vec![],
                    "p1".to_string(),
                ))
                .with_row_filter_builder(make_row_filter_builder())
                .with_mor_pk_safe(mor_pk_safe)
                .build()
                .unwrap();
            assert!(
                reader.base_read_pushdown_is_safe(),
                "base-only slice must push regardless of mor_pk_safe ({mor_pk_safe})"
            );
        }
    }

    /// With log files a merge can replace or delete a base row, so the gate stays closed.
    #[test]
    fn mor_slice_with_log_files_still_blocks_pushdown_when_not_pk_safe() {
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();
        let reader = HoodieFileGroupReader::builder()
            .with_reader_context(dummy_reader_context("MERGE_ON_READ"))
            .with_storage(storage)
            .with_input_split(InputSplit::new(
                Some("base.parquet".to_string()),
                None,
                vec![".log.1".to_string()],
                "p1".to_string(),
            ))
            .with_row_filter_builder(make_row_filter_builder())
            // mor_pk_safe defaults to false
            .build()
            .unwrap();
        assert!(reader.input_split.has_log_files());
        assert!(
            !reader.base_read_pushdown_is_safe(),
            "MOR with log files and no PK safety must NOT push"
        );
    }

    #[test]
    fn builder_routes_row_group_selector_into_reader_context() {
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();
        let reader = HoodieFileGroupReader::builder()
            .with_reader_context(dummy_reader_context("MERGE_ON_READ"))
            .with_storage(storage)
            .with_input_split(dummy_input_split())
            .with_row_group_selector(std::sync::Arc::new(|_| None))
            .build()
            .unwrap();
        assert!(
            reader.reader_context.row_group_selector.is_some(),
            "with_row_group_selector should land on reader_context"
        );
        assert!(
            reader.reader_context.row_filter_builder.is_none(),
            "the two mechanisms are independent: one may be set without the other"
        );
    }

    /// The counters show that the other row groups were never read, not read and then filtered.
    #[tokio::test]
    async fn a_selector_prunes_row_groups_when_the_read_does_not_merge() {
        use std::sync::atomic::Ordering::Relaxed;

        let (tmp, base_name, schema) = three_row_groups();
        let mut reader = test_file_group_reader_for_base_file(tmp.path(), &base_name, schema).await;
        let volume = reader.storage.read_volume();
        install_selector(&mut reader, |_| Some(vec![0]), false);

        let out = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(out.num_rows(), 1, "only the kept row group was read");
        assert_eq!(volume.row_group_selector_calls.load(Relaxed), 1);
        assert_eq!(volume.row_group_selector_suppressed.load(Relaxed), 0);
        assert_eq!(volume.file_row_groups.load(Relaxed), 3);
        assert_eq!(
            volume.row_groups_read.load(Relaxed),
            1,
            "the other two row groups were never fetched"
        );
    }

    /// The refusal is counted, since zero selector calls alone would look like no selector.
    #[tokio::test]
    async fn a_selector_the_gate_refuses_is_counted_not_silently_dropped() {
        use std::sync::atomic::Ordering::Relaxed;

        let (tmp, base_name, schema) = three_row_groups();
        let mut reader = test_file_group_reader_for_base_file(tmp.path(), &base_name, schema).await;
        let volume = reader.storage.read_volume();
        reader.input_split = InputSplit::new(
            Some(base_name.clone()),
            Some("20240101120000000".to_string()),
            vec![".f1-0_20240101130000000.log.1_0-1-1".to_string()],
            String::new(),
        );
        install_selector(&mut reader, |_| Some(vec![0]), false);

        let out = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(out.num_rows(), 3, "every base row still reaches the merge");
        assert_eq!(
            volume.row_group_selector_calls.load(Relaxed),
            0,
            "the selector never ran"
        );
        assert_eq!(
            volume.row_group_selector_suppressed.load(Relaxed),
            1,
            "and the reason it never ran is on the record"
        );
        assert_eq!(volume.row_groups_read.load(Relaxed), 3);
    }

    /// Same file and selector as above; only `mor_pk_safe` differs.
    #[tokio::test]
    async fn a_pk_safe_predicate_lets_the_selector_run_on_a_merging_slice() {
        use std::sync::atomic::Ordering::Relaxed;

        let (tmp, base_name, schema) = three_row_groups();
        let mut reader = test_file_group_reader_for_base_file(tmp.path(), &base_name, schema).await;
        let volume = reader.storage.read_volume();
        reader.input_split = InputSplit::new(
            Some(base_name.clone()),
            Some("20240101120000000".to_string()),
            vec![".f1-0_20240101130000000.log.1_0-1-1".to_string()],
            String::new(),
        );
        install_selector(&mut reader, |_| Some(vec![0]), true);

        let out = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(out.num_rows(), 1);
        assert_eq!(volume.row_group_selector_calls.load(Relaxed), 1);
        assert_eq!(volume.row_group_selector_suppressed.load(Relaxed), 0);
    }

    /// A selector that returns `None` keeps every row group, and its call is still counted.
    #[tokio::test]
    async fn a_selector_that_declines_reads_every_row_group_and_still_counts() {
        use std::sync::atomic::Ordering::Relaxed;

        let (tmp, base_name, schema) = three_row_groups();
        let mut reader = test_file_group_reader_for_base_file(tmp.path(), &base_name, schema).await;
        let volume = reader.storage.read_volume();
        install_selector(&mut reader, |_| None, false);

        let out = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(out.num_rows(), 3);
        assert_eq!(volume.row_group_selector_calls.load(Relaxed), 1);
        assert_eq!(
            volume.row_groups_read.load(Relaxed),
            volume.file_row_groups.load(Relaxed),
            "declining prunes nothing"
        );
    }

    /// A three-row base file written one row per row group, so a selector has
    /// something to choose between.
    fn three_row_groups() -> (tempfile::TempDir, String, SchemaRef) {
        use arrow_array::Int32Array;

        let tmp = tempfile::tempdir().unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![7, 8, 9]))],
        )
        .unwrap();
        let base_name = "f1-0_0-1-1_20240101120000000.parquet".to_string();
        write_parquet_file_in_row_groups(tmp.path(), &base_name, &batch, 1);
        (tmp, base_name, schema)
    }

    /// Put a selector and a PK-safety verdict on a reader that was already built.
    fn install_selector(
        reader: &mut HoodieFileGroupReader,
        select: fn(&parquet::file::metadata::ParquetMetaData) -> Option<Vec<usize>>,
        mor_pk_safe: bool,
    ) {
        let mut context = (*reader.reader_context).clone();
        context.row_group_selector = Some(std::sync::Arc::new(select));
        context.mor_pk_safe = mor_pk_safe;
        reader.reader_context = Arc::new(context);
    }

    // Must be an error, not a wrong read or a panic.
    #[tokio::test]
    async fn test_bootstrap_merge_rejected_at_construction() {
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();

        let mut reader_context = ReaderContext::empty();
        reader_context.latest_commit_time =
            crate::file_group::reader_v2::MAX_INSTANT_TIME.to_string();
        reader_context.merge_mode = "COMMIT_TIME_ORDERING".to_string();
        // Trigger condition: table has bootstrap base files (skeleton/data split).
        reader_context.needs_bootstrap_merge = true;
        reader_context.rebuild_record_context(String::new());

        // A minimal data schema lets prepare_required_schema run so the bootstrap
        // gate (which fires immediately after) is the failing point.
        let data_schema: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("_hoodie_record_key", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, true),
        ]));

        let input_split = InputSplit::new(
            Some("f1-0_0-1-1_001.parquet".to_string()),
            None,
            Vec::new(),
            String::new(),
        );

        let result = HoodieFileGroupReader::new(
            Arc::new(reader_context),
            storage,
            input_split,
            ReaderParameters::default(),
            Some(data_schema.clone()),
            Some(data_schema),
        );

        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("bootstrap merge must be rejected at construction"),
        };
        assert!(
            matches!(err, CoreError::Unsupported(_)),
            "expected CoreError::Unsupported, got {err:?}"
        );
        assert!(
            err.to_string().contains("Bootstrap merge"),
            "error should mention Bootstrap merge, got: {err}"
        );
    }

    // Ignoring the flag would misread a table that was evolved through InternalSchema.
    #[tokio::test]
    async fn test_schema_on_read_rejected_at_construction() {
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();

        let mut reader_context = ReaderContext::empty();
        reader_context.latest_commit_time =
            crate::file_group::reader_v2::MAX_INSTANT_TIME.to_string();
        reader_context.merge_mode = "COMMIT_TIME_ORDERING".to_string();
        // Trigger condition: table opts into schema-on-read / InternalSchema.
        reader_context.table_config.insert(
            "hoodie.schema.on.read.enable".to_string(),
            "true".to_string(),
        );
        reader_context.rebuild_record_context(String::new());

        let data_schema: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("_hoodie_record_key", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, true),
        ]));

        let input_split = InputSplit::new(
            Some("f1-0_0-1-1_001.parquet".to_string()),
            None,
            Vec::new(),
            String::new(),
        );

        let result = HoodieFileGroupReader::new(
            Arc::new(reader_context),
            storage,
            input_split,
            ReaderParameters::default(),
            Some(data_schema.clone()),
            Some(data_schema),
        );

        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("schema-on-read must be rejected at construction"),
        };
        assert!(
            matches!(err, CoreError::Unsupported(_)),
            "expected CoreError::Unsupported, got {err:?}"
        );
        assert!(
            err.to_string().contains("schema-on-read"),
            "error should mention schema-on-read, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_composite_virtual_keys_accepted_at_construction() {
        // Meta fields off and a record key of several fields: construction must accept it.
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();

        let mut reader_context = ReaderContext::empty();
        reader_context.latest_commit_time =
            crate::file_group::reader_v2::MAX_INSTANT_TIME.to_string();
        reader_context.merge_mode = "COMMIT_TIME_ORDERING".to_string();
        // Trigger: virtual keys (no meta fields) + a multi-field record key.
        reader_context.table_config.insert(
            "hoodie.populate.meta.fields".to_string(),
            "false".to_string(),
        );
        reader_context.table_config.insert(
            "hoodie.table.recordkey.fields".to_string(),
            "pk1,pk2".to_string(),
        );
        reader_context.rebuild_record_context(String::new());
        // The full record-key field list is retained (not just the first field).
        assert_eq!(
            reader_context.get_record_context().record_key_fields,
            vec!["pk1", "pk2"],
        );

        let data_schema: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("pk1", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("pk2", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("v", arrow_schema::DataType::Int64, true),
        ]));

        let input_split = InputSplit::new(
            Some("f1-0_0-1-1_001.parquet".to_string()),
            None,
            Vec::new(),
            String::new(),
        );

        let result = HoodieFileGroupReader::new(
            Arc::new(reader_context),
            storage,
            input_split,
            ReaderParameters::default(),
            Some(data_schema.clone()),
            Some(data_schema),
        );

        assert!(
            result.is_ok(),
            "composite virtual keys must be accepted at construction, got {:?}",
            result.err(),
        );
    }

    #[tokio::test]
    async fn test_composite_precombine_accepted_at_construction() {
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();

        let mut reader_context = ReaderContext::empty();
        reader_context.latest_commit_time =
            crate::file_group::reader_v2::MAX_INSTANT_TIME.to_string();
        reader_context.merge_mode = "COMMIT_TIME_ORDERING".to_string();
        // Several ordering fields, comma-separated.
        reader_context.table_config.insert(
            "hoodie.table.precombine.field".to_string(),
            "ts,seq".to_string(),
        );
        reader_context.rebuild_record_context(String::new());
        // Both ordering fields are parsed (not just the first).
        assert_eq!(
            reader_context.record_context.ordering_field_names,
            vec!["ts".to_string(), "seq".to_string()],
            "comma-separated precombine must split into all ordering fields"
        );

        let data_schema: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("pk", arrow_schema::DataType::Utf8, true),
            arrow_schema::Field::new("ts", arrow_schema::DataType::Int64, true),
            arrow_schema::Field::new("seq", arrow_schema::DataType::Int64, true),
        ]));

        let input_split = InputSplit::new(
            Some("f1-0_0-1-1_001.parquet".to_string()),
            None,
            Vec::new(),
            String::new(),
        );

        let result = HoodieFileGroupReader::new(
            Arc::new(reader_context),
            storage,
            input_split,
            ReaderParameters::default(),
            Some(data_schema.clone()),
            Some(data_schema),
        );

        assert!(
            result.is_ok(),
            "multi-field precombine must be accepted at construction, got {:?}",
            result.err()
        );
    }

    /// A CoW slice never carries log files, so it reaches the gate through the
    /// "nothing merges" branch rather than through a table-type test.
    #[test]
    fn builder_cow_always_pushes_regardless_of_mor_pk_safe() {
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();
        let reader = HoodieFileGroupReader::builder()
            .with_reader_context(dummy_reader_context("COPY_ON_WRITE"))
            .with_storage(storage)
            .with_input_split(dummy_input_split())
            .with_row_filter_builder(make_row_filter_builder())
            // mor_pk_safe stays default false — irrelevant for CoW.
            .build()
            .unwrap();
        assert!(
            reader.base_read_pushdown_is_safe(),
            "CoW path always pushes regardless of mor_pk_safe"
        );
    }

    /// All rows are in one row group, so only the reader's own batch size can split them.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_a_merged_chunk_is_bounded_by_the_readers_own_batch_size() {
        // Every combination must carry the bound, since each one feeds the same stream.
        for use_position in [false, true] {
            for filter in [None, Some(make_row_filter_builder())] {
                assert_eq!(
                    base_read_options(filter, None, None, use_position).batch_size,
                    Some(MERGE_CHUNK_ROWS),
                    "the base read must ask for the merge's chunk bound rather than \
                     inherit one (use_position={use_position})"
                );
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            true,
        )]));
        let rows = 5_000;
        let ids: Vec<i32> = (0..rows).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::Int32Array::from(ids.clone()))],
        )
        .unwrap();
        let base_name = "one-big-group.parquet";
        // One row group holding every row, so the file's layout cannot be what
        // bounds the chunk.
        write_parquet_file_in_row_groups(tmp.path(), base_name, &batch, rows as usize);

        let mut reader =
            test_file_group_reader_for_base_file(tmp.path(), base_name, schema.clone()).await;
        let mut stream = reader.open_stream().await.unwrap();
        let mut sizes: Vec<usize> = Vec::new();
        let mut total = 0usize;
        while let Some(b) = stream.next().await {
            let b = b.unwrap();
            sizes.push(b.num_rows());
            total += b.num_rows();
        }
        assert_eq!(total, rows as usize, "every row must still come back");
        assert!(
            sizes.iter().all(|n| *n <= MERGE_CHUNK_ROWS),
            "every chunk must respect the bound, got {sizes:?}"
        );
        assert!(
            sizes.len() > 1,
            "5000 rows cannot arrive in one chunk under a {MERGE_CHUNK_ROWS}-row bound"
        );
    }

    /// A reader over a base file plus one real log file, so that the read merges. The one-column
    /// schema is enough to decode the log fixture and extract keys.
    async fn test_file_group_reader_for_merged_slice(
        dir: &std::path::Path,
        base_name: &str,
        log_name: &str,
        required: SchemaRef,
    ) -> HoodieFileGroupReader {
        let base_path = dir.to_str().unwrap().to_string();
        let hudi_configs = Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath.as_ref(),
            base_path,
        )]));
        let storage = Storage::new(Arc::new(HashMap::new()), hudi_configs).unwrap();

        let input_split = InputSplit::new(
            Some(base_name.to_string()),
            None,
            vec![log_name.to_string()],
            String::new(),
        );

        let mut reader_context = ReaderContext::empty();
        reader_context.latest_commit_time =
            crate::file_group::reader_v2::MAX_INSTANT_TIME.to_string();
        reader_context.merge_mode = "COMMIT_TIME_ORDERING".to_string();
        // Set to show that the option has no effect on a merge by key.
        reader_context.hoodie_reader_config.insert(
            crate::config::read::HudiReadConfig::StreamBatchSize
                .as_ref()
                .to_string(),
            "8192".to_string(),
        );
        reader_context.rebuild_record_context(String::new());
        // The log scan decodes blocks and builds the delete context through the
        // context's own schema handler, so it needs the prepared one.
        let mut handler =
            crate::file_group::reader_v2::schema_handler::FileGroupReaderSchemaHandler::new()
                .with_table_schema(required.clone())
                .with_data_schema(required.clone());
        handler
            .prepare_required_schema(
                true,
                &["_hoodie_record_key".to_string()],
                &[],
                &reader_context.table_config,
                false,
                "COMMIT_TIME_ORDERING",
            )
            .unwrap();
        reader_context.schema_handler = handler;

        let mut reader = HoodieFileGroupReader::new(
            Arc::new(reader_context),
            storage,
            input_split,
            ReaderParameters::default(),
            None,
            None,
        )
        .unwrap();
        reader.schema_handler.required_schema = Some(required);
        reader
    }

    /// The log's delete keys match no base key, so every base row survives and each chunk
    /// comes from `merge_base_batch`.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_the_chunk_bound_holds_on_a_slice_with_log_files() {
        let tmp = tempfile::tempdir().unwrap();
        let log_name = ".6d3d1d6e-2298-4080-a0c1-494877d6f40a-0_20250618054711154.log.1_0-26-85";
        let fixture = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/data/log_files/valid_log_delete")
            .join(log_name);
        std::fs::copy(&fixture, tmp.path().join(log_name)).unwrap();

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "_hoodie_record_key",
            arrow_schema::DataType::Utf8,
            false,
        )]));
        let base_rows: usize = 5_000;
        let keys: Vec<String> = (0..base_rows).map(|i| format!("base-{i:05}")).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::StringArray::from(
                keys.iter().map(String::as_str).collect::<Vec<_>>(),
            ))],
        )
        .unwrap();
        let base_name = "one-big-group.parquet";
        // One row group holding every row, so the file's layout cannot be what
        // bounds the chunk.
        write_parquet_file_in_row_groups(tmp.path(), base_name, &batch, base_rows);

        let mut eager = test_file_group_reader_for_merged_slice(
            tmp.path(),
            base_name,
            log_name,
            schema.clone(),
        )
        .await;
        let expected_total = eager.read().await.unwrap().num_rows();
        assert_eq!(
            expected_total, base_rows,
            "no fixture delete key may collide with a synthetic base key"
        );

        let mut reader = test_file_group_reader_for_merged_slice(
            tmp.path(),
            base_name,
            log_name,
            schema.clone(),
        )
        .await;
        let mut stream = reader.open_stream().await.unwrap();
        let mut sizes: Vec<usize> = Vec::new();
        while let Some(b) = stream.next().await {
            sizes.push(b.unwrap().num_rows());
        }
        assert_eq!(
            sizes.iter().sum::<usize>(),
            expected_total,
            "the streamed merge must return the same rows as the eager read"
        );
        assert!(
            sizes.iter().all(|n| *n <= MERGE_CHUNK_ROWS),
            "every merged chunk must respect the bound, got {sizes:?}"
        );
        assert!(
            sizes.len() >= base_rows / MERGE_CHUNK_ROWS,
            "{base_rows} base rows cannot arrive in {} chunk(s) under a \
             {MERGE_CHUNK_ROWS}-row bound: {sizes:?}",
            sizes.len()
        );
    }

    /// Losing all but the first row group would raise no error, so the base file here has several.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_every_base_row_group_reaches_the_output() {
        let tmp = tempfile::tempdir().unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            true,
        )]));
        let ids: Vec<i32> = (0..40).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::Int32Array::from(ids.clone()))],
        )
        .unwrap();
        let base_name = "many-groups.parquet";
        write_parquet_file_in_row_groups(tmp.path(), base_name, &batch, 10);

        let read_ids = |b: &RecordBatch| -> Vec<i32> {
            b.column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .unwrap()
                .values()
                .to_vec()
        };

        let mut eager =
            test_file_group_reader_for_base_file(tmp.path(), base_name, schema.clone()).await;
        let one = eager.read().await.unwrap();
        assert_eq!(
            read_ids(&one),
            ids,
            "read() must return every row of every row group"
        );

        let mut streamed =
            test_file_group_reader_for_base_file(tmp.path(), base_name, schema.clone()).await;
        let mut stream = streamed.open_stream().await.unwrap();
        let mut chunks = 0usize;
        let mut got: Vec<i32> = Vec::new();
        while let Some(b) = stream.next().await {
            chunks += 1;
            got.extend(read_ids(&b.unwrap()));
        }
        assert!(
            chunks > 1,
            "the fixture must span several row groups for this test to mean anything, got {chunks}"
        );
        assert_eq!(got, ids, "the streamed read must return every row too");
    }

    /// `read` and `open_stream` differ only in chunking, so they must return the same rows.
    #[tokio::test(flavor = "multi_thread")]
    async fn streaming_and_eager_reads_agree() {
        use futures::StreamExt;

        let tmp = tempfile::tempdir().unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, true),
            arrow_schema::Field::new("name", arrow_schema::DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int32Array::from(vec![1, 2, 3, 4])),
                Arc::new(arrow_array::StringArray::from(vec!["a", "b", "c", "d"])),
            ],
        )
        .unwrap();
        let base_name = "base.parquet";
        let file = std::fs::File::create(tmp.path().join(base_name)).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(file, schema.clone(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        let mut eager_reader =
            test_file_group_reader_for_base_file(tmp.path(), base_name, schema.clone()).await;
        let eager = eager_reader.read().await.unwrap();

        let mut stream_reader =
            test_file_group_reader_for_base_file(tmp.path(), base_name, schema.clone()).await;
        let mut stream = stream_reader.open_stream().await.unwrap();
        let mut streamed: Vec<RecordBatch> = Vec::new();
        while let Some(b) = stream.next().await {
            streamed.push(b.unwrap());
        }
        assert!(
            !streamed.is_empty(),
            "the stream yielded nothing; it should emit at least one batch"
        );

        // Row contents, since a count alone passes for wrong rows. Sorted: order is not promised.
        let render = |batches: &[RecordBatch]| -> Vec<String> {
            let mut out: Vec<String> = batches
                .iter()
                .flat_map(|b| {
                    (0..b.num_rows()).map(move |r| {
                        (0..b.num_columns())
                            .map(|c| {
                                format!(
                                    "{:?}",
                                    arrow::util::display::array_value_to_string(b.column(c), r)
                                )
                            })
                            .collect::<Vec<_>>()
                            .join("|")
                    })
                })
                .collect();
            out.sort();
            out
        };
        assert_eq!(
            render(&streamed),
            render(std::slice::from_ref(&eager)),
            "the streamed read must return the same rows as the single-batch read"
        );
    }

    // ── pushdown vs. the apache/hudi#18132 logical-type repair ────────────────

    /// `column > threshold`, scaled to nanoseconds by the unit the column declares, as an engine
    /// compares timestamps. Counts how often the filter is built.
    fn nanos_gt_filter_builder(
        column: &'static str,
        threshold_nanos: i64,
        invocations: Arc<std::sync::atomic::AtomicUsize>,
    ) -> RowFilterBuilder {
        use parquet::arrow::ProjectionMask;
        use parquet::arrow::arrow_reader::{ArrowPredicateFn, RowFilter};
        use std::sync::atomic::Ordering::Relaxed;
        Arc::new(move |parquet_schema, _projected_schema| {
            invocations.fetch_add(1, Relaxed);
            let root = parquet_schema.root_schema();
            let idx = root.get_fields().iter().position(|f| f.name() == column)?;
            let mask = ProjectionMask::roots(parquet_schema, [idx]);
            let predicate = ArrowPredicateFn::new(mask, move |batch: RecordBatch| {
                use arrow_array::cast::AsArray;
                use arrow_array::types::{TimestampMicrosecondType, TimestampMillisecondType};
                let col = batch.column_by_name(column).ok_or_else(|| {
                    arrow_schema::ArrowError::ComputeError(format!(
                        "predicate column '{column}' missing from the predicate batch"
                    ))
                })?;
                // A mislabelled file declares the wrong unit, so the scaling is wrong as well.
                let (values, per_unit): (Vec<i64>, i64) = match col.data_type() {
                    arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => {
                        let a = col.as_primitive::<TimestampMicrosecondType>();
                        ((0..a.len()).map(|i| a.value(i)).collect(), 1_000)
                    }
                    arrow_schema::DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, _) => {
                        let a = col.as_primitive::<TimestampMillisecondType>();
                        ((0..a.len()).map(|i| a.value(i)).collect(), 1_000_000)
                    }
                    other => {
                        return Err(arrow_schema::ArrowError::ComputeError(format!(
                            "unsupported predicate column type {other}"
                        )));
                    }
                };
                Ok(arrow_array::BooleanArray::from_iter(
                    values.iter().map(|v| Some(v * per_unit > threshold_nanos)),
                ))
            });
            Some(RowFilter::new(vec![Box::new(predicate)]))
        })
    }

    /// Like [`test_file_group_reader_for_base_file`], but also installs a row
    /// filter builder so the base read exercises the pushdown path.
    async fn test_file_group_reader_with_row_filter(
        dir: &std::path::Path,
        base_name: &str,
        required: SchemaRef,
        row_filter_builder: RowFilterBuilder,
        row_group_selector: Option<RowGroupSelector>,
        repair_risk_columns: &[&str],
    ) -> HoodieFileGroupReader {
        let mut reader = test_file_group_reader_for_base_file(dir, base_name, required).await;
        let mut context = (*reader.reader_context).clone();
        context.row_filter_builder = Some(row_filter_builder);
        context.row_group_selector = row_group_selector;
        // What `batch_evolution::repair_risk_columns` would have produced for this
        // predicate against this table schema — the gate that arms the per-file check.
        context.repair_risk_columns = repair_risk_columns.iter().map(|c| c.to_string()).collect();
        reader.reader_context = Arc::new(context);
        reader
    }

    /// 2020-01-01T00:00:00Z — the threshold the failing fixtures straddle.
    const THRESHOLD_NANOS: i64 = 1_577_836_800_000_000_000;
    /// 2020-01-01T00:00:00.001Z as MILLIS — above the threshold.
    const ABOVE_MS: i64 = 1_577_836_800_001;
    /// 2019-12-31T23:59:59.999Z as MILLIS — below it.
    const BELOW_MS: i64 = 1_577_836_799_999;

    fn ts_field(name: &str, unit: arrow_schema::TimeUnit) -> arrow_schema::Field {
        arrow_schema::Field::new(
            name,
            arrow_schema::DataType::Timestamp(unit, Some("UTC".into())),
            true,
        )
    }

    /// The table's view of the straddling file: `ts` is tz-aware MILLIS, which is
    /// what the stored i64s have always been.
    fn straddling_table_schema() -> SchemaRef {
        Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("_hoodie_record_key", arrow_schema::DataType::Utf8, true),
            ts_field("ts", arrow_schema::TimeUnit::Millisecond),
        ]))
    }

    /// Two rows of millisecond values under a `ts` column declared as `declared_unit`. Micros is
    /// the mislabelled shape that the logical-type repair fixes on read.
    fn write_straddling_base_file(
        dir: &std::path::Path,
        name: &str,
        declared_unit: arrow_schema::TimeUnit,
    ) {
        let file_schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("_hoodie_record_key", arrow_schema::DataType::Utf8, true),
            ts_field("ts", declared_unit),
        ]));
        let ts: arrow_array::ArrayRef = match declared_unit {
            arrow_schema::TimeUnit::Microsecond => Arc::new(
                arrow_array::TimestampMicrosecondArray::from(vec![ABOVE_MS, BELOW_MS])
                    .with_timezone("UTC"),
            ),
            _ => Arc::new(
                arrow_array::TimestampMillisecondArray::from(vec![ABOVE_MS, BELOW_MS])
                    .with_timezone("UTC"),
            ),
        };
        let batch = RecordBatch::try_new(
            file_schema,
            vec![
                Arc::new(arrow_array::StringArray::from(vec!["k1", "k2"])),
                ts,
            ],
        )
        .unwrap();
        write_parquet_file(dir, name, &batch);
    }

    /// The predicate would read the millis as 1970 and match nothing, and no later filter can
    /// bring the rows back.
    #[tokio::test]
    async fn base_read_declines_pushdown_when_the_file_needs_a_reinterpreting_repair() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        let tmp = tempfile::tempdir().unwrap();
        let base_name = "f1-0_0-1-1_001.parquet";
        write_straddling_base_file(
            tmp.path(),
            base_name,
            arrow_schema::TimeUnit::Microsecond, // the LIE
        );

        let required = straddling_table_schema();
        let invocations = Arc::new(AtomicUsize::new(0));
        let builder = nanos_gt_filter_builder("ts", THRESHOLD_NANOS, invocations.clone());

        let mut reader = test_file_group_reader_with_row_filter(
            tmp.path(),
            base_name,
            required.clone(),
            builder,
            None,
            &["ts"],
        )
        .await;
        // The existing merge gate is satisfied: no log files, so nothing merges.
        assert!(
            reader.base_read_pushdown_is_safe(),
            "a slice with no log files clears the merge gate; the repair check \
             is what must decline this read"
        );
        let out = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(
            invocations.load(Relaxed),
            0,
            "the row filter must never even be BUILT for a file whose physical \
             timestamp labelling is repaired on read"
        );
        assert_eq!(out.schema(), required);
        assert_eq!(
            out.num_rows(),
            2,
            "both rows must reach the post-scan filter; dropping one inside the \
             scan is unrecoverable"
        );
        let ts = out
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::TimestampMillisecondArray>()
            .expect("the repair must relabel the column to millis");
        assert_eq!(
            (ts.value(0), ts.value(1)),
            (ABOVE_MS, BELOW_MS),
            "and it must relabel the i64, not rescale it"
        );
    }

    /// The check looks at the file's own schema, so a well-formed table keeps its pushdown.
    #[tokio::test]
    async fn base_read_keeps_pushdown_when_the_file_is_honestly_labelled() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        let tmp = tempfile::tempdir().unwrap();
        let base_name = "f1-0_0-1-1_001.parquet";
        write_straddling_base_file(tmp.path(), base_name, arrow_schema::TimeUnit::Millisecond);

        let required = straddling_table_schema();
        let invocations = Arc::new(AtomicUsize::new(0));
        let builder = nanos_gt_filter_builder("ts", THRESHOLD_NANOS, invocations.clone());

        let mut reader = test_file_group_reader_with_row_filter(
            tmp.path(),
            base_name,
            required.clone(),
            builder,
            None,
            &["ts"],
        )
        .await;
        let out = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(
            invocations.load(Relaxed),
            1,
            "an honestly labelled file must keep its pushdown — the guard keys on \
             the FILE's own schema, not on the table's"
        );
        assert_eq!(
            out.num_rows(),
            1,
            "the pushed predicate keeps only the row above the threshold"
        );
    }

    /// `ts` is mislabelled, but the predicate reads only `other`.
    #[tokio::test]
    async fn base_read_keeps_pushdown_for_a_predicate_on_an_unaffected_column() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        let tmp = tempfile::tempdir().unwrap();
        let base_name = "f1-0_0-1-1_001.parquet";
        // `ts` mislabelled micros; `other` is honestly labelled millis.
        let file_schema = Arc::new(arrow_schema::Schema::new(vec![
            ts_field("ts", arrow_schema::TimeUnit::Microsecond),
            ts_field("other", arrow_schema::TimeUnit::Millisecond),
        ]));
        let batch = RecordBatch::try_new(
            file_schema,
            vec![
                Arc::new(
                    arrow_array::TimestampMicrosecondArray::from(vec![ABOVE_MS, BELOW_MS])
                        .with_timezone("UTC"),
                ),
                Arc::new(
                    arrow_array::TimestampMillisecondArray::from(vec![ABOVE_MS, BELOW_MS])
                        .with_timezone("UTC"),
                ),
            ],
        )
        .unwrap();
        write_parquet_file(tmp.path(), base_name, &batch);

        let required: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![
            ts_field("ts", arrow_schema::TimeUnit::Millisecond),
            ts_field("other", arrow_schema::TimeUnit::Millisecond),
        ]));
        let invocations = Arc::new(AtomicUsize::new(0));
        let builder = nanos_gt_filter_builder("other", THRESHOLD_NANOS, invocations.clone());

        let mut reader = test_file_group_reader_with_row_filter(
            tmp.path(),
            base_name,
            required,
            builder,
            None,
            // Gate 1 saw only `other`: it is the sole column the predicate reads.
            &["other"],
        )
        .await;
        let out = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(
            invocations.load(Relaxed),
            1,
            "a mislabelled column the predicate never reads must not cost pushdown"
        );
        assert_eq!(out.num_rows(), 1);
    }

    /// With no column reported at risk, the per-file check must not run.
    #[tokio::test]
    async fn base_read_keeps_pushdown_when_no_predicate_column_is_at_risk() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        let tmp = tempfile::tempdir().unwrap();
        let base_name = "f1-0_0-1-1_001.parquet";
        write_straddling_base_file(tmp.path(), base_name, arrow_schema::TimeUnit::Microsecond);

        let required = straddling_table_schema();
        let invocations = Arc::new(AtomicUsize::new(0));
        let builder = nanos_gt_filter_builder("ts", THRESHOLD_NANOS, invocations.clone());

        let mut reader = test_file_group_reader_with_row_filter(
            tmp.path(),
            base_name,
            required,
            builder,
            None,
            &[], // gate 1 disarmed
        )
        .await;
        let _ = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(
            invocations.load(Relaxed),
            1,
            "an empty repair_risk_columns must skip the per-file check entirely"
        );
    }

    /// `ts` is filtered on but not projected. The check must use the table schema, since the row
    /// filter reads its columns whether or not they are projected.
    #[tokio::test]
    async fn base_read_declines_pushdown_for_an_unprojected_predicate_column() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        let tmp = tempfile::tempdir().unwrap();
        let base_name = "f1-0_0-1-1_001.parquet";
        write_straddling_base_file(tmp.path(), base_name, arrow_schema::TimeUnit::Microsecond);

        // Projection keeps only the key; `ts` is filtered on but never returned.
        let required: SchemaRef =
            Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "_hoodie_record_key",
                arrow_schema::DataType::Utf8,
                true,
            )]));
        let invocations = Arc::new(AtomicUsize::new(0));
        let builder = nanos_gt_filter_builder("ts", THRESHOLD_NANOS, invocations.clone());

        let mut reader = test_file_group_reader_with_row_filter(
            tmp.path(),
            base_name,
            required,
            builder,
            None,
            &["ts"],
        )
        .await;
        reader.schema_handler.table_schema = Some(straddling_table_schema());
        let out = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(
            invocations.load(Relaxed),
            0,
            "the guard must consult the TABLE schema; a filter column outside the \
             projection is still decoded and still misread"
        );
        assert_eq!(out.num_rows(), 2);
    }

    /// Both counters move: one for a refused selector, one for the repair as the cause.
    #[tokio::test]
    async fn repair_suppression_counts_the_row_group_selector() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        let tmp = tempfile::tempdir().unwrap();
        let base_name = "f1-0_0-1-1_001.parquet";
        write_straddling_base_file(tmp.path(), base_name, arrow_schema::TimeUnit::Microsecond);

        let invocations = Arc::new(AtomicUsize::new(0));
        let builder = nanos_gt_filter_builder("ts", THRESHOLD_NANOS, invocations.clone());
        let selector_calls = Arc::new(AtomicUsize::new(0));
        let seen = selector_calls.clone();
        let selector: RowGroupSelector = Arc::new(move |_| {
            seen.fetch_add(1, Relaxed);
            Some(vec![0])
        });

        let mut reader = test_file_group_reader_with_row_filter(
            tmp.path(),
            base_name,
            straddling_table_schema(),
            builder,
            Some(selector),
            &["ts"],
        )
        .await;
        let volume = reader.storage.read_volume();
        let out = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(out.num_rows(), 2);
        assert_eq!(selector_calls.load(Relaxed), 0, "the selector never ran");
        assert_eq!(volume.row_group_selector_calls.load(Relaxed), 0);
        assert_eq!(volume.row_group_selector_suppressed.load(Relaxed), 1);
        assert_eq!(
            volume.pushdown_suppressed_by_repair.load(Relaxed),
            1,
            "the cause must be separable from a merge-gate refusal"
        );
    }

    /// With no selector installed, only `pushdown_suppressed_by_repair` can report the withdrawal.
    #[tokio::test]
    async fn repair_suppression_is_counted_without_a_row_group_selector() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        let tmp = tempfile::tempdir().unwrap();
        let base_name = "f1-0_0-1-1_001.parquet";
        write_straddling_base_file(tmp.path(), base_name, arrow_schema::TimeUnit::Microsecond);

        let invocations = Arc::new(AtomicUsize::new(0));
        let builder = nanos_gt_filter_builder("ts", THRESHOLD_NANOS, invocations);

        let mut reader = test_file_group_reader_with_row_filter(
            tmp.path(),
            base_name,
            straddling_table_schema(),
            builder,
            None,
            &["ts"],
        )
        .await;
        let volume = reader.storage.read_volume();
        let _ = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(
            volume.row_group_selector_suppressed.load(Relaxed),
            0,
            "no selector was installed, so that counter cannot speak for this case"
        );
        assert_eq!(volume.pushdown_suppressed_by_repair.load(Relaxed), 1);
    }

    /// And it must stay at zero when pushdown survives, or the counter cannot
    /// distinguish "a file was withdrawn" from "the scan ran".
    #[tokio::test]
    async fn repair_suppression_is_not_counted_when_pushdown_survives() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        let tmp = tempfile::tempdir().unwrap();
        let base_name = "f1-0_0-1-1_001.parquet";
        write_straddling_base_file(tmp.path(), base_name, arrow_schema::TimeUnit::Millisecond);

        let invocations = Arc::new(AtomicUsize::new(0));
        let builder = nanos_gt_filter_builder("ts", THRESHOLD_NANOS, invocations);

        let mut reader = test_file_group_reader_with_row_filter(
            tmp.path(),
            base_name,
            straddling_table_schema(),
            builder,
            None,
            &["ts"],
        )
        .await;
        let volume = reader.storage.read_volume();
        let _ = drain_base_source(reader.base_file_source().await.unwrap()).await;

        assert_eq!(volume.pushdown_suppressed_by_repair.load(Relaxed), 0);
    }

    #[test]
    fn builder_routes_repair_risk_columns_into_reader_context() {
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();
        let reader = HoodieFileGroupReader::builder()
            .with_reader_context(dummy_reader_context("MERGE_ON_READ"))
            .with_storage(storage)
            .with_input_split(dummy_input_split())
            .with_row_filter_builder(make_row_filter_builder())
            .with_repair_risk_columns(vec!["ts".to_string()])
            .build()
            .unwrap();
        assert_eq!(
            reader.reader_context.repair_risk_columns,
            vec!["ts".to_string()],
            "with_repair_risk_columns should land on reader_context"
        );
    }

    #[test]
    fn builder_leaves_repair_risk_columns_empty_by_default() {
        let storage = Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap();
        let reader = HoodieFileGroupReader::builder()
            .with_reader_context(dummy_reader_context("MERGE_ON_READ"))
            .with_storage(storage)
            .with_input_split(dummy_input_split())
            .with_row_filter_builder(make_row_filter_builder())
            .build()
            .unwrap();
        assert!(
            reader.reader_context.repair_risk_columns.is_empty(),
            "unset must leave the guard disarmed, not populated by accident"
        );
    }

    /// Of the reads that merge, only the vectorized merge by position uses the caller's batch
    /// size. The rows are the same.
    #[tokio::test]
    async fn the_position_merge_reads_the_base_in_the_callers_batch_size() {
        use crate::file_group::base_file::parquet::ParquetBaseFileReader;
        use arrow_array::cast::AsArray;
        use arrow_schema::Schema;
        use hudi_test::QuickstartTripsTable;

        const BASE: &str =
            "city=sf/fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet";
        const LOG: &str =
            "city=sf/.fee86b18-67b1-4479-b517-075683aeb2d1-0_20260408053037787.log.1_0-27-73";

        let table_path = QuickstartTripsTable::V9Mor8I4UCommitTime.path_to_mor_avro();
        let (_, storage) =
            crate::file_group::reader_v2::harness::create_configs_and_storage(&table_path)
                .await
                .unwrap();
        let data_schema: SchemaRef = Arc::new(
            ParquetBaseFileReader::new(storage.clone())
                .get_schema(BASE)
                .await
                .unwrap(),
        );
        let requested: SchemaRef = Arc::new(Schema::new(
            ["id", "name", "age"]
                .iter()
                .map(|n| data_schema.field_with_name(n).unwrap().clone())
                .collect::<Vec<_>>(),
        ));

        for use_record_position in [true, false] {
            let mut reader_context = ReaderContext::empty();
            reader_context.latest_commit_time =
                crate::file_group::reader_v2::MAX_INSTANT_TIME.to_string();
            reader_context.merge_mode = "COMMIT_TIME_ORDERING".to_string();
            reader_context.table_config.insert(
                HudiTableConfig::OrderingFields.as_ref().to_string(),
                "ts".to_string(),
            );
            reader_context.hoodie_reader_config.insert(
                crate::config::read::HudiReadConfig::StreamBatchSize
                    .as_ref()
                    .to_string(),
                "8192".to_string(),
            );
            reader_context.rebuild_record_context("city=sf".to_string());
            reader_context.has_log_files = true;
            let mut reader = HoodieFileGroupReader::new(
                Arc::new(reader_context),
                storage.clone(),
                InputSplit::new(
                    Some(BASE.to_string()),
                    Some("20260408053032350".to_string()),
                    vec![LOG.to_string()],
                    "city=sf".to_string(),
                ),
                ReaderParameters {
                    use_record_position,
                    ..Default::default()
                },
                Some(data_schema.clone()),
                Some(requested.clone()),
            )
            .unwrap();
            let mut stream = reader.open_stream().await.unwrap();
            let mut names: Vec<String> = Vec::new();
            while let Some(batch) = stream.next().await {
                let batch = batch.unwrap();
                let column = batch.column_by_name("name").unwrap().as_string::<i32>();
                names.extend(column.iter().map(|v| v.unwrap().to_string()));
            }
            names.sort();
            assert_eq!(
                names,
                vec!["Alice-V2".to_string(), "Bob".to_string()],
                "use_record_position={use_record_position}"
            );
            let expected = if use_record_position {
                8192
            } else {
                MERGE_CHUNK_ROWS
            };
            assert_eq!(
                reader.base_batch_rows, expected,
                "use_record_position={use_record_position}"
            );
        }
    }

    /// The column is needed only to narrow rows to a window that has a start, as an incremental
    /// read does after the merge.
    #[tokio::test]
    async fn commit_time_is_read_only_for_a_range_bounded_below() {
        use crate::file_group::base_file::parquet::ParquetBaseFileReader;
        use arrow_schema::Schema;
        use hudi_test::QuickstartTripsTable;

        const BASE_COMMIT: &str = "20260408053032350";
        const LOG_COMMIT: &str = "20260408053037787";
        const BASE: &str =
            "city=sf/fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet";
        const LOG: &str =
            "city=sf/.fee86b18-67b1-4479-b517-075683aeb2d1-0_20260408053037787.log.1_0-27-73";

        let table_path = QuickstartTripsTable::V9Mor8I4UCommitTime.path_to_mor_avro();
        let (_, storage) =
            crate::file_group::reader_v2::harness::create_configs_and_storage(&table_path)
                .await
                .unwrap();
        let data_schema: SchemaRef = Arc::new(
            ParquetBaseFileReader::new(storage.clone())
                .get_schema(BASE)
                .await
                .unwrap(),
        );
        let requested: SchemaRef = Arc::new(Schema::new(
            ["id", "name", "age"]
                .iter()
                .map(|n| data_schema.field_with_name(n).unwrap().clone())
                .collect::<Vec<_>>(),
        ));

        let reads_commit_time = |range: Option<InstantRange>| {
            let mut reader_context = ReaderContext::empty();
            reader_context.latest_commit_time =
                crate::file_group::reader_v2::MAX_INSTANT_TIME.to_string();
            reader_context.merge_mode = "COMMIT_TIME_ORDERING".to_string();
            reader_context.instant_range = range;
            reader_context.table_config.insert(
                HudiTableConfig::OrderingFields.as_ref().to_string(),
                "ts".to_string(),
            );
            reader_context.rebuild_record_context("city=sf".to_string());
            reader_context.has_log_files = true;
            let reader = HoodieFileGroupReader::new(
                Arc::new(reader_context),
                storage.clone(),
                InputSplit::new(
                    Some(BASE.to_string()),
                    Some(BASE_COMMIT.to_string()),
                    vec![LOG.to_string()],
                    "city=sf".to_string(),
                ),
                ReaderParameters::default(),
                Some(data_schema.clone()),
                Some(requested.clone()),
            )
            .unwrap();
            reader
                .schema_handler
                .required_schema
                .as_ref()
                .expect("a merging read with a requested schema has a required schema")
                .column_with_name("_hoodie_commit_time")
                .is_some()
        };

        assert!(!reads_commit_time(None), "no range");
        assert!(
            !reads_commit_time(Some(InstantRange::up_to(LOG_COMMIT, "UTC"))),
            "a snapshot's end-only range"
        );
        assert!(
            reads_commit_time(Some(InstantRange::within_open_closed(
                BASE_COMMIT,
                LOG_COMMIT,
                "UTC"
            ))),
            "an incremental read's range, which has a start bound"
        );
        assert!(
            reads_commit_time(Some(InstantRange::exact_match([LOG_COMMIT], "UTC"))),
            "a range that admits by membership"
        );
    }
}
