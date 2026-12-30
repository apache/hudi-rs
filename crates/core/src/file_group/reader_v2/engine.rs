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

//! The merge-on-read file group reader.
//!
//! Mirrors Java's `org.apache.hudi.common.table.read.HoodieFileGroupReader`.
//! Reached from `file_group::reader::FileGroupReader` through [`super::adapter`].

use crate::Result;
use crate::config::table::BaseFileFormatValue;
use crate::error::CoreError;
use crate::file_group::base_file::hfile::HFileBaseFileReader;
use crate::file_group::base_file::parquet::{BinaryViews, ParquetBaseFileReader};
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

/// The top-level file group reader orchestrator.
///
/// Mirrors Java's `org.apache.hudi.common.table.read.HoodieFileGroupReader<T>`.
///
/// This is the main entry point for reading a file group. It:
/// 1. Accepts an `InputSplit` describing what to read (base file + log files)
/// 2. Creates the [`FileGroupReaderSchemaHandler`] from `data_schema` + `requested_schema`
/// 3. Creates base file iterators via storage
/// 4. Delegates log scanning + buffer creation to `FileGroupRecordBufferLoader`
/// 5. Merges base file records with log records via the buffer
/// 6. Projects output back to `requested_schema` via `OutputConverter`
///
/// ## Construction
///
/// Construct with [`HoodieFileGroupReader::new()`]; `FileGroupReader` does so
/// through `adapter`. `HoodieFileGroupReader::builder()` exists for tests only.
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
    /// Schema handler created in the constructor from `data_schema` +
    /// `requested_schema`, exactly like Java lines 119-121.
    /// Owns the `required_schema` used for base file projection and the
    /// `output_converter` used for final projection.
    schema_handler: FileGroupReaderSchemaHandler,

    // ── Strategy ───────────────────────────────────────────────────────
    /// Buffer loader: selects buffer impl + triggers log scan.
    record_buffer_loader: DefaultFileGroupRecordBufferLoader,

    // ── Mutable state (populated during read) ──────────────────────────
    // NOTE: the record buffer and base-file batches are not stored on the
    // reader — they are local to `init_record_iterators` and owned by the
    // returned `FileGroupMergeStream` for the rest of the read.
    /// Optional converter for projecting/transforming output records.
    /// Mirrors Java's `Option<UnaryOperator<T>> outputConverter`.
    output_converter: Option<Box<dyn OutputConverter>>,

    /// Read statistics accumulator.
    read_stats: HoodieReadStats,

    /// Stage-timing sink shared with the [`FileGroupMergeStream`] returned by
    /// [`Self::open`]. The streaming iterator
    /// owns the buffer once `open()` returns, so the merge-phase timings
    /// (final_merge_us, output_build_us) and the update-processor
    /// insert/update/delete counts are accumulated through this handle during
    /// iteration and drained back into [`Self::read_stats`] by [`Self::read`]
    /// after the stream is exhausted. Wrapped in `Arc<Mutex<…>>` because the FFI
    /// path requires the iterator to be `Send` (it is boxed into an
    /// `FFI_ArrowArrayStream`); the lock is taken once per emitted chunk, so the
    /// cost is negligible against the per-chunk merge work. The FFI path never
    /// reads these stats back — only `read()`-based callers do.
    stream_stats: StreamStatsHandle,

    /// Valid block instants from log scanning.
    valid_block_instants: Vec<String>,

    /// Columns of the merge schema left unread from the base file because
    /// neither the merge nor the output needs them, and filled with a stand-in
    /// (see [`stand_in_columns`]). Set after the log scan, before a merging
    /// read opens the base file.
    skip_base_columns: Vec<String>,

    /// The base file's footer, fetched alongside the log scan when a merging
    /// read defers opening its parquet base file until the scan is done, with
    /// the file's size. Taken by the open; `None` there means the open fetches
    /// it.
    prefetched_base_footer: Option<BaseFooter>,
    /// Rows per base batch. `MERGE_CHUNK_ROWS` unless the log scan settled on
    /// the vectorized position-based merge, whose per-batch work is a filter
    /// and a gather rather than a lookup per row, so the base is read in the
    /// caller's batch size (`hoodie.read.stream.batch_size`) as a base-only
    /// read would be, though never below `MERGE_CHUNK_ROWS`.
    base_batch_rows: usize,

    /// Converter for engine records to [`BufferedRecord`].
    /// Mirrors Java's `BufferedRecordConverter<T> bufferedRecordConverter`.
    buffered_record_converter: Option<Box<dyn BufferedRecordConverter>>,
    // NOTE: the optional parquet `RowFilter` builder lives on
    // `reader_context`, not this struct, so the same builder is
    // visible to (a) the base parquet read here, and (b) the parquet log
    // block decoder in `file_group::log_file::content::Decoder`. The gate
    // (CoW || mor_pk_safe) lives at the use sites; this file's gate is at
    // `base_file_source` below.
}

/// A parquet base file's footer and the file's size, fetched before it is
/// opened, with the first row group's output columns when they were fetched
/// too (see [`HoodieFileGroupReader::base_footer_prefetch`]).
type BaseFooter = (
    Arc<ParquetMetaData>,
    u64,
    Option<crate::file_group::base_file::parquet::SeededRowGroup>,
);

/// Rows per base batch handed to the merge, and therefore per merged chunk.
///
/// Load-bearing rather than cosmetic: merging a chunk is synchronous work on the
/// task that polls the stream, and its cost is linear in the chunk's rows. On
/// this machine, one merge of a 1024-row chunk against a 50k-key log map takes
/// 0.4-1.1 ms, and 5.7-6.1 ms once the merge map has spilled to disk; at 8192
/// rows those become 2.8 ms and ~40 ms. So the chunk size is what bounds how long
/// a single poll occupies its executor, and it is set here rather than inherited.
///
/// 1024 is what `parquet` already defaults to, so this pins today's behaviour
/// instead of changing it. Pinned because the bound is silent if it moves: a
/// larger default upstream would multiply the blocking above with nothing
/// failing. Measured by `spilled_merge_blocking_duration` (ignored; run with
/// `--release --ignored --nocapture`).
///
/// The vectorized position-based merge is the exception: it merges a base
/// batch with a filter and a gather, not a lookup per row, so a read that
/// settles on it uses the caller's batch size instead (`base_batch_rows`).
const MERGE_CHUNK_ROWS: usize = 1024;

/// Base-file read options carrying an optional pushdown predicate, and the
/// row-position column when the merge is by position.
///
/// The three base reads below differ only in projection, so both are attached in
/// one place — a read that silently lost the filter would return extra rows
/// rather than fail, which is the hard kind of bug to notice, and one that lost
/// the row-position column would fail in the buffer with the column named but
/// not the read that dropped it.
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

/// A base file as the merge consumes it: batches, plus the schema they carry.
///
/// The schema travels with the stream because a `Stream` has no `schema()` the
/// way a `RecordBatchReader` does, and the merge needs it before the first
/// batch arrives — to derive the merge schema, and to describe a base file that
/// yields no batches at all.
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

/// Whether a merge column can be left unread from the base file: a nullable
/// column is filled with nulls, a non-nullable string column with empty
/// strings. Either stands in only for a column nothing downstream reads.
fn can_stand_in(field: &arrow_schema::Field) -> bool {
    field.is_nullable()
        || matches!(
            field.data_type(),
            arrow_schema::DataType::Utf8 | arrow_schema::DataType::LargeUtf8
        )
}

/// `batch` in `schema`, with each `skipped` column replaced by its stand-in:
/// nulls when the field is nullable, empty strings when it is a non-nullable
/// string.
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

/// `schema` without the internal row-position column.
///
/// The column belongs to the base read and the position buffer; it is not the
/// table's, so it must not reach a caller. Every schema derived from a base
/// source's own schema goes through here.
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

    /// Create a new file group reader.
    ///
    /// Mirrors Java's `HoodieFileGroupReader(readerContext, storage, tablePath,
    /// latestCommitTime, dataSchema, requestedSchema, ...)` constructor.
    ///
    /// The constructor:
    /// 1. Creates a [`FileGroupReaderSchemaHandler`] from `data_schema` +
    ///    `requested_schema` (Java lines 119-121)
    /// 2. Calls `prepare_required_schema()` to compute the `required_schema`
    ///    (Java: automatic in `FileGroupReaderSchemaHandler` constructor, line 105)
    /// 3. Obtains the `output_converter` from the schema handler (Java line 122)
    ///
    /// # Arguments
    /// * `reader_context` — Engine context with merge mode, ordering fields, table config.
    /// * `storage` — Storage layer for reading base files and log files.
    /// * `input_split` — Describes what to read (base file path, log file paths, partition).
    /// * `reader_parameters` — Reader flags (use_record_position, emit_delete, etc.).
    /// * `data_schema` — Full table schema (what columns exist in the files).
    ///   Maps to Java's `dataSchema` / `tableSchema` parameter.
    /// * `requested_schema` — Column projection requested by the caller.
    ///   Maps to Java's `requestedSchema` parameter. `None` means all columns.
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

        // Mirrors Java lines 119-121:
        // readerContext.setSchemaHandler(
        //     new FileGroupReaderSchemaHandler(readerContext, dataSchema, requestedSchema, ...));
        //
        // When schemas are explicitly provided (direct construction / tests), create
        // a new handler. When they are not provided (FFI path via builder), use the
        // handler already on reader_context — which was populated by the FFI bridge
        // from the Avro JSON schemas passed through the Substrait proto.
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

        // `_hoodie_commit_time` matters only to a read whose window starts
        // somewhere (an incremental read): its caller narrows rows by the column
        // after the merge. The resolver always sets a range, and a snapshot
        // read's (an end bound at most) excludes nothing the slice holds, so
        // reading the column for it decodes a string per row for nothing.
        let has_instant_range = reader_context
            .instant_range
            .as_ref()
            .is_some_and(crate::timeline::selector::InstantRange::is_bounded_below);

        // Mirrors Java FileGroupReaderSchemaHandler constructor line 105:
        // this.requiredSchema = prepareRequiredSchema(this.deleteContext);
        //
        // Uses record_key_fields() (all key fields) instead of record_key_field()
        // (single) to support composite record keys in virtual-key mode.
        // Mirrors Java's getMandatoryFieldsForMerging() lines 250-258.
        let needs_merge = input_split.has_log_files() && !reader_context.skips_merge();
        schema_handler.prepare_required_schema(
            needs_merge,
            &reader_context.record_key_fields(),
            reader_context.ordering_field_names(),
            &reader_context.table_config,
            has_instant_range,
            &reader_context.merge_mode,
        )?;

        // Schema-on-read (InternalSchema) evolution is not supported in hudi-rs.
        // Java loads an InternalSchema from the `.schema` folder and
        // applies column renames / type changes through InternalSchema versioning
        // when `hoodie.schema.on.read.enable=true`. hudi-rs only implements
        // schema-on-write backward-compatible evolution, so silently honoring the
        // flag would risk misreading evolved data. Reject it loudly at the same
        // table-config chokepoint as the bootstrap gate below.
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

        // Bootstrap merge reordering is not yet supported in hudi-rs.
        // Java's prepareRequiredSchema() (lines 280-288) partitions fields into
        // meta and data columns and reorders them for bootstrap tables. Until
        // that is implemented, reject bootstrap merge at construction time.
        if reader_context.needs_bootstrap_merge {
            // Reachable via table state (bootstrap base files), so this is a
            // loud error rather than a panic.
            return Err(CoreError::Unsupported(format!(
                "Bootstrap merge is not yet supported in hudi-rs. \
                 Table at '{}' has bootstrap base files that require \
                 meta/data column reordering.",
                reader_context.table_path,
            )));
        }

        // Composite virtual keys ARE supported. With `hoodie.populate.meta.fields=false`
        // and a multi-field recordkey, `RecordContext::record_key_array` reconstructs the
        // full `field:val,field:val` merge key per row (mirroring Java
        // `KeyGenerator.constructRecordKey`) on BOTH the base and log sides, so records
        // sharing the first field but differing on a later one do not collide. See
        // `RecordContext::build_composite_record_key_array`.

        // Multi-field (composite) precombine/ordering keys ARE supported.
        // `RecordContext::new` splits a comma-separated `hoodie.table.precombine.field`
        // / `hoodie.table.ordering.fields` into `ordering_field_names`, and
        // `get_ordering_values` builds one `OrderingValue::Composite` per row from
        // the per-field scalars (compared lexicographically field-by-field, mirroring
        // Java `OrderingValues`). A field absent from a batch, an unsupported field
        // type, or a null component falls back to natural order — matching the scalar
        // path — so there is no silent first-field-only degradation.

        // Mirrors Java line 122:
        // this.outputConverter = readerContext.getSchemaHandler().getOutputConverter();
        let output_converter = schema_handler.get_output_converter();

        // Propagate the prepared schema_handler back onto a new reader_context
        // so downstream consumers (record buffer, log scanner) see the canonical
        // schema_handler with its stored DeleteContext. Mirrors Java's
        // `readerContext.setSchemaHandler(...)` — in Java the reader context is
        // mutable; in Rust we create a new Arc with the updated handler.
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

    /// Java-parity surface reached only by tests, including the harness, which drives
    /// the engine the way an FFI caller would; `FileGroupReader` goes through `adapter`.
    /// Create a builder for configuring the reader.
    #[cfg(test)]
    pub fn builder() -> HoodieFileGroupReaderBuilder {
        HoodieFileGroupReaderBuilder::default()
    }

    // =========================================================================
    // Main read API (mirrors Java's getClosableIterator / getBufferedRecordIterator)
    // =========================================================================

    /// The reader for this slice's base file format.
    ///
    /// Built per call rather than held: the format comes from the reader
    /// context, and constructing one is cheap next to reading a file.
    /// The reader for this slice's base file format. A parquet reader decodes
    /// binary columns as views when `binary_views` is set by the time it has
    /// chosen its options; see [`BinaryViews`].
    fn base_file_reader(
        &self,
        binary_views: Option<BinaryViews>,
    ) -> Result<std::sync::Arc<dyn BaseFileReader>> {
        // An unset format means the caller did not say; parquet is the default
        // base file format, and is what every non-metadata table uses here.
        let format = if self.reader_context.base_file_format.is_empty() {
            BaseFileFormatValue::Parquet
        } else {
            BaseFileFormatValue::from_str(&self.reader_context.base_file_format)?
        };
        // The shared factory refuses HFile, which is what keeps the legacy
        // reader from serving it; this reader has its own.
        if matches!(format, BaseFileFormatValue::HFile) {
            return Ok(std::sync::Arc::new(HFileBaseFileReader::new(
                self.storage.clone(),
            )));
        }
        if matches!(format, BaseFileFormatValue::Parquet) {
            let reader = self.parquet_base_file_reader();
            return Ok(std::sync::Arc::new(match binary_views {
                Some(views) => reader.with_binary_views(views),
                None => reader,
            }));
        }
        Ok(create_base_file_reader(&self.storage, &format)?)
    }

    /// The parquet base-file reader, carrying the page selector when the read
    /// has one. It needs no gate here: the reader honours it only beside a
    /// row-group selector, so a gate that withdraws that withdraws this too.
    fn parquet_base_file_reader(&self) -> ParquetBaseFileReader {
        let reader = ParquetBaseFileReader::new(self.storage.clone());
        match &self.reader_context.page_selector {
            Some(selector) => reader.with_page_selector(selector.clone()),
            None => reader,
        }
    }

    /// Stream the merged output.
    ///
    /// [`Self::read`] returns the whole file group as one batch, so peak memory
    /// tracks the base file. This reads the base file one bounded batch at a
    /// time instead (`MERGE_CHUNK_ROWS` rows, or the caller's batch size under
    /// the vectorized position-based merge), merging and emitting a chunk per
    /// batch.
    ///
    /// Demand-driven: nothing is merged until the consumer asks for it, so the
    /// memory this adds over the merge map is one chunk. The previous shape ran
    /// the merge on a blocking thread behind a depth-1 channel to get the same
    /// bound; a `Stream` has it by construction.
    ///
    /// Single-use: takes the output converter and, for MOR, moves the record
    /// buffer into the returned stream. Reading again needs a new reader.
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

    /// Read the file group and return the merged output as a single
    /// `RecordBatch`.
    ///
    /// Same merge as [`Self::open_stream`], collected into one batch. Both
    /// entry points merge the base a batch at a time and therefore return
    /// the same row sequence; this one just concatenates the chunks.
    /// Single-use, like [`Self::open_stream`].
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
        // Stage timing (perf harness): only the open, same as `open_stream` —
        // the decode happens lazily while `collect_into_one_batch` drives the
        // stream, so it lands in the merge loop rather than in `base_read_us`.
        let base = if self.input_split.has_log_files() {
            None
        } else {
            let prefetched = self.prefetched_base_footer.take();
            Some(profile_once!(
                self.read_stats.base_read_us,
                self.open_base_source(prefetched, true).await
            )?)
        };
        let batch = self
            .init_record_iterators(base)
            .await?
            .collect_into_one_batch()
            .await?;
        // The merge accumulated the merge-phase timings + insert/update/delete
        // counts into the shared `stream_stats` while `collect_into_one_batch`
        // drove it to exhaustion. Drain them back into `self.read_stats` so
        // `read_stats()`-based callers (fg-bench, tests, reader_v1) observe them.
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

    /// Fetch the base file's footer, for a merging read that opens its parquet
    /// base file only after the log scan. `None` when there is nothing to fetch.
    /// A failed fetch yields `None` and the open fetches the footer itself,
    /// reporting whatever goes wrong there.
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
        // The first row group's chunks of the columns the read will decode are
        // fetched as soon as the footer locates them, alongside the log scan
        // rather than after it. A merge by position decodes the caller's
        // columns whatever the scan decides about merge-only ones; a merge by
        // key also reads the merge columns (the record key, the ordering
        // field), which are fetched with them so the read stays one request. Only when the read pushes nothing down:
        // a pruned row group is never read, and under a row filter the output
        // columns of a row group are fetched only if some row passes it, so a
        // seed could fetch bytes the read never uses.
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
        // Spawned now on a multi-thread runtime: joined with the log scan on
        // one task, it would only progress while the scan waits, and the
        // scan's decode would hold back the chunk fetch the footer enables.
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

    /// Initialize record iterators: read base file + scan/merge log files,
    /// hand state to a [`FileGroupMergeStream`].
    ///
    /// Mirrors Java's `HoodieFileGroupReader.initRecordIterators()`. The
    /// fast path (no log files = CoW / empty) returns an `Eager` iterator
    /// over the base file source; the MOR path returns a `Buffered`
    /// iterator that drives `buffer.has_next() / buffer.next()` in chunks.
    ///
    /// ```text
    /// initRecordIterators()
    ///   └─ recordBufferLoader.getRecordBuffer(...)
    ///        → FileGroupMergeStream::new_buffered(...)
    /// ```
    /// Whether the base file is opened after the log scan rather than alongside it:
    /// a merging read with a known merge schema, so the scan can say which
    /// base columns the merge doesn't need.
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

            // The schema travels with the source, so it is known without
            // forcing a row-group decode. A log-only file group's source is
            // empty and carries the required schema.
            let merge_schema: SchemaRef = if let Some(rs) = &self.schema_handler.required_schema {
                rs.clone()
            } else {
                base_source_schema.clone()
            };

            let output_schema = post_projection_schema.unwrap_or(merge_schema);
            // Stage timing (perf harness): the Eager iterator accumulates
            // per-chunk output_build_us (concat is gone — each base batch flows
            // through the converter as its own chunk) into `stream_stats`, which
            // `read()` drains back into `self.read_stats`.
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
        // A base file read with no merge schema is opened alongside the scan,
        // and one opened after the scan fetches its footer alongside it, so
        // neither open is one more round trip after the scan's.
        // Callers open the base up front only for a slice without log files.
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
                let opened = self.open_base_source(prefetched, false).await?;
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

        // A deferred base file is opened now that the scan says which base
        // columns the merge can do without. A column is left unread only when
        // the output doesn't carry it either and no filter is evaluated on the
        // way, since a filter may read any merge column.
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

        // Anything this read expects that is quietly not done, said once, before
        // the rows come back looking unremarkable. Reported here rather than on
        // entry for two reasons: the scan has finished, so a position merge that
        // gave up partway through is visible (the buffer flips its own type when
        // it falls back, and nothing else records it); and every entry point goes
        // through here, so the streaming read is covered too — reporting from
        // `read()` alone left the streaming entry point silent.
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
            // The base source's schema is the parquet schema after projection,
            // plus the row-position column when merging by position — which is
            // the reader's own and never an output column.
            without_row_index(base_source_schema.clone())
        } else {
            // Log-only file group: peek at any non-delete log record's batch
            // (HashMap order is non-deterministic, so we must search all
            // entries — the first record could be a delete).
            // Find the first non-delete record's schema (`get_record()` returns
            // `None` for a delete tombstone).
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

        // Step 5: return the streaming iterator, which owns both the buffer and
        // the base source from here on; the reader's role ends. The source is
        // the iterator's rather than the buffer's because only its holder can
        // say when the base is exhausted, and because the base file is the one
        // part of the merge that has to be read rather than computed.
        log::debug!("[HoodieFileGroupReader] returning Buffered iterator");

        // Step 6: Hand the buffer to a Buffered streaming iterator. The
        // iterator owns the buffer and drives `has_next/next` per chunk; it
        // accumulates final_merge_us + output_build_us and the update-processor
        // insert/update/delete counts into the shared `stream_stats`, which
        // `read()` drains back into `self.read_stats` after the stream is
        // exhausted (mirrors Java, where StandardUpdateProcessor increments
        // HoodieReadStats during iteration). merge_map_peak_entries was already
        // recorded during the log scan; the iterator reads it off the buffer up
        // front (the buffer is moved into the iterator here).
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

    /// Is it safe to push the predicate into the BASE read of this split?
    ///
    /// Safe exactly when no log merge can change the predicate's outcome. Two
    /// ways that holds:
    ///   - the split carries no log files, so nothing merges and the base rows
    ///     are final; or
    ///   - the predicate references only record-key columns, which are immutable
    ///     across upserts, so the outcome survives the merge (`mor_pk_safe`).
    ///
    /// Mirrors Java's `SparkFileFormatInternalRowReaderContext
    /// .getSchemaAndFiltersForRead`, which branches on `getHasLogFiles()` and
    /// never on the table type: `allFilters` when there are no log files,
    /// `morFilters` when there are. The table type does not appear here either —
    /// a CoW slice has no log files, so it takes the first branch on its own.
    ///
    /// # Why the split and not `ReaderContext`
    ///
    /// [`ReaderContext::has_log_files`] is a different fact with a different
    /// source: it is set by whoever built the context, whereas
    /// [`InputSplit::log_file_paths`] is the split's own file list. Nothing
    /// derives one from the other, so gating on the context flag would rest a
    /// safety decision on a caller-supplied boolean. If it were ever false for a
    /// slice that does have logs, a non-PK predicate would reach the base read
    /// and drop rows the merge would have updated — silently, because a filter
    /// above the reader can only remove rows, never restore them.
    ///
    /// Using the split also keeps this in lock-step with
    /// [`Self::use_record_position`], which reads the same
    /// `input_split.has_log_files()`. The gate and the merge therefore cannot
    /// disagree about a split.
    ///
    /// # Why there is no bootstrap term, unlike Java
    ///
    /// Java has a third branch — `!getHasLogFiles && hasRowIndexField` selects
    /// `bootstrapSafeFilters` — because a bootstrap read pairs skeleton and data
    /// files by row position, and filters that physically drop records misalign
    /// that pairing. `has_bootstrap_base_file` reaches `ReaderContext` here and
    /// is consulted nowhere, so a bootstrap slice with
    /// `needs_bootstrap_merge == false` does arrive at this gate. It is still
    /// safe, for two independent reasons:
    ///
    /// 1. The positional mechanism here is the virtual `RowNumber` column, which
    ///    carries each row's TRUE physical position and stays correct under
    ///    row-group selection and `RowFilter` pushdown. Dropping rows cannot
    ///    shift it, which is exactly the failure Java's tier avoids by not
    ///    pushing.
    /// 2. The row-index column is requested only from
    ///    [`Self::use_record_position`], which returns false when the split has
    ///    no log files — so on the branch this gate widens, there is no
    ///    positional pairing to misalign at all.
    ///
    /// Anyone adding a bootstrap term should re-check both: lifting the
    /// `needs_bootstrap_merge` rejection in `new()` without revisiting this gate
    /// is how the Java hazard would arrive here.
    fn base_read_pushdown_is_safe(&self) -> bool {
        !self.input_split.has_log_files() || self.reader_context.mor_pk_safe
    }

    /// Whether this read should merge base + log records by base-file row
    /// position (rather than by record key). Mirrors Java
    /// `HoodieFileGroupReader`'s `setShouldMergeUseRecordPosition`:
    /// `useRecordPosition && !skipMerge && hasLogFiles && parquetBaseFile`.
    ///
    /// When true, the base file is read with a synthetic row-index column (see
    /// [`ROW_INDEX_TEMPORARY_COLUMN_NAME`]) so the position buffer can match
    /// base rows to log records by position.
    fn use_record_position(&self) -> bool {
        if !self.reader_parameters.use_record_position || self.reader_parameters.emit_delete {
            return false;
        }
        if !self.input_split.has_log_files() || self.input_split.base_file_path.is_none() {
            return false;
        }
        // Position merge needs the base file's commit time to validate log-block
        // position headers. Without it the loader falls back to key-based, so the
        // base read must not attach the row-index column either (keep the two
        // decisions in lock-step).
        if self.input_split.base_file_commit_time.is_none() {
            return false;
        }
        if self.reader_context.skips_merge() {
            return false;
        }
        // hudi-rs only reads parquet base files; guard defensively when the
        // format is explicitly set to something else. Shared with the loader's
        // buffer-selection gate so the row-index attachment and the buffer
        // choice cannot diverge.
        crate::file_group::reader_v2::buffer::loader::base_file_is_parquet(
            &self.reader_context.base_file_format,
        )
    }

    /// Open the base file as a stream of batches, with the schema they carry.
    ///
    /// One shape for every caller: the base file is read asynchronously, one
    /// bounded batch at a time, and the whole file is never resident. A caller
    /// that needs it as a single batch collapses it afterwards (`read()` does,
    /// via `collect_into_one_batch`) — that is a choice about chunking, not
    /// about what is safe to call from where.
    ///
    /// Returns an empty stream when the input split has no base file (log-only
    /// file group), and when the instant range excludes this base file: the
    /// range is a per-file decision, so it is settled here rather than by
    /// reading the file and discarding its rows.
    ///
    /// Mirrors Java's `HoodieFileGroupReader.makeBaseFileIterator()`.
    async fn base_file_source(&mut self) -> Result<BaseSource> {
        let prefetched = self.prefetched_base_footer.take();
        self.open_base_source(prefetched, false).await
    }

    /// [`Self::base_file_source`] with the footer prefetch, if any, already
    /// taken, so the open can run while the log scan holds the read stats.
    ///
    /// With `whole_row_groups`, for an eager read that nothing merges with, an
    /// unfiltered parquet read decodes a row group per batch, since the batches
    /// are joined into one anyway, and its binary values as views copied once.
    /// A filtered read keeps `base_batch_rows`: parquet widens a row selection
    /// to batch boundaries.
    async fn open_base_source(
        &self,
        prefetched: Option<BaseFooter>,
        whole_row_groups: bool,
    ) -> Result<BaseSource> {
        let Some(path) = self.input_split.base_file_path.clone() else {
            // Log-only file group — empty base. Use the required_schema
            // as the reported schema when available; otherwise an empty
            // schema (the buffer's reader_schema fallback handles schema
            // selection downstream).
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

        // gate parquet RowFilter pushdown on whether this read MERGES.
        //   No log files on this split: always safe (nothing merges). A CoW
        //        slice reaches the gate this way.
        //   Log files present: safe ONLY when every column referenced by the
        //        filter is a primary key (PKs are immutable across upserts, so
        //        the predicate outcome doesn't change post-merge —
        //        `reader_context.mor_pk_safe`, mirroring Java's
        //        `filterIsSafeForPrimaryKey`).
        //   Otherwise: drop the filter; the post-merge filter (Velox/Spark above
        //        the FG reader) evaluates the predicate after base+log merge.
        // ONE gate, bound once and shared by both mechanisms. Bound to a local
        // rather than called twice so the sharing is structural: an edit that
        // changes the condition for one can no longer leave the other behind,
        // and pruning is the one that must not be left behind — it drops rows
        // before the merge can see them.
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
            // Record the suppression. The gate and the selector are each correct
            // alone; what does not compose is the observability.
            // `row_group_selector_calls` exists to separate "ran and found
            // nothing" from "never installed", and a selector the gate refuses
            // is a third state that also reads zero calls. Counting it here
            // keeps that counter answerable.
            if self.reader_context.row_group_selector.is_some() {
                self.storage.read_volume().record_selector_suppressed();
                log::debug!(
                    "merging read with a non-PK predicate — skipping row-group \
                     pruning for base file '{path}' (post-merge filter still runs)"
                );
            }
            None
        };

        // The key predicate needs no such gate. It narrows *which blocks are read*
        // and the reader filters the records it brings back, so it cannot change the
        // merge's outcome the way a non-primary-key row filter can — and a format
        // that cannot seek ignores it and returns every row.
        let key_predicate = self.reader_context.key_predicate.clone();

        // Position-based merge: ask the base read for a synthetic row-index
        // column carrying each row's TRUE physical base-file position (a parquet
        // virtual RowNumber column — correct even under RowFilter pushdown). It
        // is kept on the base source so the position buffer can match base rows
        // to log records, then dropped by the buffer when it reconciles each
        // batch to the merge schema. The column is NOT added to
        // `required_schema`/`merge_schema` — only to the base source's physical
        // schema (`base_read_schema` = required + row-index).
        let use_position = self.use_record_position();

        // No projection schema → fall back to the unprojected helper (rare; FFI
        // always supplies a required_schema). It reads the file as one batch,
        // because its schema is only known once the file has been read, so the
        // instant-range decision below cannot be made before reading it.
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
                .base_file_reader(None)?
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

        // The instant range excludes whole base files, and the decision needs
        // only the file's commit instant, so it is made before opening rather
        // than by reading every row and dropping them.
        if !self.base_file_in_range()? {
            return Ok(BaseSource::empty(base_read_schema));
        }

        // Everything below the footer decides is chosen inside the open, so the
        // footer that answers the file's schema also serves the stream: one
        // footer fetch per base file rather than two.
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
        let binary_views = BinaryViews::default();
        let chosen_views = binary_views.clone();
        let choose =
            move |schemas: &crate::file_group::base_file::reader::FooterSchemas|
                  -> crate::storage::error::Result<BaseFileReadOptions> {
                // The footer's parquet schema, as `read_schema` gives it: the
                // timestamp-repair check below was written against that, not
                // against an embedded Arrow schema.
                let file_schema = &schemas.file;
                // Schema-evolution intersection (Java parity:
                // HoodieParquetFileFormatHelper.buildImplicitSchemaChangeInfo):
                //   1. diff footer schema vs required by name;
                //   2. ask parquet only for the INTERSECTION (in the file's own types);
                //   3. project to required per batch: null-fill added columns, cast
                //      promotions (float→double string-mediated so it is value-exact).
                // Step 3 is applied PER ROW-GROUP, so every base batch the merge
                // interleaves is already in `required_schema`.
                //
                // Intersection by *case-insensitive* name (Java/Spark resolve field
                // names case-insensitively). Project under the FILE's actual name+type
                // so the parquet reader finds the column; `project_batch_to_schema`
                // (also case-insensitive) then evolves each batch to
                // `required_schema`. A required column absent from the footer is
                // skipped here and null-filled downstream; an ambiguous footer
                // case-collision errors loudly.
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

                // Parquet evaluates a pushed predicate against the file's PHYSICAL
                // values, before `project_batch_to_schema` runs. Sound only while a
                // physical value means what its physical type says, which the
                // apache/hudi#18132 repair breaks: the file labels a tz-aware column
                // micros while the stored i64 is MILLIS, so a millis-semantics literal
                // reads those rows as 1970 and the filter drops rows that match. The
                // post-scan filter cannot restore them.
                //
                // `repair_risk_columns` was decided ONCE per scan from the table
                // schema and the predicate's own referenced columns, and is empty
                // unless the predicate touches a tz-aware millis column — so the
                // common scan never reaches the footer comparison and never loses
                // pushdown.
                //
                // The table side is `table_schema`, NOT `required_schema`: a filter
                // column absent from the projection is still decoded and still
                // misread, because a `RowFilter` builder derives its own
                // `ProjectionMask` from the parquet schema rather than from the
                // intersection.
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

                // ONE verdict, both consumers, withdrawn in one block: an edit to the
                // condition cannot leave the row-group selector behind, and pruning
                // is the one that must not be left behind — it drops rows before
                // anything downstream can see them.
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

                // The gated RowFilter and row-group selector are both threaded
                // through the intersection read. Only the SELECTOR skips IO: a
                // RowFilter decides per row once the predicate columns are decoded.
                // The filter builder resolves predicate columns by name and returns
                // None when any referenced column is absent — safe even for
                // evolved/added cols.
                let unfiltered =
                    row_filter.is_none() && row_group_selector.is_none() && key_predicate.is_none();
                let whole = schemas
                    .max_row_group_rows
                    .filter(|_| whole_row_groups && unfiltered);
                chosen_views.set(whole.is_some());
                Ok(
                    base_read_options(row_filter, row_group_selector, key_predicate, use_position)
                        .with_batch_size(whole.map_or(batch_rows, |rows| rows.max(1)))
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
            // Only a parquet base file is prefetched, and its reader takes the
            // footer directly. The prefetch learned the size if the split did
            // not carry it, so the open needs no lookup of its own either.
            Some((footer, size, seed)) => {
                self.parquet_base_file_reader()
                    .with_binary_views(binary_views)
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
                self.base_file_reader(Some(binary_views))?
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

    /// Whether this slice's base file is inside the read's instant range.
    ///
    /// A Hudi base file belongs to exactly one commit instant — encoded in its
    /// file name (`<fileId>_<writeToken>_<commit>.<ext>`) and surfaced as
    /// [`InputSplit::base_file_commit_time`]. So every row in the file shares
    /// that one instant, and the range test is a single per-file decision: keep
    /// the whole file or drop it.
    ///
    /// This mirrors the Java reader. `HoodieFileGroupReader` only applies
    /// `applyInstantRangeFilter` when `getInstantRange().isPresent()` (empty on a
    /// plain snapshot); inflight / rolled-back *base files* are otherwise excluded
    /// at the file-slice level by `HoodieTableFileSystemView`, never by a per-row
    /// `_hoodie_commit_time` test. The range here (set by the gluten adapter for a
    /// native snapshot read: instants <= latest completed) exists to exclude base
    /// files from inflight / rolled-back commits; log-block exclusion is handled
    /// separately in the log path via `valid_block_instants`, not here.
    ///
    /// Masking rows by the per-row `_hoodie_commit_time` *column* would be a
    /// fragile proxy: **virtual-key** tables
    /// (`hoodie.populate.meta.fields=false`) persist a NULL `_hoodie_commit_time`,
    /// so every base row would be masked out and the read would silently return
    /// 0 rows even though the file's own instant is in range.
    fn base_file_in_range(&self) -> Result<bool> {
        let Some(instant_range) = &self.reader_context.instant_range else {
            return Ok(true);
        };

        // Skip filtering for metadata table (mirrors Java line 356).
        if crate::util::path::is_metadata_table_path(&self.reader_context.table_path) {
            return Ok(true);
        }

        // Production: the FFI sets `base_file_commit_time`. Fall back to parsing it
        // from the base file name when unset (robustness / tests) so the per-file
        // decision still works.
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

    // NOTE: the FileGroupMergeStream owns the OutputConverter and applies
    // it per emitted chunk in its `Iterator::next()`. The reader's
    // `output_converter` field only lives up to
    // `open()`, which takes ownership and hands it to the iterator.

    /// Best-effort parse of a base file's commit instant from its path
    /// (`…/<fileId>_<writeToken>_<commit>.<ext>`). Fallback for when
    /// [`InputSplit::base_file_commit_time`] is unset (the FFI normally sets it).
    fn base_commit_time_from_path(path: &str) -> Option<String> {
        let file_name = path.rsplit('/').next().unwrap_or(path);
        file_name
            .parse::<crate::file_group::base_file::BaseFile>()
            .ok()
            .map(|bf| bf.commit_time)
    }

    /// Whether a base file's rows fall within `instant_range`, decided by the
    /// file's single commit instant.
    ///
    /// `None` (log-only slice, or an unparseable base-file name) → keep, matching
    /// the Java reader's default of not row-filtering a base read when it cannot
    /// be bounded.
    fn base_file_in_instant_range(
        base_file_commit_time: Option<&str>,
        instant_range: &crate::timeline::selector::InstantRange,
        timezone: &str,
    ) -> Result<bool> {
        match base_file_commit_time {
            // An unparseable commit instant (e.g. the short '001'-style instants some Hudi
            // write-path unit tests use) can't be datetime-bounded against the range. Fall
            // back to LEXICOGRAPHIC comparison, exactly matching the JVM reader -- which
            // compares instant strings (InstantComparison) and never parses. Hudi instants
            // are fixed-format numeric strings, so lexicographic order equals chronological
            // order; keeping the file unconditionally instead would admit rows Java excludes
            // (duplicates in incremental reads). Production commit instants always parse, so
            // this fallback is inert there.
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

    // =========================================================================
    // Setters (mirrors Java's mutable field assignments)
    // =========================================================================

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

    // =========================================================================
    // Accessors
    // =========================================================================

    /// Returns the read statistics collected during the read.
    /// Java-parity accessors; the adapter reads the stats it needs off the returned
    /// value.
    /// The stats this read accumulated.
    ///
    /// Complete after [`Self::read`], which folds the merge-phase counters back
    /// in once the merge is exhausted. **After [`Self::open_stream`] the
    /// merge-phase counters read zero** - `final_merge_us`, `output_build_us`,
    /// `merge_map_peak_entries` and the insert/update/delete counts accumulate
    /// into the shared `stream_stats` handle as the stream is consumed, and
    /// nothing folds them back, because the caller owns the stream and the
    /// reader cannot know when it ended. The scan-phase counters (log blocks,
    /// log records, corrupt blocks, rollbacks, base read) are populated on both
    /// paths.
    ///
    /// Worth stating because the gap is silent and reads as data: a streaming
    /// read of a fixture with five deletes reports `num_deletes: 0` while
    /// returning exactly the same rows as the eager read that reports five. No
    /// production caller reads these - only the test harness and the benchmark
    /// do - but that is precisely where a zero would be believed.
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

// =========================================================================
// Builder
// =========================================================================

/// Builder for `HoodieFileGroupReader`.
///
/// Reached only from the test harness today — `FileGroupReader` constructs the
/// engine directly through [`adapter`](super::adapter). Kept because the
/// harness is what drives the engine the way an FFI caller would, so it is the
/// only exercise of this construction path.
///
/// Mirrors Java's `HoodieFileGroupReader.Builder<T>`.
#[derive(Default)]
pub struct HoodieFileGroupReaderBuilder {
    reader_context: Option<Arc<ReaderContext>>,
    storage: Option<Arc<Storage>>,
    input_split: Option<InputSplit>,
    reader_parameters: ReaderParameters,
    data_schema: Option<SchemaRef>,
    requested_schema: Option<SchemaRef>,
    /// Set by `with_row_filter_builder`; copied onto a cloned reader_context
    /// at build time so the same builder is visible to base parquet reads
    /// (this file) and parquet log block decodes (`log_file::content`).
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

    /// install a parquet `RowFilter` builder.
    ///
    /// Whether the builder is actually used at scan time is gated by
    /// `base_read_pushdown_is_safe()`:
    /// - CoW table → always pushed
    /// - MOR table → pushed only if `mor_pk_safe` is true (see
    ///   [`Self::with_mor_pk_safe`])
    ///
    /// The builder is also visible to the parquet log block decoder via the
    /// same `reader_context` channel.
    ///
    /// Pair this with [`Self::with_repair_risk_columns`], or the repair guard is
    /// off and a base file mislabelling a predicate column over-drops rows.
    pub fn with_row_filter_builder(mut self, b: RowFilterBuilder) -> Self {
        self.row_filter_builder = Some(b);
        self
    }

    /// Install a row-group selector, pruning base reads from footer statistics.
    ///
    /// Routed onto `reader_context` exactly like
    /// [`Self::with_row_filter_builder`], and gated at scan time by the same
    /// `base_read_pushdown_is_safe()`. Setting one without the other is
    /// supported: they are independent mechanisms over the same predicate, and
    /// only this one avoids IO.
    pub fn with_row_group_selector(mut self, selector: RowGroupSelector) -> Self {
        self.row_group_selector = Some(selector);
        self
    }

    /// mark the pushed predicate as safe for MOR (i.e. it
    /// references only primary-key columns). When true, the row filter
    /// pushes into both base parquet files and parquet log blocks on MOR
    /// tables. When false (default), the filter pushes only on CoW.
    ///
    /// Compute via [`crate::file_group::predicate::PushedFilter::references_only_primary_keys`]
    /// (lives in the cpp crate via FFI) and pass the result here.
    pub fn with_mor_pk_safe(mut self, mor_pk_safe: bool) -> Self {
        self.mor_pk_safe = Some(mor_pk_safe);
        self
    }

    /// Arm the value-reinterpreting repair guard with the predicate columns the
    /// apache/hudi#18132 logical-type repair could make a pushed filter misread.
    ///
    /// Required alongside [`Self::with_row_filter_builder`] whenever the table may
    /// hold legacy base files labelling a tz-aware column micros while the stored
    /// i64 is millis. Left unset the guard is OFF and such a file over-drops rows —
    /// this is not a perf knob. Compute via
    /// [`crate::schema::batch_evolution::repair_risk_columns`]; the empty vec is the
    /// explicit "no column is at risk".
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

        // If the caller set a row_filter_builder or mor_pk_safe via the
        // builder API, copy them onto the reader_context. Clone-and-replace
        // mirrors the same pattern HoodieFileGroupReader::new() uses to
        // update the schema_handler on its reader_context.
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

    // the base-file instant-range decision is per-file (keyed on
    // `base_file_commit_time`), NOT per-row on the `_hoodie_commit_time` column —
    // so a virtual-key table (NULL commit-time column) is never wrongly dropped.
    #[test]
    fn base_file_in_instant_range_uses_file_commit_not_row_column() {
        // Range = up_to(latest) = (-INF, latest]  (the gluten snapshot cap).
        let latest = "20260710235017614";
        let range = InstantRange::up_to(latest, "UTC");

        // Valid base file at the latest completed commit → kept (inclusive end).
        // (Its rows' `_hoodie_commit_time` column is irrelevant here — could be NULL
        // for a virtual-key table; the decision is the file's own instant.)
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

    // An unparseable base-file commit instant (e.g. the short '001'-style instants some Hudi
    // write-path unit tests use) must not fail the read — it falls back to LEXICOGRAPHIC
    // comparison, matching the JVM reader's InstantComparison (string compare, never parses).
    // The fallback must both KEEP in-range instants and EXCLUDE out-of-range ones; an
    // unconditional keep would admit rows Java excludes (dups in incremental reads).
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

    /// As [`write_parquet_file`], but capping the row-group size so the file has
    /// several of them. A base file with one row group cannot tell a reader that
    /// keeps every group from one that keeps the first.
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

    /// Base file written at s1 {meta..., id:int, price:float}; required schema at
    /// s2 {id:long, price:double, tag:string?}: missing column null-filled, int
    /// widened, float→double value-exact. Mirrors Java's HoodieParquetFileFormatHelper.
    ///
    /// Runs against BOTH base-file source modes —
    /// Runs against the base source as the merge sees it and against its
    /// collapsed single-batch form — the shape `read()` merges — to prove the
    /// evolution is applied per row group and does not depend on how the base is
    /// chunked. The two outputs must be byte-identical.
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

        // The evolution is applied per row group, so draining the source and
        // concatenating must give the same rows as reading it whole would - the
        // property `read()` relies on now that it collects the merged chunks
        // rather than collapsing the base first.
        let dir = tmp.path().to_path_buf();
        let mut reader =
            test_file_group_reader_for_base_file(&dir, base_name, required.clone()).await;
        let streamed = drain_base_source(reader.base_file_source().await.unwrap()).await;
        assert_evolved(&streamed);
    }

    /// A base source feeding a position-based merge carries the row-position
    /// column, and one feeding a key-based merge does not.
    ///
    /// This is the join between the base read and the position buffer: the
    /// buffer looks the column up by name and errors when it is absent, so a
    /// read whose base source omits it cannot merge by position at all. Asserted
    /// on both the eager and streaming sources, which open the parquet file
    /// through different calls and could disagree.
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
        // Base file written with `ID` (uppercase); required schema asks for
        // `id`. A case-sensitive intersection drops `ID` from the parquet
        // projection, so the column is never read and `project_batch_to_schema`
        // null-fills `id` — silently discarding the real values. The whole base
        // read path must match names case-insensitively (gold/Spark behavior).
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

    // ════════════════════════════════════════════════════════════════════
    // builder routes `with_row_filter_builder` and
    // `with_mor_pk_safe` onto the shared `reader_context` so both the base
    // parquet read site (this file's `base_file_source`) and the
    // parquet log block decoder (`file_group::log_file::content::Decoder`)
    // see the same gating decision.
    //
    // Pure builder-state tests — they exercise the builder plumbing without
    // actually executing a read. End-to-end integration is covered by the
    // FFI-level tests + the lake-loader functional benchmark.
    // ════════════════════════════════════════════════════════════════════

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

    /// A split that merges: one base file and one log file. The gate reduces to
    /// `mor_pk_safe` only on a split like this — with no log files it is open
    /// whatever `mor_pk_safe` says, so a PK-safety assertion made on a bare
    /// split would pass without testing anything.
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

    /// A MOR slice with no log files does not merge, so the predicate is safe to
    /// push whatever `mor_pk_safe` says. Parameterized over both values so the
    /// "does it merge" rule is shown to be independent of PK safety.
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

    /// The split rule must not weaken the real MOR case: with log files present
    /// the merge can supersede or delete a base row, so a non-PK-safe predicate
    /// still may not be pushed.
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

    /// Three rows, one per row group. A selector keeping only the first must
    /// leave the read with that row group's row and no other -- and the volume
    /// counters must show that the other two were never scanned, which is the
    /// difference between pruning and filtering.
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

    /// The same selector on a slice that merges, with a predicate that is not
    /// primary-key-safe. Pruning would drop base rows before the merge could
    /// update them into a match, so the gate refuses it -- and counts the
    /// refusal, because a suppressed selector otherwise reads as "no caller ever
    /// installed one": both are zero calls.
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

    /// The same merging slice with a primary-key-safe predicate: the gate opens,
    /// so the selector runs. Pairs with the case above -- same file, same
    /// selector, opposite outcome from `mor_pk_safe` alone.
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

    /// A selector with no opinion reads the whole file -- but the call is still
    /// counted, which is what separates "ran and found nothing" from "never
    /// installed".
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

    // Bootstrap base files are rejected loudly at reader construction.
    // `needs_bootstrap_merge = true` (set when the table has bootstrap base files
    // requiring meta/data column reordering) must surface as CoreError::Unsupported
    // from HoodieFileGroupReader::new, not a silent wrong-data read or a panic.
    // The gate lives just after prepare_required_schema (this file, ~line 264).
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

    // Schema-on-read (InternalSchema) is rejected loudly at reader
    // construction. `hoodie.schema.on.read.enable=true` in table_config must
    // surface as CoreError::Unsupported rather than being silently ignored
    // (silent-wrong-data risk: InternalSchema evolution would be misread).
    // The gate lives just after prepare_required_schema (this file, ~line 264),
    // alongside the bootstrap gate. The FgReaderCase harness has no table_config
    // injection field, so this is asserted as a unit test at the gate's layer.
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
        // Composite virtual keys (virtual keys + a multi-field record key)
        // are supported — `RecordContext::record_key_array` reconstructs the full
        // `field:val,field:val` merge key per row on both sides, so construction
        // must succeed rather than erroring `CoreError::Unsupported`.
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
        // Multi-field (comma-separated) precombine is supported: RecordContext splits
        // it into ordering_field_names and get_ordering_values builds a composite
        // ordering value per row — no silent first-field-only degradation, so
        // construction must accept it.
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

    /// A merged chunk is bounded, and the bound is the reader's, not the base
    /// file's layout.
    ///
    /// Merging a chunk is synchronous work on the task that polls the stream and
    /// its cost is linear in the chunk's rows, so an unbounded chunk is an
    /// unbounded poll. The fixture puts 5000 rows in a single row group: if the
    /// chunk followed the file's layout, one chunk would carry all 5000 and one
    /// poll would do five times the work `MERGE_CHUNK_ROWS` allows for.
    ///
    /// The direct assertion on the option is deliberate. The bound currently
    /// agrees with what `parquet` defaults to, so no output-level test can tell
    /// the pin from the default — but a caller that passed a larger batch size
    /// through here (making `hoodie.read.stream.batch_size` effective on the
    /// merge path, say) would multiply every poll's cost, and this is what says
    /// so out loud. The vectorized position-based merge, whose cost per batch is
    /// a filter and a gather, is the one exception, and the open makes it
    /// (`base_batch_rows`), not these options.
    #[tokio::test(flavor = "multi_thread")]
    async fn test_a_merged_chunk_is_bounded_by_the_readers_own_batch_size() {
        // Every argument combination must carry the pin: the position-merge
        // read (row-index column attached) and the filtered read bound their
        // polls by the same argument as the plain one, so a refactor that
        // branched the builder per arm must not lose it on any branch.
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

    /// Build a reader over a base file plus one real log file, so the read
    /// takes the Buffered (merge) path rather than the Eager one. The reader
    /// schema is the single `_hoodie_record_key` column, which is enough to
    /// decode the shipped log fixtures and extract keys on both sides.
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
        // Set on purpose: the knob sizes base-file-only slices and slices under
        // the vectorized position-based merge, and has NO effect on a key-based
        // merge. The chunk assertions in the test below are what hold that,
        // rather than a one-off measurement.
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

    /// The chunk bound on the path it exists for: a slice WITH log files.
    ///
    /// `test_a_merged_chunk_is_bounded_by_the_readers_own_batch_size` above
    /// drives the Eager (base-only) arm, so it pins the option and the base
    /// read but never the Buffered state machine. This one merges a 5000-row
    /// single-row-group base against a real delete-block log file, so every
    /// chunk it observes came out of `merge_base_batch`: a state machine that
    /// coalesced source batches, or a base read that lost the bound only on
    /// the merge route, fails here and nowhere else.
    ///
    /// The fixture's delete keys are trips UUIDs and the base keys are
    /// synthetic, so nothing matches: every base row survives, the drain has
    /// nothing to emit, and the chunk cadence is exactly what the machine
    /// produced. `hoodie.read.stream.batch_size=8192` is set in the reader
    /// config on purpose — the knob must have no effect on a key-based merge.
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

    /// Every row group of the base file reaches the output, on both entry
    /// points.
    ///
    /// `read()` collapses the base to one batch before merging, and a collapse
    /// that kept only the first row group would return fewer rows and raise
    /// nothing — the exact shape of silent data loss this path must not have.
    /// No other test can see it: every base file elsewhere in the suite fits in
    /// a single row group, so keeping one group and keeping all of them look
    /// identical. The stream side asserts more than one chunk, which is what
    /// proves the fixture really has several groups.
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

    /// An eager, unfiltered read of a log-free base file decodes one batch per row group,
    /// with buffers sized to the largest row group rather than to the file. A filtered one
    /// keeps merge-sized chunks.
    #[tokio::test(flavor = "multi_thread")]
    async fn eager_base_source_decodes_a_row_group_per_batch_unless_filtered() {
        use arrow_array::cast::AsArray;
        use arrow_array::types::Int32Type;

        let tmp = tempfile::tempdir().unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            false,
        )]));
        let ids: Vec<i32> = (0..2500).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::Int32Array::from(ids.clone()))],
        )
        .unwrap();
        let base_name = "groups.parquet";
        let group_rows = MERGE_CHUNK_ROWS + 176;
        write_parquet_file_in_row_groups(tmp.path(), base_name, &batch, group_rows);
        let drain = |source: BaseSource| async move {
            source
                .batches
                .map(|b| b.unwrap())
                .collect::<Vec<RecordBatch>>()
                .await
        };

        let eager = test_file_group_reader_for_base_file(tmp.path(), base_name, schema.clone())
            .await
            .open_base_source(None, true)
            .await
            .unwrap();
        let batches = drain(eager).await;
        let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(sizes, [group_rows, group_rows, 2500 - 2 * group_rows]);
        let mut got: Vec<i32> = Vec::new();
        for batch in &batches {
            let values = batch.column(0).as_primitive::<Int32Type>().values();
            assert!(
                values.inner().capacity() < 2 * group_rows * 4,
                "{}",
                values.inner().capacity()
            );
            got.extend(values.iter());
        }
        assert_eq!(got, ids);

        let mut filtered =
            test_file_group_reader_for_base_file(tmp.path(), base_name, schema.clone()).await;
        let mut context = (*filtered.reader_context).clone();
        context.row_filter_builder = Some(make_row_filter_builder());
        filtered.reader_context = Arc::new(context);
        let batches = drain(filtered.open_base_source(None, true).await.unwrap()).await;
        assert!(batches.iter().all(|b| b.num_rows() <= MERGE_CHUNK_ROWS));
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            ids.len()
        );
    }

    /// The eager, unfiltered read of whole row groups copies each binary value
    /// once, into a buffer of the exact size; a filtered or merging read
    /// decodes binary values directly.
    #[tokio::test(flavor = "multi_thread")]
    async fn eager_base_source_copies_binary_values_once_unless_filtered() {
        use arrow_array::cast::AsArray;

        let tmp = tempfile::tempdir().unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
            arrow_schema::Field::new("bytes", arrow_schema::DataType::Binary, true),
        ]));
        let rows = 2500;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int32Array::from_iter_values(0..rows)),
                Arc::new(arrow_array::BinaryArray::from_iter_values(
                    (0..rows).map(|i| vec![i as u8; 20 + (i % 30) as usize]),
                )),
            ],
        )
        .unwrap();
        let base_name = "bytes.parquet";
        write_parquet_file_in_row_groups(tmp.path(), base_name, &batch, rows as usize);
        let read = |whole: bool, filtered: bool| {
            let (dir, schema) = (tmp.path(), schema.clone());
            async move {
                let mut reader = test_file_group_reader_for_base_file(dir, base_name, schema).await;
                if filtered {
                    let mut context = (*reader.reader_context).clone();
                    context.row_filter_builder = Some(make_row_filter_builder());
                    reader.reader_context = Arc::new(context);
                }
                let source = reader.open_base_source(None, whole).await.unwrap();
                source
                    .batches
                    .map(|b| b.unwrap())
                    .collect::<Vec<RecordBatch>>()
                    .await
            }
        };
        let exact = |batches: &[RecordBatch]| {
            batches.iter().all(|b| {
                let bytes = b.column(1).as_binary::<i32>();
                bytes.values().capacity() < bytes.value_data().len() + 64
            })
        };

        let eager = read(true, false).await;
        assert_eq!(eager, [batch]);
        assert!(exact(&eager), "the eager read copies binary values once");
        assert!(
            !exact(&read(false, false).await),
            "a merging read decodes them"
        );
        let filtered = read(true, true).await;
        assert!(filtered.iter().all(|b| b.num_rows() <= MERGE_CHUNK_ROWS));
        assert!(!exact(&filtered), "a filtered read decodes them");
    }

    /// The streaming path must return exactly what the single-batch one does.
    /// It merges the base file a row group at a time instead of whole, which is
    /// a memory and chunking difference, not a data one — so any divergence in
    /// the rows is a bug rather than a tradeoff.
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

        // Row content, not just a count. Counting alone passes for a stream that
        // returns the right number of wrong rows, which is the failure a merge
        // rewrite actually produces. Sorted, because the two entry points chunk
        // the base differently and Hudi promises no row order.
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

    /// A `ts > threshold` row filter that normalises the column to NANOSECONDS
    /// from its own DECLARED unit — the shape an engine's timestamp comparison
    /// takes when it reconciles a literal against the column type parquet reports.
    /// Counts its own invocations, so a test can assert the filter was never even
    /// built rather than inferring it from rows.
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
                // Scale the raw i64 to nanos using the unit the column DECLARES.
                // That declaration is precisely what a mislabelled file gets wrong,
                // so the scaling inherits the lie.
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

    /// Write a two-row base file whose `ts` column is DECLARED with `declared_unit`
    /// while its values are always the millisecond counts above. When
    /// `declared_unit` is micros this is the apache/hudi#18132 shape: the label is
    /// a lie and the repair has to reinterpret it on read.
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

    /// THE REGRESSION. The file declares `ts` as tz-aware micros while the stored
    /// i64s are MILLIS, so a nanos-normalised predicate reads them as 1970 and
    /// `ts > 2020-01-01` matches nothing. The post-scan filter cannot restore the
    /// rows the scan already dropped.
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

    /// The other half of the rule. Same values and predicate, but the file declares
    /// the unit it actually uses, so no repair applies and pushdown must survive —
    /// otherwise the guard is a blanket regression on every well-formed table.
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

    /// The narrowing. A file mislabels `ts`, but the predicate reads `other`, so
    /// nothing the predicate touches is misread and pushdown must be kept. Without
    /// the per-column scoping this file would lose pushdown for a predicate the
    /// repair cannot affect.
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

    /// The unarmed gate. Same mislabelled file and same predicate column, but gate 1
    /// reported nothing at risk — the case of every table Spark wrote with micros.
    /// The per-file check must not run at all, so pushdown survives.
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

    /// The table side of gate 2 is the TABLE schema, not the projection. A pushed
    /// predicate reads its columns whether or not they were projected, because the
    /// `RowFilter` builder derives its own `ProjectionMask` from the parquet schema.
    /// Here `ts` is mislabelled and absent from `required_schema`; reading the
    /// projection instead of the table schema would find nothing and push anyway.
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

    /// A withdrawal takes the row-group selector with it, and is counted on both
    /// counters: `row_group_selector_suppressed` so the existing "installed but
    /// never passed down" question stays answerable, and
    /// `pushdown_suppressed_by_repair` so its cause is separable from a
    /// merge-gate refusal.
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

    /// The row-filter-only case, which `row_group_selector_suppressed` structurally
    /// cannot see: no selector was ever installed, so that counter stays zero while
    /// pushdown was still withdrawn.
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

    /// The base of a slice that settles on the vectorized position-based merge
    /// is read in the caller's batch size, and a key-based merge keeps the
    /// `MERGE_CHUNK_ROWS` bound, with the same rows either way.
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

    /// A merging read adds `_hoodie_commit_time` to what it reads only when its
    /// range starts somewhere, as an incremental read's does. A snapshot's
    /// range, an end bound at most, leaves the column out when the output does
    /// not ask for it.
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
