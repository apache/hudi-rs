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
//! File encoders for engines that own output paths and commit publication.

use std::collections::HashMap;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Schema, SchemaRef};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::{ArrowColumnChunk, ArrowColumnWriter, compute_leaves};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;

use crate::Result;
use crate::bloom::{BloomFilterConfig, BloomFilterType, RecordKeyFooter};
use crate::config::HudiConfigs;
use crate::config::table::HudiTableConfig::PopulatesMetaFields;
use crate::error::CoreError;
use crate::file_group::log_file::writer::LogFileWriter;
use crate::file_group::log_file::{BlockMetadataKey, BlockType};
use crate::metadata::meta_field::MetaField;
use crate::metadata::table::column_stats::{ColumnRangeStats, column_ranges_from_parquet_metadata};
use crate::util::concurrency::{cpu_job_slots, run_cpu_job_groups, run_cpu_jobs};

/// One encoded Parquet base file or the unframed Parquet data for a log block.
#[derive(Debug)]
pub struct EncodedFile {
    pub(super) bytes: Vec<u8>,
    num_records: usize,
    pub(super) column_ranges: Option<Vec<ColumnRangeStats>>,
}

impl EncodedFile {
    /// The encoded Parquet bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Take ownership of the encoded Parquet bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    /// Number of rows encoded.
    pub fn num_records(&self) -> usize {
        self.num_records
    }

    /// Footer column ranges, if requested.
    pub fn column_ranges(&self) -> Option<&[ColumnRangeStats]> {
        self.column_ranges.as_deref()
    }

    pub(super) fn into_log_block(mut self, instant: &str, schema_json: &str) -> Self {
        self.bytes = LogFileWriter::write_log_block(
            BlockType::ParquetData,
            HashMap::from([
                (BlockMetadataKey::InstantTime, instant.to_owned()),
                (BlockMetadataKey::Schema, schema_json.to_owned()),
            ]),
            &self.bytes,
        );
        self
    }
}

/// Incrementally write physical Arrow batches as one Parquet base file or log block's data.
///
/// Supply the Hudi metadata columns required by the table. The writer buffers
/// the output bytes and the current row group. The caller owns the destination
/// and commit publication.
///
/// # Example
/// ```
/// use std::sync::Arc;
///
/// use arrow_array::{Int32Array, RecordBatch};
/// use hudi_core::write::ParquetFileWriter;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let batch = RecordBatch::try_from_iter([(
///     "id",
///     Arc::new(Int32Array::from(vec![1, 2])) as arrow_array::ArrayRef,
/// )])?;
/// let mut writer = ParquetFileWriter::for_base_file(batch.schema())
///     .with_resolved_options([("hoodie.populate.meta.fields", "false")])
///     .build()?;
/// writer.write(&batch)?;
/// let file = writer.finish()?;
/// let destination = tempfile::NamedTempFile::new()?;
/// std::fs::write(destination.path(), file.bytes())?;
/// # Ok(())
/// # }
/// ```
pub struct ParquetFileWriter {
    writer: Option<ArrowWriter<Vec<u8>>>,
    schema: SchemaRef,
    key_footer: Option<RecordKeyFooter>,
    collect_column_ranges: bool,
}

/// Configures a [`ParquetFileWriter`] for a base file or a data log block.
pub struct ParquetFileWriterBuilder {
    schema: SchemaRef,
    configs: HudiConfigs,
    collect_column_ranges: bool,
    kind: ParquetFileKind,
}

enum ParquetFileKind {
    BaseFile,
    LogBlock,
}

impl ParquetFileWriterBuilder {
    fn new(schema: SchemaRef, kind: ParquetFileKind) -> Self {
        Self {
            schema,
            configs: HudiConfigs::new(crate::config::util::empty_options()),
            collect_column_ranges: false,
            kind,
        }
    }

    /// Set the resolved table and write options. Defaults are used for absent options.
    pub fn with_resolved_options<I, K, V>(mut self, options: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        self.configs = HudiConfigs::new(options);
        self
    }

    /// Collect column ranges from the Parquet footer when the writer finishes.
    pub fn with_column_ranges(mut self, enabled: bool) -> Self {
        self.collect_column_ranges = enabled;
        self
    }

    /// Build the Parquet writer with the selected kind and options.
    ///
    /// # Errors
    /// Returns an error if the physical schema cannot be encoded as Parquet or if a base
    /// file schema is missing required columns when `hoodie.populate.meta.fields` is enabled.
    pub fn build(self) -> Result<ParquetFileWriter> {
        let bloom = match self.kind {
            ParquetFileKind::BaseFile => {
                if self.configs.get_or_default(PopulatesMetaFields).into() {
                    for name in MetaField::field_names() {
                        if self.schema.column_with_name(name).is_none() {
                            return Err(CoreError::Write(format!(
                                "Parquet base file schema is missing required metadata column '{name}'"
                            )));
                        }
                    }
                }
                base_file_bloom_filter_config(&self.configs)
            }
            ParquetFileKind::LogBlock => None,
        };
        ParquetFileWriter::with_bloom(
            self.schema,
            parquet_writer_props(&self.configs),
            bloom,
            self.collect_column_ranges,
        )
    }
}

impl ParquetFileWriter {
    /// Configure a base-file writer, including a record-key Bloom filter when enabled.
    pub fn for_base_file(schema: SchemaRef) -> ParquetFileWriterBuilder {
        ParquetFileWriterBuilder::new(schema, ParquetFileKind::BaseFile)
    }

    /// Configure a writer for the Parquet data in a log block.
    ///
    /// Pass the finished bytes and the block header to
    /// [`LogFileWriter::write_log_block`] to frame the block.
    pub fn for_log_block(schema: SchemaRef) -> ParquetFileWriterBuilder {
        ParquetFileWriterBuilder::new(schema, ParquetFileKind::LogBlock)
    }

    fn with_bloom(
        schema: SchemaRef,
        properties: WriterProperties,
        bloom: Option<BloomFilterConfig>,
        collect_column_ranges: bool,
    ) -> Result<Self> {
        Ok(Self {
            writer: Some(new_parquet_writer(&schema, properties)?),
            schema,
            key_footer: bloom.as_ref().map(RecordKeyFooter::new),
            collect_column_ranges,
        })
    }

    /// Write one batch. The caller may release its input after the call.
    ///
    /// # Errors
    /// An encoding error invalidates the file.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let mut writer = self.writer.take().ok_or_else(invalidated_writer)?;
        if let Some(footer) = self.key_footer.as_mut() {
            add_record_keys(footer, batch)?;
        }
        writer.write(batch)?;
        self.writer = Some(writer);
        Ok(())
    }

    /// Estimated encoded size in bytes, including the current row group and excluding the footer.
    ///
    /// Returns zero after a failed write invalidates the writer.
    pub fn estimated_size(&self) -> usize {
        self.writer.as_ref().map_or(0, |writer| {
            writer
                .bytes_written()
                .saturating_add(writer.in_progress_size())
        })
    }

    /// Finalize the file and return its bytes and statistics.
    ///
    /// # Errors
    /// Returns an error if no rows were written, encoding previously failed, or the footer
    /// cannot be written.
    pub fn finish(self) -> Result<EncodedFile> {
        self.finish_parquet(true)
    }

    pub(super) fn finish_parquet(self, require_rows: bool) -> Result<EncodedFile> {
        let writer = self.writer.ok_or_else(invalidated_writer)?;
        if require_rows && writer.in_progress_rows() == 0 && writer.flushed_row_groups().is_empty()
        {
            return Err(CoreError::Write(
                "cannot finish an empty Parquet file".into(),
            ));
        }
        let (file, _) = writer.into_serialized_writer()?;
        finish_parquet_file(
            file,
            self.key_footer,
            self.schema.as_ref(),
            self.collect_column_ranges,
        )
    }
}

fn invalidated_writer() -> CoreError {
    CoreError::Write("Parquet writer is invalid after a write error".into())
}

fn new_parquet_writer(
    schema: &SchemaRef,
    properties: WriterProperties,
) -> Result<ArrowWriter<Vec<u8>>> {
    Ok(ArrowWriter::try_new_with_options(
        Vec::new(),
        schema.clone(),
        super::variant::writer_options(schema.as_ref(), properties)?,
    )?)
}

/// Default max base-file size (Java `hoodie.parquet.max.file.size` = 120 MiB).
pub(crate) const DEFAULT_MAX_FILE_SIZE_BYTES: i64 = 120 * 1024 * 1024;
/// Resolve the base-file size limit for both staged and table writes.
pub(super) fn max_parquet_file_size(configs: &HudiConfigs) -> i64 {
    configs
        .get_raw("hoodie.parquet.max.file.size")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(DEFAULT_MAX_FILE_SIZE_BYTES)
        .max(1)
}

/// Default record size estimate used for insert splits.
pub(crate) const DEFAULT_RECORD_SIZE_ESTIMATE: i64 = 1024;

/// The parquet codec `hoodie.parquet.compression.codec` names, zstd when it
/// is unset. An unrecognized supplied name warns and falls back to zstd.
///
/// The default is zstd rather than Java's gzip, at level 1: a rewrite encodes
/// every row of the file groups it touches, and level 1 compresses nearly as
/// tightly as level 3 for much less CPU.
fn parquet_compression(codec: Option<&str>) -> parquet::basic::Compression {
    use parquet::basic::{Compression, GzipLevel, ZstdLevel};
    let zstd = Compression::ZSTD(ZstdLevel::try_new(1).unwrap_or_default());
    let Some(codec) = codec else {
        return zstd;
    };
    match codec.to_ascii_lowercase().as_str() {
        "zstd" => zstd,
        "uncompressed" | "none" => Compression::UNCOMPRESSED,
        "snappy" => Compression::SNAPPY,
        "gzip" | "gz" => Compression::GZIP(GzipLevel::try_new(6).unwrap_or_default()),
        "lz4" => Compression::LZ4,
        "lz4_raw" => Compression::LZ4_RAW,
        "brotli" => Compression::BROTLI(Default::default()),
        _ => {
            log::warn!(
                "hoodie.parquet.compression.codec={codec} is not a known Parquet compression codec; using zstd. Supported values are zstd, snappy, gzip (gz), lz4, lz4_raw, brotli, and uncompressed (none)"
            );
            zstd
        }
    }
}

/// Parquet `WriterProperties` resolved from `hoodie.parquet.*` configs, for a
/// writer that does not have its rows yet: row groups are cut at the row count
/// that fits `hoodie.parquet.block.size` at the record size estimate.
pub(crate) fn parquet_writer_props(
    configs: &HudiConfigs,
) -> parquet::file::properties::WriterProperties {
    writer_props_at_row_size(configs, DEFAULT_RECORD_SIZE_ESTIMATE as usize)
}

/// [`parquet_writer_props`] for a file of `batches`: row groups are cut at the
/// row count that fits `hoodie.parquet.block.size` at the average size of these
/// rows. `hoodie.copyonwrite.record.size.estimate` replaces the average when it
/// is set.
///
/// A row count rather than parquet's own byte limit, since the columns of a
/// file with a byte limit cannot be encoded side by side (see
/// [`encodes_in_one_job`]).
pub(crate) fn parquet_writer_props_for(
    configs: &HudiConfigs,
    batches: &[RecordBatch],
) -> parquet::file::properties::WriterProperties {
    let row_size = average_row_size(batches, is_dictionary_enabled(configs));
    writer_props_at_row_size(configs, row_size)
}

/// Whether base files are written with dictionary encoding
/// (`hoodie.parquet.dictionary.enabled`), which is the default.
fn is_dictionary_enabled(configs: &HudiConfigs) -> bool {
    configs
        .get_raw("hoodie.parquet.dictionary.enabled")
        .is_none_or(|value| value.eq_ignore_ascii_case("true"))
}

/// The average size of a row of `batches` in bytes, at least 1. With
/// dictionary encoding, leaves out the meta columns that hold one value in a
/// whole file, which then take next to no space. Without it every row stores
/// them in full.
fn average_row_size(batches: &[RecordBatch], dictionary_enabled: bool) -> usize {
    let one_value_per_file = [
        MetaField::CommitTime,
        MetaField::PartitionPath,
        MetaField::FileName,
    ];
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    let bytes: usize = batches
        .iter()
        .flat_map(|batch| batch.schema_ref().fields().iter().zip(batch.columns()))
        .filter(|(field, _)| {
            !dictionary_enabled
                || !one_value_per_file
                    .iter()
                    .any(|meta| meta.as_ref() == field.name())
        })
        .map(|(_, column)| array_size(column.as_ref()))
        .sum();
    (bytes / rows.max(1)).max(1)
}

/// The bytes an array's own rows take, where it may be a slice of a larger one.
/// Arrow's `get_slice_memory_size` counts all the values of a sliced list, and
/// none of the bytes a view points to.
fn array_size(array: &dyn Array) -> usize {
    let list_size = |values: &ArrayRef, start: usize, end: usize| {
        array_size(values.slice(start, end - start).as_ref())
    };
    let offsets_size = size_of::<i32>() * array.len();
    match array.data_type() {
        DataType::Utf8View => {
            let values = array.as_string_view().iter().flatten();
            offsets_size + values.map(str::len).sum::<usize>()
        }
        DataType::BinaryView => {
            let values = array.as_binary_view().iter().flatten();
            offsets_size + values.map(<[u8]>::len).sum::<usize>()
        }
        DataType::Struct(_) => {
            let columns = array.as_struct().columns();
            columns.iter().map(|c| array_size(c.as_ref())).sum()
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.offsets();
            let (start, end) = (offsets[0] as usize, offsets[list.len()] as usize);
            offsets_size + list_size(list.values(), start, end)
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let offsets = list.offsets();
            let (start, end) = (offsets[0] as usize, offsets[list.len()] as usize);
            offsets_size + list_size(list.values(), start, end)
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let offsets = map.offsets();
            let (start, end) = (offsets[0] as usize, offsets[map.len()] as usize);
            let entries: ArrayRef = std::sync::Arc::new(map.entries().clone());
            offsets_size + list_size(&entries, start, end)
        }
        DataType::FixedSizeList(_, _) => array_size(array.as_fixed_size_list().values().as_ref()),
        _ => array
            .to_data()
            .get_slice_memory_size()
            .unwrap_or_else(|_| array.get_array_memory_size()),
    }
}

/// The writer properties with row groups of `hoodie.parquet.block.size` bytes
/// at `row_size` bytes a row, or at `hoodie.copyonwrite.record.size.estimate`
/// when it is set.
fn writer_props_at_row_size(
    configs: &HudiConfigs,
    row_size: usize,
) -> parquet::file::properties::WriterProperties {
    use parquet::file::properties::WriterProperties;

    let options = configs.as_options();
    let page_size = options
        .get("hoodie.parquet.page.size")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(1024 * 1024)
        .max(1);
    let block_size = options
        .get("hoodie.parquet.block.size")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(DEFAULT_MAX_FILE_SIZE_BYTES)
        .max(1);
    let record_size = options
        .get("hoodie.copyonwrite.record.size.estimate")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(row_size as i64)
        .max(1);
    let max_row_group_rows = ((block_size / record_size) as usize).max(1);
    let compression = parquet_compression(
        options
            .get("hoodie.parquet.compression.codec")
            .map(String::as_str),
    );

    let builder = WriterProperties::builder()
        .set_compression(compression)
        .set_dictionary_enabled(is_dictionary_enabled(configs))
        .set_data_page_size_limit(page_size)
        .set_dictionary_page_size_limit(page_size)
        .set_max_row_group_row_count(Some(max_row_group_rows));
    // Reading the key field list only fails for an unparsable value, and a
    // record key field list is split on commas, so it parses whatever it holds.
    let record_key_fields =
        crate::keygen::record_key::configured_record_key_fields(configs).unwrap_or_default();
    without_dictionary_for_record_keys(builder, &record_key_fields).build()
}

/// Turn dictionary encoding off for the columns that hold one value per
/// record: `_hoodie_record_key`, `_hoodie_commit_seqno`, and the record key
/// field when the key is a single field. A dictionary of such a column is
/// probed and grown for every value until it outgrows its page, and is then
/// abandoned for the plain encoding these columns start with instead.
fn without_dictionary_for_record_keys(
    mut builder: parquet::file::properties::WriterPropertiesBuilder,
    record_key_fields: &[String],
) -> parquet::file::properties::WriterPropertiesBuilder {
    use parquet::schema::types::ColumnPath;
    for column in [MetaField::RecordKey, MetaField::CommitSeqno] {
        builder = builder.set_column_dictionary_enabled(ColumnPath::from(column.as_ref()), false);
    }
    if let [field] = record_key_fields {
        let path = field.split('.').map(str::to_string).collect();
        builder = builder.set_column_dictionary_enabled(ColumnPath::new(path), false);
    }
    builder
}

/// The record-key bloom filter a base file footer carries, sized as Java's
/// `HoodieFileWriterFactory#createBloomFilter` does. Off unless
/// `hoodie.parquet.bloom.filter.enabled` is true or the index type is a bloom
/// index: the record index locates keys without it, and hashing every key
/// costs a large share of a bulk load.
pub(crate) fn base_file_bloom_filter_config(configs: &HudiConfigs) -> Option<BloomFilterConfig> {
    let populates_meta_fields: bool = configs.get_or_default(PopulatesMetaFields).into();
    let options = configs.as_options();
    let enabled = options
        .get("hoodie.parquet.bloom.filter.enabled")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        || options
            .get("hoodie.index.type")
            .is_some_and(|v| v.contains("BLOOM"));
    if !populates_meta_fields || !enabled {
        return None;
    }
    let defaults = BloomFilterConfig::default();
    let positive_int = |key: &str, default: i32| {
        options
            .get(key)
            .and_then(|v| v.parse::<i32>().ok())
            .filter(|v| *v > 0)
            .unwrap_or(default)
    };
    Some(BloomFilterConfig {
        filter_type: options
            .get("hoodie.bloom.index.filter.type")
            .and_then(|v| BloomFilterType::parse(v))
            .unwrap_or(defaults.filter_type),
        num_entries: positive_int("hoodie.index.bloom.num_entries", defaults.num_entries),
        fpp: options
            .get("hoodie.index.bloom.fpp")
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| *v > 0.0 && *v < 1.0)
            .unwrap_or(defaults.fpp),
        max_entries: positive_int(
            "hoodie.bloom.index.filter.dynamic.max.entries",
            defaults.max_entries,
        ),
    })
}

/// A parquet file with fewer cells than this is encoded as one job: its
/// columns are too small to be worth handing out one by one.
const PARALLEL_ENCODE_MIN_CELLS: usize = 1 << 16;

/// A file whose full row groups hold fewer rows than this is also encoded as
/// one job: each column of a row group would be a job too small to pay for
/// handing it out.
const PARALLEL_ENCODE_MIN_ROWS_PER_ROW_GROUP: usize = 8192;

/// Full row groups of at least this many bytes are encoded column by column
/// however few rows they hold: wide rows make up for their number.
const PARALLEL_ENCODE_MIN_BYTES_PER_ROW_GROUP: usize = 8 * 1024 * 1024;

/// At most this many leaf column writers are live at once in a file encoded
/// column by column. Each holds its column's encoded pages until its row
/// group is appended, so a schema with many leaves gets fewer row groups in
/// flight; a schema of up to 1,024 leaves still gets two.
const PARALLEL_ENCODE_MAX_LIVE_LEAF_WRITERS: usize = 2048;

/// Whether the file is written by `ArrowWriter` in one job. Besides small
/// files and small row groups, that covers a byte limit on row groups and
/// content-defined chunking, which cut row groups and pages by what was
/// encoded and so cannot be cut up front.
fn encodes_in_one_job(
    props: &parquet::file::properties::WriterProperties,
    rows: usize,
    fields: usize,
    row_size: usize,
) -> bool {
    let max_rows = props.max_row_group_row_count().unwrap_or(usize::MAX).max(1);
    let row_group_rows = rows.min(max_rows);
    props.max_row_group_bytes().is_some()
        || props.content_defined_chunking().is_some()
        || rows * fields < PARALLEL_ENCODE_MIN_CELLS
        || (row_group_rows < PARALLEL_ENCODE_MIN_ROWS_PER_ROW_GROUP
            && row_group_rows.saturating_mul(row_size) < PARALLEL_ENCODE_MIN_BYTES_PER_ROW_GROUP)
}

/// How many row groups may be encoding or waiting to be appended at once:
/// enough that, with the front one done and waiting to be appended, the rest
/// still have a job for every core, within the leaf writer budget, and never
/// fewer than two so that encoding goes on while a row group is appended.
fn encode_window(slots: usize, fields: usize, leaves: usize) -> usize {
    (slots.div_ceil(fields.max(1)) + 1)
        .min(PARALLEL_ENCODE_MAX_LIVE_LEAF_WRITERS / leaves.max(1))
        .max(2)
}

/// Encode batches to parquet bytes with pre-resolved properties. With `bloom`,
/// the footer also carries the bloom filter and range of the batches'
/// `_hoodie_record_key`s. With `collect_ranges`, the file's column ranges come
/// back with the bytes.
///
/// Row groups are cut where `ArrowWriter` cuts them and hold the same pages;
/// each column of a row group is encoded as a job of its own, so a file's
/// columns encode side by side on the cores other files leave idle. Only a
/// few row groups are encoding or waiting to be appended at a time, so the
/// writers and encoded chunks held at once do not grow with the file.
pub(crate) async fn encode_parquet(
    props: parquet::file::properties::WriterProperties,
    bloom: Option<BloomFilterConfig>,
    batches: Vec<RecordBatch>,
    collect_ranges: bool,
) -> Result<EncodedFile> {
    let schema = batches
        .first()
        .ok_or_else(|| CoreError::Write("no batches to encode".to_string()))?
        .schema();
    let max_rows = props.max_row_group_row_count().unwrap_or(usize::MAX).max(1);
    let num_fields = schema.fields().len();
    let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
    let meta_column = parquet::schema::types::ColumnPath::from(MetaField::FileName.as_ref());
    let row_size = average_row_size(&batches, props.dictionary_enabled(&meta_column));
    if encodes_in_one_job(&props, rows, num_fields, row_size) {
        // `ArrowWriter` cuts row groups by a byte limit from the whole batches.
        let cut_by_rows = props.max_row_group_bytes().is_none();
        let encode = move || {
            let mut writer = ParquetFileWriter::with_bloom(schema, props, bloom, collect_ranges)?;
            if cut_by_rows {
                write_by_row_group(&mut writer, &batches, max_rows)?;
            } else {
                for batch in &batches {
                    writer.write(batch)?;
                }
            }
            writer.finish_parquet(false)
        };
        return run_cpu_jobs(vec![encode])
            .await?
            .pop()
            .ok_or_else(|| CoreError::Write("parquet file was not encoded".to_string()));
    }
    let (file, column_writers) = new_parquet_writer(&schema, props)?.into_serialized_writer()?;
    let mut leaves_per_field = vec![0usize; num_fields];
    for leaf in 0..file.schema_descr().num_columns() {
        leaves_per_field[file.schema_descr().get_column_root_idx(leaf)] += 1;
    }
    let fields = schema.fields().clone();
    let row_groups = split_into_row_groups(&batches, max_rows)
        .into_iter()
        .enumerate()
        .map(move |(index, row_group)| -> Result<Vec<_>> {
            let mut writers = column_writers.create_column_writers(index)?.into_iter();
            Ok(fields
                .iter()
                .enumerate()
                .map(|(column, field)| {
                    let encode = ColumnEncode {
                        writers: writers.by_ref().take(leaves_per_field[column]).collect(),
                        field: field.clone(),
                        arrays: row_group
                            .iter()
                            .map(|batch| batch.column(column).clone())
                            .collect(),
                    };
                    move || encode.run()
                })
                .collect())
        });
    let window = encode_window(
        cpu_job_slots(),
        num_fields,
        file.schema_descr().num_columns(),
    );
    let file = run_cpu_job_groups(row_groups, window, file, append_row_group).await?;
    let finish = move || {
        let footer = bloom
            .map(|config| record_key_footer(&config, &batches))
            .transpose()?;
        finish_parquet_file(file, footer, &schema, collect_ranges)
    };
    run_cpu_jobs(vec![finish])
        .await?
        .pop()
        .ok_or_else(|| CoreError::Write("parquet file was not assembled".to_string()))
}

/// Writes `batches` in slices that each end where a row group of `max_rows`
/// rows ends. `ArrowWriter` cuts them at the same rows, but nests a call for
/// every row group a batch spans, which can overflow the stack.
fn write_by_row_group(
    writer: &mut ParquetFileWriter,
    batches: &[RecordBatch],
    max_rows: usize,
) -> Result<()> {
    let mut rows = 0;
    for batch in batches {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let len = (batch.num_rows() - offset).min(max_rows - rows);
            writer.write(&batch.slice(offset, len))?;
            offset += len;
            rows = (rows + len) % max_rows;
        }
    }
    Ok(())
}

fn append_row_group(
    file: &mut SerializedFileWriter<Vec<u8>>,
    columns: Vec<Vec<ArrowColumnChunk>>,
) -> Result<()> {
    let mut row_group = file.next_row_group()?;
    for chunk in columns.into_iter().flatten() {
        chunk.append_to_row_group(&mut row_group)?;
    }
    row_group.close()?;
    Ok(())
}

fn finish_parquet_file(
    mut file: SerializedFileWriter<Vec<u8>>,
    key_footer: Option<RecordKeyFooter>,
    schema: &Schema,
    collect_ranges: bool,
) -> Result<EncodedFile> {
    if let Some(footer) = key_footer {
        for (key, value) in footer.finish() {
            file.append_key_value_metadata(KeyValue::new(key.to_string(), value));
        }
    }
    let metadata = file.finish()?;
    let num_records = usize::try_from(metadata.file_metadata().num_rows())
        .map_err(|e| CoreError::Write(format!("invalid parquet row count: {e}")))?;
    let column_ranges =
        collect_ranges.then(|| column_ranges_from_parquet_metadata(&metadata, schema));
    Ok(EncodedFile {
        // The footer is written, so taking the buffer leaves nothing to flush.
        bytes: std::mem::take(file.inner_mut()),
        num_records,
        column_ranges,
    })
}

/// The slices of `batches` that make up each row group of at most `max_rows`
/// rows, cut as `ArrowWriter` cuts them.
fn split_into_row_groups(batches: &[RecordBatch], max_rows: usize) -> Vec<Vec<RecordBatch>> {
    let mut row_groups = Vec::new();
    let mut current = Vec::new();
    let mut rows = 0;
    for batch in batches {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let len = (batch.num_rows() - offset).min(max_rows - rows);
            current.push(batch.slice(offset, len));
            offset += len;
            rows += len;
            if rows == max_rows {
                row_groups.push(std::mem::take(&mut current));
                rows = 0;
            }
        }
    }
    if !current.is_empty() {
        row_groups.push(current);
    }
    row_groups
}

/// One top-level column of one row group, with the writers of its leaves.
struct ColumnEncode {
    writers: Vec<ArrowColumnWriter>,
    field: arrow_schema::FieldRef,
    arrays: Vec<ArrayRef>,
}

impl ColumnEncode {
    fn run(mut self) -> Result<Vec<ArrowColumnChunk>> {
        for array in &self.arrays {
            let leaves = compute_leaves(self.field.as_ref(), array)?;
            if leaves.len() != self.writers.len() {
                return Err(CoreError::Write(format!(
                    "column '{}' has {} leaf columns for {} writers",
                    self.field.name(),
                    leaves.len(),
                    self.writers.len()
                )));
            }
            for (writer, leaf) in self.writers.iter_mut().zip(&leaves) {
                writer.write(leaf)?;
            }
        }
        self.writers
            .into_iter()
            .map(|writer| writer.close().map_err(CoreError::from))
            .collect()
    }
}

fn record_key_footer(
    config: &BloomFilterConfig,
    batches: &[RecordBatch],
) -> Result<RecordKeyFooter> {
    let mut footer = RecordKeyFooter::new(config);
    for batch in batches {
        add_record_keys(&mut footer, batch)?;
    }
    Ok(footer)
}

fn add_record_keys(footer: &mut RecordKeyFooter, batch: &RecordBatch) -> Result<()> {
    let field = MetaField::RecordKey.as_ref();
    let keys = batch
        .column_by_name(field)
        .ok_or_else(|| CoreError::Write(format!("base file batch is missing '{field}'")))?;
    let keys = arrow::compute::cast(keys, &arrow_schema::DataType::Utf8)?;
    for key in keys.as_string::<i32>() {
        footer.add(key.ok_or_else(|| CoreError::Write(format!("'{field}' cannot be null")))?)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int32Array, StringArray};
    use arrow_schema::{Field, TimeUnit};
    use bytes::Bytes;
    use object_store::memory::InMemory;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use url::Url;

    use super::*;
    use crate::file_group::log_file::log_block::LogBlockContent;
    use crate::file_group::log_file::reader::LogFileReader;
    use crate::storage::Storage;
    use crate::timeline::selector::InstantRange;

    fn batch() -> RecordBatch {
        RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![Some(2), None, Some(5)])) as ArrayRef,
        )])
        .unwrap()
    }

    #[test]
    fn test_parquet_file_writer_is_send() {
        fn assert_send<T: Send>() {}
        assert_send::<ParquetFileWriter>();
    }

    #[test]
    fn test_encode_parquet_base_file_returns_rows_and_footer_statistics() -> Result<()> {
        let batch = batch();
        let mut writer = ParquetFileWriter::for_base_file(batch.schema())
            .with_resolved_options([
                ("hoodie.populate.meta.fields", "false"),
                ("hoodie.parquet.compression.codec", "uncompressed"),
            ])
            .with_column_ranges(true)
            .build()?;
        let initial_size = writer.estimated_size();
        writer.write(&batch.slice(0, 1))?;
        assert!(writer.estimated_size() > initial_size);
        writer.write(&batch.slice(1, 2))?;
        let encoded = writer.finish()?;
        assert_eq!(encoded.num_records(), 3);
        let ranges = encoded.column_ranges().unwrap();
        assert_eq!(ranges[0].column_name, "value");
        assert_eq!(ranges[0].null_count, 1);
        let mut reader =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(encoded.into_bytes()))?.build()?;
        assert_eq!(reader.next().unwrap()?, batch);
        assert!(reader.next().is_none());
        Ok(())
    }

    #[test]
    fn test_base_file_writer_preserves_bloom_filter_and_key_range() -> Result<()> {
        let keys = Arc::new(StringArray::from(vec!["z", "k", "a"])) as ArrayRef;
        let batch = RecordBatch::try_from_iter(
            MetaField::field_names()
                .into_iter()
                .map(|name| (name, keys.clone())),
        )?;
        let mut writer = ParquetFileWriter::for_base_file(batch.schema())
            .with_resolved_options([("hoodie.index.type", "GLOBAL_BLOOM")])
            .build()?;
        writer.write(&batch.slice(0, 2))?;
        writer.write(&batch.slice(2, 1))?;
        let encoded = writer.finish()?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(encoded.into_bytes()))?;
        let footer = reader
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .unwrap();
        let value = |key: &str| {
            footer
                .iter()
                .find(|entry| entry.key == key)
                .and_then(|entry| entry.value.as_deref())
        };
        assert!(value("org.apache.hudi.bloomfilter").is_some_and(|value| !value.is_empty()));
        assert_eq!(value("hoodie_min_record_key"), Some("a"));
        assert_eq!(value("hoodie_max_record_key"), Some("z"));
        Ok(())
    }

    #[test]
    fn test_base_file_writer_refuses_to_finish_after_a_write_error() -> Result<()> {
        let mut writer = ParquetFileWriter::for_base_file(MetaField::schema())
            .with_resolved_options([("hoodie.index.type", "BLOOM")])
            .build()?;
        assert!(
            writer
                .write(&batch())
                .unwrap_err()
                .to_string()
                .contains("_hoodie_record_key")
        );
        assert!(writer.finish().is_err());
        Ok(())
    }

    #[test]
    fn test_base_file_writer_requires_metadata_when_enabled_without_bloom() {
        let error = ParquetFileWriter::for_base_file(batch().schema())
            .build()
            .err()
            .unwrap();
        assert!(error.to_string().contains("_hoodie_commit_time"), "{error}");
    }

    #[test]
    fn test_file_writer_rejects_empty_output() -> Result<()> {
        let batch = batch();
        let mut base = ParquetFileWriter::for_base_file(batch.schema())
            .with_resolved_options([("hoodie.populate.meta.fields", "false")])
            .build()?;
        base.write(&batch.slice(0, 0))?;
        let log = ParquetFileWriter::for_log_block(batch.schema()).build()?;
        for writer in [base, log] {
            let error = writer.finish().unwrap_err();
            assert!(error.to_string().contains("empty Parquet file"), "{error}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_encode_parquet_log_block_uses_caller_instant() -> Result<()> {
        let instant = "20260807223530452";
        let batch = batch();
        let mut writer = ParquetFileWriter::for_log_block(batch.schema())
            .with_resolved_options([("hoodie.parquet.compression.codec", "snappy")])
            .build()?;
        writer.write(&batch)?;
        let encoded = writer.finish()?;
        assert_eq!(encoded.num_records(), 3);
        assert!(encoded.column_ranges().is_none());
        let parquet =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(encoded.bytes()))?;
        assert_eq!(
            parquet.metadata().row_group(0).column(0).compression(),
            parquet::basic::Compression::SNAPPY
        );
        let log_bytes = LogFileWriter::write_log_block(
            BlockType::ParquetData,
            HashMap::from([
                (BlockMetadataKey::InstantTime, instant.to_owned()),
                (BlockMetadataKey::IsPartial, "false".to_owned()),
                (
                    BlockMetadataKey::Schema,
                    r#"{"type":"record","name":"Test","fields":[{"name":"value","type":["null","int"]}]}"#
                        .to_owned(),
                ),
            ]),
            encoded.bytes(),
        );

        let hudi_configs = Arc::new(HudiConfigs::new(crate::config::util::empty_options()));
        let storage = Storage::new_with_object_store(
            Url::parse("engine://bucket/warehouse").unwrap(),
            Arc::new(InMemory::new()),
            hudi_configs.clone(),
        );
        let path = ".group_20260807223530452.log.1_0-1-1";
        storage.put_file(path, log_bytes).await?;
        let mut reader = LogFileReader::new(hudi_configs, storage, path).await?;
        let blocks = reader
            .read_all_blocks(&InstantRange::up_to(instant, "local"))
            .await?;
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].block_type, BlockType::ParquetData);
        assert_eq!(blocks[0].header[&BlockMetadataKey::InstantTime], instant);
        assert_eq!(blocks[0].header[&BlockMetadataKey::IsPartial], "false");
        let LogBlockContent::Records(records) = &blocks[0].content else {
            panic!("expected a Parquet data block");
        };
        assert_eq!(records.concat_data_batches(batch.schema())?, batch);
        Ok(())
    }

    #[tokio::test]
    async fn test_encode_parquet_base_file_rejects_missing_batches() {
        assert!(
            encode_parquet(WriterProperties::default(), None, Vec::new(), false)
                .await
                .is_err()
        );
    }

    /// The ranges that come back with the bytes are the ones a reader of the
    /// file's footer works out.
    #[tokio::test]
    async fn test_write_parquet_bytes_returns_the_ranges_its_footer_holds() -> Result<()> {
        use arrow::array::{
            BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array, Int64Array,
            TimestampMicrosecondArray,
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("long", DataType::Int64, true),
            Field::new("text", DataType::Utf8, false),
            Field::new("double", DataType::Float64, true),
            Field::new("all_null", DataType::Int32, true),
            Field::new(
                "at",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
            Field::new("amount", DataType::Decimal128(10, 2), false),
            Field::new("flag", DataType::Boolean, false),
            Field::new("day", DataType::Date32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(5),
                    None,
                    Some(-3),
                    Some(9),
                    None,
                ])),
                Arc::new(StringArray::from(vec!["m", "a", "z", "k", "b"])),
                Arc::new(Float64Array::from(vec![
                    Some(1.5),
                    Some(-2.5),
                    None,
                    Some(0.0),
                    Some(7.25),
                ])),
                Arc::new(Int32Array::from(vec![None::<i32>; 5])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![3_000_000, 1_000_000, 2, 9, 4])
                        .with_timezone("UTC"),
                ),
                Arc::new(
                    Decimal128Array::from(vec![10_100_i128, -250, 10_300, 0, 1])
                        .with_precision_and_scale(10, 2)?,
                ),
                Arc::new(BooleanArray::from(vec![true, false, true, true, false])),
                Arc::new(Date32Array::from(vec![20_000, 19_000, 21_000, 20_500, 1])),
            ],
        )?;
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let encoded = encode_parquet(props, None, vec![batch], true).await?;
        let bytes = encoded.bytes;
        let ranges = encoded.column_ranges.expect("ranges were asked for");
        assert_eq!(ranges.len(), 8);
        let from_bytes =
            crate::metadata::table::column_stats::column_ranges_from_parquet_bytes(&bytes)?;
        assert_eq!(format!("{ranges:?}"), format!("{from_bytes:?}"));

        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            bytes::Bytes::from(bytes),
        )?;
        assert_eq!(reader.metadata().num_row_groups(), 3);
        assert_eq!(reader.metadata().file_metadata().num_rows(), 5);
        Ok(())
    }

    /// Encoding column by column writes, byte for byte, the file `ArrowWriter`
    /// writes from the same batches.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_write_parquet_bytes_matches_arrow_writer_bytes() -> Result<()> {
        use arrow::array::{Int32Array, Int64Array, ListArray, StructArray};
        use arrow::datatypes::Float32Type;
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let inner = vec![
            Arc::new(Field::new("a", DataType::Int32, true)),
            Arc::new(Field::new("b", DataType::Utf8, false)),
        ];
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("text", DataType::Utf8, true),
            Field::new("vector", DataType::List(item), true),
            Field::new("pair", DataType::Struct(inner.clone().into()), false),
        ]));
        let batch = |start: usize, rows: usize| -> Result<RecordBatch> {
            let range = start..start + rows;
            let pair = StructArray::from(vec![
                (
                    inner[0].clone(),
                    Arc::new(Int32Array::from_iter(
                        range.clone().map(|i| (i % 7 != 0).then_some(i as i32)),
                    )) as ArrayRef,
                ),
                (
                    inner[1].clone(),
                    Arc::new(StringArray::from_iter_values(
                        range.clone().map(|i| format!("b{}", i % 13)),
                    )) as ArrayRef,
                ),
            ]);
            Ok(RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(
                        range.clone().map(|i| i as i64),
                    )),
                    Arc::new(StringArray::from_iter(
                        range
                            .clone()
                            .map(|i| (i % 5 != 0).then(|| format!("text-{i}"))),
                    )),
                    Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(
                        range.clone().map(|i| {
                            (i % 11 != 0).then(|| {
                                (0..i % 4).map(|j| Some((i + j) as f32)).collect::<Vec<_>>()
                            })
                        }),
                    )),
                    Arc::new(pair),
                ],
            )?)
        };
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(12_000))
            .set_data_page_size_limit(4096)
            .set_compression(parquet::basic::Compression::SNAPPY)
            .build();
        // One file large enough to encode its columns as separate jobs, with
        // row groups that end inside a batch, and one small enough not to.
        let large = vec![batch(0, 25_000)?, batch(25_000, 1)?, batch(25_001, 14_999)?];
        let small = vec![batch(0, 10)?, batch(10, 90)?];
        assert!(40_000 * schema.fields().len() >= PARALLEL_ENCODE_MIN_CELLS);
        for (batches, row_groups) in [(large, 4), (small, 1)] {
            let written = assert_encodes_like_arrow_writer(&props, batches, None).await?;
            assert_eq!(written, row_groups);
        }
        Ok(())
    }

    /// `columns` Int64 columns after a `_hoodie_record_key` column.
    fn record_key_batch(columns: usize, rows: usize) -> Result<RecordBatch> {
        use arrow::array::Int64Array;
        let mut fields = vec![Field::new(
            MetaField::RecordKey.as_ref(),
            DataType::Utf8,
            false,
        )];
        fields.extend((0..columns).map(|c| Field::new(format!("c{c}"), DataType::Int64, false)));
        let mut arrays: Vec<ArrayRef> = vec![Arc::new(StringArray::from_iter_values(
            (0..rows).map(|r| format!("key{r}")),
        ))];
        arrays.extend((0..columns as i64).map(|c| {
            Arc::new(Int64Array::from_iter_values(
                (0..rows as i64).map(|r| r * c % 977),
            )) as ArrayRef
        }));
        Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?)
    }

    /// A file with many more row groups than are encoded at a time comes out
    /// byte for byte as `ArrowWriter` writes it, with the same record key
    /// footer and column ranges, whether its row groups are large enough to
    /// encode column by column or so small (1,024 row groups of 64 rows) that
    /// the file is encoded as one job.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_write_parquet_bytes_with_many_row_groups_matches_arrow_writer_bytes() -> Result<()>
    {
        for (columns, row_groups, rows_per_group, one_job) in
            [(8, 64, 8192, false), (32, 1024, 64, true)]
        {
            let rows = row_groups * rows_per_group;
            let batch = record_key_batch(columns, rows)?;
            let props = parquet::file::properties::WriterProperties::builder()
                .set_max_row_group_row_count(Some(rows_per_group))
                .build();
            assert_eq!(encodes_in_one_job(&props, rows, columns + 1, 64), one_job);
            let bloom = Some(BloomFilterConfig::default());
            // Batches that end inside a row group do not cut it short.
            let batches = vec![
                batch.slice(0, 100),
                batch.slice(100, 30),
                batch.slice(130, rows - 130),
            ];
            let written = assert_encodes_like_arrow_writer(&props, batches, bloom).await?;
            assert_eq!(written, row_groups);
        }
        Ok(())
    }

    /// One batch that spans thousands of row groups is written without nesting
    /// a call per row group, which would overflow the stack.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_encode_parquet_writes_a_batch_of_many_row_groups_without_nesting() -> Result<()> {
        let batch = record_key_batch(2, 20_001)?;
        let batches = vec![batch.slice(0, 1), batch.slice(1, 20_000)];
        let props = parquet::file::properties::WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        assert!(encodes_in_one_job(&props, 20_001, 3, 64));
        let encoded = encode_parquet(props, None, batches, false).await?;
        assert_eq!(encoded.num_records(), 20_001);
        let reader = SerializedFileReader::new(Bytes::from(encoded.into_bytes()))?;
        let row_groups = reader.metadata().row_groups();
        assert_eq!(row_groups.len(), 10_001);
        let (last, full) = row_groups.split_last().expect("the file has row groups");
        assert!(full.iter().all(|group| group.num_rows() == 2));
        assert_eq!(last.num_rows(), 1);
        Ok(())
    }

    /// A byte limit on row groups or content-defined chunking sends a file
    /// that would otherwise be encoded column by column to `ArrowWriter`,
    /// which honours them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_write_parquet_bytes_honours_a_row_group_byte_limit_and_chunking() -> Result<()> {
        use parquet::file::properties::{CdcOptions, WriterProperties};
        let rows = 64 * 8192;
        let by_rows = WriterProperties::builder().set_max_row_group_row_count(Some(8192));
        assert!(!encodes_in_one_job(&by_rows.clone().build(), rows, 9, 64));
        let by_bytes = by_rows
            .clone()
            .set_max_row_group_bytes(Some(256 * 1024))
            .build();
        let chunked = by_rows
            .set_content_defined_chunking(Some(CdcOptions::default()))
            .build();
        for props in [by_bytes, chunked] {
            assert!(encodes_in_one_job(&props, rows, 9, 64));
            let batch = record_key_batch(8, rows)?;
            assert_encodes_like_arrow_writer(&props, vec![batch], None).await?;
        }
        Ok(())
    }

    #[test]
    fn test_encodes_in_one_job_when_the_file_or_its_row_groups_are_small() {
        let min_rows = PARALLEL_ENCODE_MIN_ROWS_PER_ROW_GROUP;
        let one_job = |rows: usize, fields: usize, max_rows: Option<usize>| {
            let props = parquet::file::properties::WriterProperties::builder()
                .set_max_row_group_row_count(max_rows)
                .build();
            encodes_in_one_job(&props, rows, fields, 64)
        };
        // Few cells in the whole file.
        assert!(one_job(1000, 4, None));
        // Many cells, row groups at and above the minimum.
        assert!(!one_job(min_rows * 64, 8, Some(min_rows)));
        assert!(!one_job(1 << 22, 32, Some(1 << 20)));
        assert!(!one_job(min_rows * 8, 32, None));
        // Many cells, row groups below the minimum.
        assert!(one_job(1 << 18, 32, Some(256)));
        assert!(one_job((min_rows - 1) * 64, 32, Some(min_rows - 1)));
        assert!(one_job(min_rows - 1, 32, None));
        // A short last row group does not count against full ones.
        assert!(!one_job(min_rows * 100 + 1, 32, Some(min_rows)));
        assert!(!one_job(min_rows * 2 + 1, 32, Some(min_rows * 2)));
    }

    /// Row groups hold about `hoodie.parquet.block.size` bytes whatever the row
    /// width, and wide rows are still encoded column by column.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_row_groups_are_cut_at_the_rows_average_size() -> Result<()> {
        let strings = |rows: usize, width: usize| -> Result<RecordBatch> {
            // Distinct values, so the encoded size is that of the data.
            let column = |c: usize| -> ArrayRef {
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| format!("{:0width$}", i * 10 + c)),
                ))
            };
            Ok(RecordBatch::try_from_iter(
                (0..4).map(|c| (format!("c{c}"), column(c))),
            )?)
        };
        const BLOCK_SIZE: usize = 12 * 1024 * 1024;
        let configs = HudiConfigs::new([
            ("hoodie.parquet.block.size", BLOCK_SIZE.to_string()),
            ("hoodie.parquet.dictionary.enabled", "false".to_string()),
        ]);
        for (rows, width) in [(400_000, 12), (20_000, 400), (4_000, 4_000)] {
            let batch = strings(rows, width)?;
            // Sliced, as an append slices its input into files.
            let batches = vec![
                batch.slice(0, rows / 2),
                batch.slice(rows / 2, rows - rows / 2),
            ];
            let props = parquet_writer_props_for(&configs, &batches);
            assert!(!encodes_in_one_job(
                &props,
                rows * 10,
                4,
                average_row_size(&batches, false)
            ));
            let encoded = encode_parquet(props, None, batches, false).await?;
            let reader = SerializedFileReader::new(Bytes::from(encoded.into_bytes()))?;
            let sizes: Vec<usize> = reader
                .metadata()
                .row_groups()
                .iter()
                .map(|group| group.total_byte_size() as usize)
                .collect();
            assert!(sizes.len() > 1, "{width}: {sizes:?}");
            for size in &sizes[..sizes.len() - 1] {
                assert!(
                    (BLOCK_SIZE * 9 / 10..=BLOCK_SIZE * 11 / 10).contains(size),
                    "{width}: {sizes:?}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_a_configured_record_size_replaces_the_rows_average_size() -> Result<()> {
        let batches = [record_key_batch(2, 100)?];
        let configured = HudiConfigs::new([
            ("hoodie.parquet.block.size", "2048"),
            ("hoodie.copyonwrite.record.size.estimate", "1024"),
        ]);
        let props = parquet_writer_props_for(&configured, &batches);
        assert_eq!(props.max_row_group_row_count(), Some(2));
        let unset = HudiConfigs::new([("hoodie.parquet.block.size", "2048")]);
        let props = parquet_writer_props_for(&unset, &batches);
        assert_eq!(
            props.max_row_group_row_count(),
            Some(2048 / average_row_size(&batches, true))
        );
        Ok(())
    }

    /// Each slice of an array is sized by its own rows, nested and view arrays
    /// included, so a file's row size does not depend on the batch it was cut
    /// from.
    #[test]
    fn test_array_size_counts_only_the_rows_of_a_slice() {
        use arrow::array::{
            BinaryViewArray, FixedSizeListArray, Int64Array, LargeListArray, ListArray, MapArray,
            StringViewArray, StructArray,
        };
        use arrow::buffer::OffsetBuffer;
        let rows = 100;
        let ints = || -> ArrayRef { Arc::new(Int64Array::from_iter_values(0..rows * 4)) };
        let item = || Arc::new(Field::new("item", DataType::Int64, false));
        let texts = || (0..rows).map(|i| format!("{i:040}"));
        let entries = StructArray::from(vec![
            (Arc::new(Field::new("key", DataType::Int64, false)), ints()),
            (
                Arc::new(Field::new("value", DataType::Int64, false)),
                ints(),
            ),
        ]);
        let entries_field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
        let lengths = || std::iter::repeat_n(4, rows as usize);
        let arrays: Vec<(usize, ArrayRef)> = vec![
            (44, Arc::new(StringArray::from_iter_values(texts()))),
            (44, Arc::new(StringViewArray::from_iter_values(texts()))),
            (44, Arc::new(BinaryViewArray::from_iter_values(texts()))),
            (
                36,
                Arc::new(ListArray::new(
                    item(),
                    OffsetBuffer::from_lengths(lengths()),
                    ints(),
                    None,
                )),
            ),
            (
                36,
                Arc::new(LargeListArray::new(
                    item(),
                    OffsetBuffer::from_lengths(lengths()),
                    ints(),
                    None,
                )),
            ),
            (
                32,
                Arc::new(FixedSizeListArray::new(item(), 4, ints(), None)),
            ),
            (
                68,
                Arc::new(MapArray::new(
                    entries_field,
                    OffsetBuffer::from_lengths(lengths()),
                    entries,
                    None,
                    false,
                )),
            ),
        ];
        for (row_size, array) in arrays {
            for (offset, len) in [(0, 100), (30, 10)] {
                let size = array_size(array.slice(offset, len).as_ref());
                // Arrow counts one offset more than there are rows.
                assert!(
                    (row_size * len..=row_size * len + 8).contains(&size),
                    "{}: {size} bytes for {len} rows of {row_size}",
                    array.data_type()
                );
            }
        }
    }

    #[test]
    fn test_encode_window_keeps_cores_busy_within_the_leaf_writer_budget() {
        // One job per core with the front row group set aside.
        assert_eq!(encode_window(16, 4, 4), 5);
        assert_eq!(encode_window(64, 1, 1), 65);
        // Wide schemas get the floor of two.
        assert_eq!(encode_window(16, 32, 32), 2);
        // One struct of 400 leaves on 64 cores: the budget, not the core
        // count, sets the window.
        assert_eq!(encode_window(64, 1, 400), 5);
        assert!(encode_window(64, 1, 400) * 400 <= PARALLEL_ENCODE_MAX_LIVE_LEAF_WRITERS);
        // More leaves than the budget still gets two.
        assert_eq!(encode_window(64, 1, 5000), 2);
    }

    /// Asserts the file and its column ranges match `ArrowWriter`'s, and
    /// returns how many row groups it has.
    async fn assert_encodes_like_arrow_writer(
        props: &parquet::file::properties::WriterProperties,
        batches: Vec<RecordBatch>,
        bloom: Option<BloomFilterConfig>,
    ) -> Result<usize> {
        let schema = batches[0].schema();
        let mut reference = ArrowWriter::try_new_with_options(
            Vec::new(),
            schema.clone(),
            crate::write::variant::writer_options(schema.as_ref(), props.clone())?,
        )?;
        for batch in &batches {
            reference.write(batch)?;
        }
        if let Some(config) = &bloom {
            for (key, value) in record_key_footer(config, &batches)?.finish() {
                reference.append_key_value_metadata(KeyValue::new(key.to_string(), value));
            }
        }
        let metadata = reference.finish()?;
        let row_groups = metadata.num_row_groups();
        let encoded = encode_parquet(props.clone(), bloom, batches, true).await?;
        assert!(
            encoded.bytes == *reference.inner(),
            "the file with {row_groups} row groups differs from the reference"
        );
        assert_eq!(
            format!(
                "{:?}",
                encoded.column_ranges.expect("ranges were asked for")
            ),
            format!(
                "{:?}",
                column_ranges_from_parquet_metadata(&metadata, schema.as_ref())
            )
        );
        Ok(row_groups)
    }

    #[test]
    fn test_split_into_row_groups_cuts_every_max_rows() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = |rows: std::ops::Range<i64>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(arrow::array::Int64Array::from_iter_values(rows))],
            )
        };
        let batches = [batch(0..5)?, batch(5..5)?, batch(5..6)?, batch(6..12)?];
        let sizes = |max_rows| -> Vec<Vec<usize>> {
            split_into_row_groups(&batches, max_rows)
                .iter()
                .map(|group| group.iter().map(RecordBatch::num_rows).collect())
                .collect()
        };
        assert_eq!(sizes(4), [vec![4], vec![1, 1, 2], vec![4]]);
        assert_eq!(sizes(6), [vec![5, 1], vec![6]]);
        assert_eq!(sizes(usize::MAX), [vec![5, 1, 6]]);
        assert!(split_into_row_groups(&[batch(0..0)?], 4).is_empty());
        Ok(())
    }

    #[test]
    fn test_parquet_compression_defaults_to_zstd_level_1() {
        use parquet::basic::{Compression, GzipLevel, ZstdLevel};
        let zstd1 = Compression::ZSTD(ZstdLevel::try_new(1).unwrap());
        assert_eq!(parquet_compression(None), zstd1);
        assert_eq!(parquet_compression(Some("zstd")), zstd1);
        assert_eq!(parquet_compression(Some("ZSTD")), zstd1);
        assert_eq!(parquet_compression(Some("snapy")), zstd1);
        assert_eq!(parquet_compression(Some("zstd:3")), zstd1);
        assert_eq!(parquet_compression(Some("")), zstd1);
        assert_eq!(parquet_compression(Some(" snappy")), zstd1);
        assert_eq!(parquet_compression(Some("lzo")), zstd1);
        // A named codec wins over the default.
        assert_eq!(parquet_compression(Some("snappy")), Compression::SNAPPY);
        assert_eq!(parquet_compression(Some("SNAPPY")), Compression::SNAPPY);
        assert_eq!(
            parquet_compression(Some("uncompressed")),
            Compression::UNCOMPRESSED
        );
        assert_eq!(parquet_compression(Some("none")), Compression::UNCOMPRESSED);
        assert_eq!(
            parquet_compression(Some("gzip")),
            Compression::GZIP(GzipLevel::try_new(6).unwrap())
        );
        assert_eq!(
            parquet_compression(Some("gz")),
            Compression::GZIP(GzipLevel::try_new(6).unwrap())
        );
        assert_eq!(parquet_compression(Some("lz4")), Compression::LZ4);
        assert_eq!(
            parquet_compression(Some("brotli")),
            Compression::BROTLI(Default::default())
        );
    }

    #[test]
    fn test_parquet_compression_accepts_lz4_raw() {
        use parquet::basic::Compression;
        assert_eq!(parquet_compression(Some("lz4_raw")), Compression::LZ4_RAW);
        assert_eq!(parquet_compression(Some("LZ4_RAW")), Compression::LZ4_RAW);
    }

    #[test]
    fn test_record_key_columns_are_written_without_a_dictionary() {
        use parquet::file::properties::WriterProperties;
        use parquet::schema::types::ColumnPath;
        let props = |record_key_fields: &[&str]| {
            let fields: Vec<String> = record_key_fields.iter().map(|f| f.to_string()).collect();
            without_dictionary_for_record_keys(WriterProperties::builder(), &fields).build()
        };
        let dictionary = |props: &WriterProperties, column: &str| {
            let path = column.split('.').map(str::to_string).collect();
            props.dictionary_enabled(&ColumnPath::new(path))
        };

        let single = props(&["id"]);
        assert!(!dictionary(&single, "_hoodie_record_key"));
        assert!(!dictionary(&single, "_hoodie_commit_seqno"));
        assert!(!dictionary(&single, "id"));
        assert!(dictionary(&single, "_hoodie_commit_time"));
        assert!(dictionary(&single, "_hoodie_partition_path"));
        assert!(dictionary(&single, "_hoodie_file_name"));
        assert!(dictionary(&single, "city"));

        // Each part of a composite key repeats across records.
        let composite = props(&["order", "item"]);
        assert!(!dictionary(&composite, "_hoodie_record_key"));
        assert!(dictionary(&composite, "order"));
        assert!(dictionary(&composite, "item"));

        assert!(!dictionary(&props(&["key.id"]), "key.id"));
        assert!(!dictionary(&props(&[]), "_hoodie_commit_seqno"));
    }

    /// The base file bloom filter is off by default, on when asked for or when
    /// the index type needs it, and sized by Java's configs.
    #[test]
    fn test_base_file_bloom_filter_config_resolution() {
        let config = |options: &[(&str, &str)]| {
            base_file_bloom_filter_config(&HudiConfigs::new(options.iter().copied()))
        };
        assert_eq!(config(&[]), None);
        let enabled = ("hoodie.parquet.bloom.filter.enabled", "true");
        assert_eq!(config(&[enabled]), Some(BloomFilterConfig::default()));
        let disabled = ("hoodie.parquet.bloom.filter.enabled", "false");
        assert_eq!(config(&[disabled]), None);
        assert_eq!(
            config(&[disabled, ("hoodie.index.type", "GLOBAL_BLOOM")]),
            Some(BloomFilterConfig::default())
        );
        assert_eq!(
            config(&[
                enabled,
                ("hoodie.bloom.index.filter.type", "simple"),
                ("hoodie.index.bloom.num_entries", "100"),
                ("hoodie.index.bloom.fpp", "0.01"),
                ("hoodie.bloom.index.filter.dynamic.max.entries", "500"),
            ]),
            Some(BloomFilterConfig {
                filter_type: BloomFilterType::Simple,
                num_entries: 100,
                fpp: 0.01,
                max_entries: 500,
            })
        );
    }
}
