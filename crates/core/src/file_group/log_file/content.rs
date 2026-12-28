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
use crate::Result;
use crate::config::HudiConfigs;
use crate::error::CoreError;
use crate::file_group::base_file::reader::KeyPredicate;
use crate::file_group::log_file::avro::{AvroBlockDecoder, RegisteredWriterSchema};
use crate::file_group::log_file::log_block::{
    BlockMetadataKey, BlockType, LogBlockContent, LogBlockVersion,
};
use crate::file_group::log_file::log_format::LogFormatVersion;
use crate::file_group::record_batches::RecordBatches;
use crate::hfile::record_key::fill_empty_entry_keys;
use crate::hfile::{BlockIndexEntry, HFileReader, HFileRecord};
use crate::schema::avro_names::resolve_null_namespace_references;
use crate::schema::delete::{TIMESTAMP_MICROS_WRAPPER, delete_record_list_schema_json};
use crate::schema::extended_promotion::record_needs_rewrite_for_extended_promotion;
use crate::schema::parquet_list_norm::normalize_parquet_metadata;
use crate::schema::resolver::avro_json_to_arrow_schema;
use crate::storage::RowFilterBuilder;
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StructArray, UnionArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use std::collections::HashMap;
use std::io::{Read, Seek};
use std::sync::Arc;

/// Schema metadata key set on batches decoded from a partial-update
/// (`IS_PARTIAL`) data block.
///
/// The merge has to treat such a record as partial even when it carries every
/// column a projected read asks for, and only the block header says it is one.
pub(crate) const PARTIAL_UPDATE_SCHEMA_KEY: &str = "hudi.partial_update";

/// Whether a data block's header marks it a partial update. Java reads the
/// header as `Boolean.parseBoolean(getOrDefault(IS_PARTIAL, "false"))`.
fn is_partial_update_block(header: &HashMap<BlockMetadataKey, String>) -> bool {
    header
        .get(&BlockMetadataKey::IsPartial)
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

/// Mark every data batch of a partial-update block with
/// [`PARTIAL_UPDATE_SCHEMA_KEY`]; a full block's batches are returned as is.
fn mark_partial_update(
    mut batches: RecordBatches,
    header: &HashMap<BlockMetadataKey, String>,
) -> Result<RecordBatches> {
    if !is_partial_update_block(header) {
        return Ok(batches);
    }
    let mut marked: Option<(Arc<Schema>, Arc<Schema>)> = None;
    for batch in batches.data_batches.iter_mut() {
        let schema = batch.schema();
        let target = match &marked {
            Some((from, to)) if Arc::ptr_eq(from, &schema) => to.clone(),
            _ => {
                let mut metadata = schema.metadata().clone();
                metadata.insert(PARTIAL_UPDATE_SCHEMA_KEY.to_string(), "true".to_string());
                let to = Arc::new(Schema::new_with_metadata(schema.fields().clone(), metadata));
                marked = Some((schema.clone(), to.clone()));
                to
            }
        };
        *batch = batch
            .clone()
            .with_schema(target)
            .map_err(CoreError::ArrowError)?;
    }
    Ok(batches)
}

/// A frame up to this size is given its memory at once. The length of a longer
/// one is not trusted, so its buffer grows with the bytes that are there.
const MAX_PREALLOCATED_FRAME: usize = 1024 * 1024;

/// Replace the contents of `frame` with the next `len` bytes of `reader`.
fn read_frame(reader: &mut impl Read, len: usize, frame: &mut Vec<u8>) -> Result<()> {
    frame.clear();
    if len <= MAX_PREALLOCATED_FRAME {
        frame.resize(len, 0);
        reader.read_exact(frame)?;
        return Ok(());
    }
    let read = reader.by_ref().take(len as u64).read_to_end(frame)?;
    if read != len {
        return Err(CoreError::LogBlockError(format!(
            "A log record declares {len} bytes but its block has only {read} left"
        )));
    }
    Ok(())
}

/// The Avro data block versions a data log file is read at.
const DATA_LOG_AVRO_BLOCK_VERSIONS: &[LogBlockVersion] =
    &[LogBlockVersion::V2, LogBlockVersion::V3];

/// The Avro data block versions an archive file is read at: also V1, which
/// Hudi 0.10.1 and earlier wrote, so an archive file left by such a writer
/// reads as it does in Java.
const ARCHIVE_AVRO_BLOCK_VERSIONS: &[LogBlockVersion] = &[
    LogBlockVersion::V1,
    LogBlockVersion::V2,
    LogBlockVersion::V3,
];

/// Read an Avro data block's version, refusing one not in `supported`, and its
/// record count, which precede its records, and return the count.
///
/// V1, V2 and V3 Avro data blocks share one layout (version, record count,
/// records): Hudi's HoodieAvroDataBlockVersion reports a record count for every
/// version.
fn read_avro_data_block_prefix(
    reader: &mut impl Read,
    supported: &[LogBlockVersion],
) -> Result<u32> {
    Decoder::validate_log_block_version(&mut *reader, supported, "Avro data")?;
    let mut record_count_buf = [0u8; 4];
    reader.read_exact(&mut record_count_buf)?;
    Ok(u32::from_be_bytes(record_count_buf))
}

/// Replace the contents of `body` with an Avro data block's next datum, which
/// Hudi frames with a four-byte length.
fn read_avro_datum(reader: &mut impl Read, body: &mut Vec<u8>) -> Result<()> {
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    read_frame(reader, len, body)
}

/// The writer schema an Avro data block's header carries.
fn avro_data_block_writer_schema(header: &HashMap<BlockMetadataKey, String>) -> Result<&str> {
    header
        .get(&BlockMetadataKey::Schema)
        .map(String::as_str)
        .ok_or_else(|| CoreError::LogBlockError("Schema not found in block header".to_string()))
}

/// The records of an Avro data block as Avro values, each decoded at the writer
/// schema the block's header carries.
///
/// `content` is the block's content from its content-length field on, when its
/// format has one, as [`LogBlock::take_content_bytes`] returns it. For readers of
/// Hudi's own records, such as the archived timeline's, that need each record as
/// written rather than as Arrow columns. A block is read at
/// [`ARCHIVE_AVRO_BLOCK_VERSIONS`], which includes the V1 of Hudi 0.10.1 and
/// earlier.
///
/// [`LogBlock::take_content_bytes`]: crate::file_group::log_file::log_block::LogBlock::take_content_bytes
pub(crate) fn decode_avro_data_block_values(
    content: &[u8],
    format_version: &LogFormatVersion,
    header: &HashMap<BlockMetadataKey, String>,
) -> Result<Vec<apache_avro::types::Value>> {
    let mut reader = content;
    let content_length = if format_version.has_content_length() {
        let mut content_length_buf = [0u8; 8];
        reader.read_exact(&mut content_length_buf)?;
        u64::from_be_bytes(content_length_buf)
    } else {
        content.len() as u64
    };
    let mut reader = reader.take(content_length);
    let record_count = read_avro_data_block_prefix(&mut reader, ARCHIVE_AVRO_BLOCK_VERSIONS)?;
    let writer_schema_json =
        resolve_null_namespace_references(avro_data_block_writer_schema(header)?);
    let writer_schema = apache_avro::Schema::parse_str(&writer_schema_json).map_err(|e| {
        CoreError::LogBlockError(format!("Invalid writer schema in block header: {e}"))
    })?;

    let mut values = Vec::new();
    let mut body = Vec::new();
    for _ in 0..record_count {
        read_avro_datum(&mut reader, &mut body)?;
        let mut datum = body.as_slice();
        let value = apache_avro::from_avro_datum(&writer_schema, &mut datum, None)
            .map_err(|e| CoreError::LogBlockError(format!("Failed to decode a log record: {e}")))?;
        if !datum.is_empty() {
            return Err(CoreError::LogBlockError(format!(
                "Log record decoded partially: {} of {} bytes",
                body.len() - datum.len(),
                body.len()
            )));
        }
        values.push(value);
    }
    check_content_ends(&mut reader)?;
    Ok(values)
}

/// Check that a block's content has been read to its end, as nothing follows the
/// records it declares.
fn check_content_ends(reader: &mut impl Read) -> Result<()> {
    if reader.read(&mut [0u8; 1])? != 0 {
        return Err(CoreError::LogBlockError(
            "Log block has content after the records it declares".to_string(),
        ));
    }
    Ok(())
}

/// Check that a block gave as many records as it says it holds.
///
/// Records can be missing without an error before this: the Avro decoder takes a
/// record with an empty body without producing a row, and an HFile index can
/// leave out a block.
fn check_decoded_rows(decoded: usize, stored: usize) -> Result<()> {
    if decoded != stored {
        return Err(CoreError::LogBlockError(format!(
            "Log block holds {stored} records but {decoded} could be decoded"
        )));
    }
    Ok(())
}

/// The rows a parquet footer declares, once for the file and once per row group.
/// The reader returns no rows at all when only the file's count is zero.
pub(crate) fn parquet_row_count(metadata: &ParquetMetaData) -> Result<u64> {
    let rows = metadata.file_metadata().num_rows();
    let in_groups = metadata
        .row_groups()
        .iter()
        .try_fold(0i64, |sum, group| sum.checked_add(group.num_rows()));
    match u64::try_from(rows) {
        Ok(count) if in_groups == Some(rows) => Ok(count),
        _ => Err(CoreError::LogBlockError(format!(
            "Parquet block declares {rows} rows but its row groups hold {in_groups:?}"
        ))),
    }
}

/// Run a call into the parquet crate, turning a panic into an error. It panics on
/// some damaged pages, footers and Variant values that it does not check. Reading
/// a batch also runs a pushed row filter, so a panic there is reported the same
/// way.
fn panic_as_error<T>(decode: impl FnOnce() -> Result<T>) -> Result<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(decode)).unwrap_or_else(|panic| {
        let reason = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or("unknown reason");
        Err(CoreError::LogBlockError(format!(
            "Parquet block could not be decoded: {reason}"
        )))
    })
}

/// Turn the wrapped ordering values into a plain column.
///
/// Hudi writes `orderingVal` as a union of per-type wrapper records, so a decode
/// against that schema yields a union of one-field structs. The merge wants the
/// value itself.
///
/// A row on the null branch carries no ordering value and decodes as a null
/// cell, which the merge treats as a natural-order delete. A block with any
/// `ArrayWrapper` row (multiple ordering fields, HUDI-9569) keeps the union
/// column as is: only the per-row union decode in
/// `delete_batch_to_keys_with_ordering` can represent a composite ordering
/// value. At most one scalar ordering type may appear otherwise. Java's
/// IntWrapper(0) sentinel can accompany any ordering type and is represented
/// as a null cell when the other ordering values use a different wrapper.
fn unwrap_ordering_values(ordering: &ArrayRef) -> Result<ArrayRef> {
    let union = ordering
        .as_any()
        .downcast_ref::<UnionArray>()
        .ok_or_else(|| {
            CoreError::LogBlockError(format!(
                "Expected orderingVal to be a union, got {}",
                ordering.data_type()
            ))
        })?;

    // Only ArrayWrapper carries a list; anything else struct-shaped goes down
    // the scalar path, where a malformed wrapper is still refused loudly.
    let is_composite = |child: &ArrayRef| -> bool {
        matches!(child.data_type(), DataType::Struct(fields)
            if fields.len() == 1
                && matches!(fields[0].data_type(), DataType::List(_) | DataType::LargeList(_)))
    };

    const INT_WRAPPER: i8 = 2;
    let mut scalar: Option<i8> = None;
    let mut has_natural_int = false;
    let mut composite_rows = 0usize;
    for i in 0..union.len() {
        let type_id = union.type_id(i);
        let child = union.child(type_id);
        if child.data_type() == &DataType::Null {
            continue;
        }
        if is_composite(child) {
            composite_rows += 1;
            continue;
        }
        if type_id == INT_WRAPPER
            && let Some(wrapper) = child.as_any().downcast_ref::<StructArray>()
            && let [value] = wrapper.columns()
            && let Some(ints) = value.as_any().downcast_ref::<arrow_array::Int32Array>()
            && ints.is_valid(union.value_offset(i))
            && ints.value(union.value_offset(i)) == 0
        {
            has_natural_int = true;
            continue;
        }
        match scalar {
            None => scalar = Some(type_id),
            Some(seen) if seen == type_id => {}
            Some(seen) => {
                return Err(CoreError::LogBlockError(format!(
                    "Delete block mixes ordering types (union branches {seen} and {type_id})"
                )));
            }
        }
    }
    if composite_rows > 0 {
        return Ok(ordering.clone());
    }

    let Some(scalar) = scalar.or(has_natural_int.then_some(INT_WRAPPER)) else {
        // Every row is a natural-order delete; the column type only has to be
        // one an ordering reader accepts, since every cell is null.
        return Ok(arrow_array::new_null_array(&DataType::Int64, union.len()));
    };

    let child = union.child(scalar);
    let values = match child.as_any().downcast_ref::<StructArray>() {
        Some(wrapper) => {
            if wrapper.num_columns() != 1 {
                return Err(CoreError::LogBlockError(format!(
                    "Expected an ordering wrapper with one field, got {}",
                    wrapper.num_columns()
                )));
            }
            wrapper.column(0).clone()
        }
        None => child.clone(),
    };

    // Rows on other branches take a null index, which `take` renders as a
    // null cell; scalar rows take the union's own offset, so this holds for
    // dense offsets in any order (and for sparse unions, where offset == row).
    let indices: arrow_array::Int32Array = (0..union.len())
        .map(|i| (union.type_id(i) == scalar).then(|| union.value_offset(i) as i32))
        .collect();
    let values = arrow::compute::take(values.as_ref(), &indices, None)?;
    if scalar == TIMESTAMP_MICROS_WRAPPER {
        // Keep the unit after unwrapping so both readers can distinguish
        // these values from a LongWrapper when the ordering field is millis.
        return Ok(arrow_cast::cast(
            &values,
            &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
        )?);
    }
    Ok(values)
}

/// The most rows an Avro data block is decoded into per batch.
const AVRO_DATA_BATCH_ROWS_MAX: usize = 65_536;

/// What an Avro block's decoder is built from, besides the decoder itself.
struct AvroBlockSetup {
    registered: RegisteredWriterSchema,
    /// The schema the block resolves to, or `None` to decode it as written.
    reader_schema_json: Option<String>,
    /// The schema a block is converted to after decoding, for a promotion Avro
    /// cannot resolve.
    rewrite_to: Option<Arc<Schema>>,
}

/// Every input [`AvroBlockSetup`] depends on. Compared in full rather than by
/// a hash of the schema, so two different schemas can never share a setup.
#[derive(PartialEq, Eq, Hash)]
struct AvroBlockSetupKey {
    writer_schema_json: String,
    reader_schema_json: Option<String>,
    projection: Option<Vec<String>>,
    is_partial: bool,
}

/// Setups shared across decoders.
///
/// Working one out parses the writer schema to register and fingerprint it,
/// narrows it to the projection, and parses both schemas again to check the
/// promotions between them, and that took more time than decoding a typical
/// block. A slice reads several log files, each through its own `Decoder`,
/// and every block of a table's recent commits shares one writer schema, so
/// a per-decoder cache saved little. The decoder itself is still built per
/// block, because it carries per-stream state.
static AVRO_BLOCK_SETUPS: std::sync::OnceLock<
    std::sync::Mutex<HashMap<AvroBlockSetupKey, Arc<AvroBlockSetup>>>,
> = std::sync::OnceLock::new();

/// Setups kept before the cache starts over. A read needs one per writer
/// schema and projection, so this is only a bound on a long-lived process.
const AVRO_BLOCK_SETUPS_MAX: usize = 256;

fn lock_setups() -> std::sync::MutexGuard<'static, HashMap<AvroBlockSetupKey, Arc<AvroBlockSetup>>>
{
    AVRO_BLOCK_SETUPS
        .get_or_init(Default::default)
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub struct Decoder {
    batch_size: usize,
    #[expect(
        dead_code,
        reason = "`LogFileReader` hands its table configs to every decoder, but no block format reads one yet"
    )]
    hudi_configs: Arc<HudiConfigs>,
    /// Predicate to push into a parquet log block, when the caller has decided
    /// it is safe to evaluate before the merge. See
    /// [`Decoder::with_row_filter`].
    row_filter: Option<RowFilterBuilder>,
    /// Table schema for logical Variant reconstruction, promoted columns and
    /// row-filter safety. See [`Decoder::with_repair_table_schema`].
    table_schema: Option<arrow_schema::SchemaRef>,
    /// Schema an Avro block is resolved up to, as Avro JSON. See
    /// [`Decoder::with_reader_schema`].
    reader_schema_json: Option<String>,
    /// Columns a full Avro block is decoded to when no reader schema is set.
    /// See [`Decoder::with_projection`].
    projection: Option<Arc<Vec<String>>>,
    /// Whether an HFile block's records are decoded into Arrow batches rather
    /// than handed back as key-value pairs. See
    /// [`Decoder::with_hfile_as_records`].
    hfile_as_records: bool,
    /// Keys the caller asked for, pushed into the HFile block index.
    key_predicate: Option<crate::file_group::base_file::reader::KeyPredicate>,
}

impl Decoder {
    /// Push a predicate into parquet log blocks.
    ///
    /// The caller decides whether this is sound: a log record can update a row,
    /// so filtering before the merge is only safe when the merge cannot change
    /// the predicate's outcome. Log blocks exist only on merge-on-read, so in
    /// practice that means a predicate over primary keys, which are immutable
    /// across upserts.
    pub fn with_row_filter(mut self, row_filter: Option<RowFilterBuilder>) -> Self {
        self.row_filter = row_filter;
        self
    }

    /// The schema a parquet block is read as, for deciding whether the row filter
    /// may be pushed into it, and for restoring logical Variant columns and
    /// converting promoted columns to the table's types before merging.
    ///
    /// A pushed predicate sees the block's physical values. A block whose footer
    /// needs the logical timestamp repair against this schema stores values its
    /// labels misdescribe, so the predicate would drop rows that match, and the
    /// row filter is withheld for that block. With no schema set that cannot be
    /// ruled out, so the row filter is withheld from every parquet block.
    pub fn with_repair_table_schema(
        mut self,
        repair_table_schema: Option<arrow_schema::SchemaRef>,
    ) -> Self {
        self.table_schema = repair_table_schema;
        self
    }

    /// The schema installed by [`Self::with_repair_table_schema`]. Test-only,
    /// because the decision to install one is made a layer up, in the log record
    /// reader, and that is what its test asserts.
    #[cfg(test)]
    pub(crate) fn repair_table_schema(&self) -> Option<&arrow_schema::SchemaRef> {
        self.table_schema.as_ref()
    }

    /// Resolve Avro blocks up to this schema as they are read.
    ///
    /// A block records the schema it was written with, which may predate a
    /// change to the table. Supplying the current schema lets the decoder fill
    /// added columns from their defaults and deliver promoted columns in the
    /// promoted type, rather than leaving both to be reconciled after the fact.
    ///
    /// Blocks carrying `IsPartial` are excluded — see
    /// [`Self::decode_avro_record_content`].
    /// Decode an HFile block's records into Arrow batches.
    ///
    /// The two consumers of an HFile block want different shapes and neither is
    /// wrong: a merge needs Arrow like every other block type, while the
    /// metadata table wants the raw key and the still-serialized value so it can
    /// decode against its own schema. Only the caller knows which, so it says.
    /// Read only the records a key predicate admits.
    ///
    /// An HFile log block is an HFile, so its own block index says which of its
    /// blocks can hold the wanted keys and the rest are never parsed. The content
    /// is already resident, so this saves decode and merge work rather than I/O:
    /// on a named-key read the alternative is decoding every record in every log
    /// block, merging them, and dropping almost all of it.
    ///
    /// Sound because the merge is per key: a record's outcome depends only on
    /// records sharing its key, so dropping other keys from the log side cannot
    /// change what the requested keys merge to.
    pub fn with_key_predicate(
        mut self,
        key_predicate: Option<crate::file_group::base_file::reader::KeyPredicate>,
    ) -> Self {
        self.key_predicate = key_predicate;
        self
    }

    pub fn with_hfile_as_records(mut self, hfile_as_records: bool) -> Self {
        self.hfile_as_records = hfile_as_records;
        self
    }

    pub fn with_reader_schema(mut self, reader_schema_json: Option<String>) -> Self {
        self.reader_schema_json = reader_schema_json;
        self
    }

    /// Decode a full Avro data block to only these columns (matched by name,
    /// ignoring ASCII case) when no reader schema is set: the block's own
    /// schema, narrowed to them, becomes the reader schema, so Avro resolution
    /// skips the other fields instead of building arrays for them. A partial
    /// block and an HFile block are still decoded whole. A parquet block is also
    /// decoded whole, but only these columns are promoted to the table's types.
    pub fn with_projection(mut self, projection: Option<Arc<Vec<String>>>) -> Self {
        self.projection = projection;
        self
    }

    pub fn new(hudi_configs: Arc<HudiConfigs>) -> Self {
        Self {
            batch_size: 1024,
            hudi_configs,
            row_filter: None,
            table_schema: None,
            reader_schema_json: None,
            projection: None,
            hfile_as_records: false,
            key_predicate: None,
        }
    }
    pub fn decode_content(
        &self,
        reader: &mut (impl Read + Seek),
        log_format_version: &LogFormatVersion,
        fallback_length: u64,
        block_type: &BlockType,
        header: &HashMap<BlockMetadataKey, String>,
    ) -> Result<LogBlockContent> {
        let content_length = if log_format_version.has_content_length() {
            let mut content_length_buf = [0u8; 8];
            reader.read_exact(&mut content_length_buf)?;
            u64::from_be_bytes(content_length_buf)
        } else {
            fallback_length
        };

        let reader = reader.by_ref().take(content_length);
        match block_type {
            BlockType::AvroData => self
                .decode_avro_record_content(reader, header)
                .and_then(|batches| mark_partial_update(batches, header))
                .map(LogBlockContent::Records),
            BlockType::CdcData => self
                .decode_avro_record_content(reader, header)
                .map(LogBlockContent::Records),
            BlockType::ParquetData => self
                .decode_parquet_record_content(reader)
                .and_then(|batches| mark_partial_update(batches, header))
                .map(LogBlockContent::Records),
            BlockType::Delete => self
                .decode_delete_record_content(reader, header)
                .map(LogBlockContent::Records),
            BlockType::HfileData => self.decode_hfile_content(reader, header),
            BlockType::Command => Ok(LogBlockContent::Empty),
            _ => Err(CoreError::LogBlockError(format!(
                "Unsupported block type: {block_type:?}"
            ))),
        }
    }

    /// Read the log block version (first 4 bytes of block content) and check it
    /// is one of `supported`.
    ///
    /// This is NOT the same as [`LogFormatVersion`] (read from the file header).
    /// Modern Hudi tables use [`LogBlockVersion::V3`]; writers before table
    /// version 6 (Hudi 0.13 and earlier) use [`LogBlockVersion::V2`], and a table
    /// upgraded from them keeps those blocks until compaction rewrites them.
    fn validate_log_block_version(
        mut reader: impl Read,
        supported: &[LogBlockVersion],
        block: &str,
    ) -> Result<()> {
        let mut version_buf = [0u8; 4];
        reader.read_exact(&mut version_buf)?;
        let version = LogBlockVersion::try_from(version_buf)?;
        if !supported.contains(&version) {
            return Err(CoreError::LogBlockError(format!(
                "Unsupported {block} block version {version:?}; supported: {supported:?}"
            )));
        }
        Ok(())
    }

    /// A decoder for records written with `writer_schema_json`, resolved up to
    /// the reader schema when the block's header permits it.
    ///
    /// Shared by the Avro and HFile paths: both hold Avro-encoded records and so
    /// need the same schema resolution, and having one place for it is what stops
    /// the two drifting apart on promotions.
    fn avro_decoder_for(
        &self,
        writer_schema_json: &str,
        header: &HashMap<BlockMetadataKey, String>,
        narrow: bool,
        batch_rows: usize,
    ) -> Result<AvroBlockDecoder> {
        // A partial-update block carries only the columns that were written, and
        // the merge needs to know which those are. Resolving it up to the table
        // schema would fabricate the rest, so it decodes against its own schema.
        //
        // The header's *value*, not its presence: Java reads this as
        // `Boolean.parseBoolean(getOrDefault(IS_PARTIAL, "false"))`, so a writer
        // that emits `IS_PARTIAL=false` on a full block would otherwise have it
        // decoded writer-only, skipping the reader-schema resolution and
        // reintroducing the int-to-long mismatch at merge time on an evolved table.
        let is_partial = is_partial_update_block(header);
        if is_partial {
            log::debug!("partial-update block: decoding at its own schema, not the table's");
        }
        let setup = self.avro_block_setup(writer_schema_json, is_partial, narrow)?;
        let mut decoder = AvroBlockDecoder::try_new_with_registered(
            &setup.registered,
            setup.reader_schema_json.as_deref(),
            batch_rows,
        )?;
        if let Some(rewrite_to) = &setup.rewrite_to {
            decoder = decoder.with_rewrite_to(rewrite_to.clone());
        }
        Ok(decoder)
    }

    /// Everything a block's decoder is built from except the decoder itself:
    /// the registered writer schema and the schema it resolves to. These depend
    /// only on the block's writer schema and this decoder's settings, so they
    /// come from [`AVRO_BLOCK_SETUPS`] and are worked out once per process for
    /// each combination rather than once per block.
    fn avro_block_setup(
        &self,
        writer_schema_json: &str,
        is_partial: bool,
        narrow: bool,
    ) -> Result<Arc<AvroBlockSetup>> {
        let narrow = narrow && !is_partial && self.reader_schema_json.is_none();
        let key = AvroBlockSetupKey {
            writer_schema_json: writer_schema_json.to_string(),
            reader_schema_json: self.reader_schema_json.clone(),
            projection: if narrow {
                self.projection.as_deref().cloned()
            } else {
                None
            },
            is_partial,
        };
        if let Some(found) = lock_setups().get(&key) {
            return Ok(found.clone());
        }
        // Rewritten here rather than when the header is read so that it is
        // worked out once per writer schema, not once per block. The reader
        // schema is rewritten the same way so that the names still match.
        let resolved_writer_schema = resolve_null_namespace_references(writer_schema_json);
        let writer_schema_json = resolved_writer_schema.as_ref();
        let resolved_reader_schema = self
            .reader_schema_json
            .as_deref()
            .map(resolve_null_namespace_references);
        let narrowed = match &self.projection {
            Some(columns) if narrow => narrow_avro_record(writer_schema_json, columns),
            _ => None,
        };
        let reader_schema_json = if is_partial {
            None
        } else {
            resolved_reader_schema.as_deref()
        };
        // Avro resolves what it defines as a promotion; Hudi permits more than
        // that (a number, or anything with a logical type, to string) and Avro
        // refuses to build a reader for those at all. Such a block is decoded at
        // the schema it was written with and converted afterwards, which is what
        // the Java reader does when `recordNeedsRewriteForExtendedAvroTypePromotion`
        // says so.
        let (reader_schema_json, rewrite_to) = match reader_schema_json {
            Some(required_json) => {
                let writer = apache_avro::Schema::parse_str(writer_schema_json)?;
                let required = apache_avro::Schema::parse_str(required_json)?;
                if crate::schema::variant::has_shredded_variant(&writer)
                    || record_needs_rewrite_for_extended_promotion(&writer, &required)?
                {
                    log::warn!(
                        "log block decoded at its writer schema before reconstruction and evolution"
                    );
                    let target = avro_json_to_arrow_schema(required_json)?;
                    (None, Some(Arc::new(target)))
                } else {
                    (Some(required_json), None)
                }
            }
            // The writer's own schema with fields left out: the types are the
            // writer's, so there is no promotion to check for.
            None => (narrowed.as_deref(), None),
        };

        let setup = Arc::new(AvroBlockSetup {
            registered: RegisteredWriterSchema::new(writer_schema_json)?,
            reader_schema_json: reader_schema_json.map(str::to_string),
            rewrite_to,
        });
        let mut setups = lock_setups();
        if setups.len() >= AVRO_BLOCK_SETUPS_MAX {
            setups.clear();
        }
        setups.insert(key, setup.clone());
        Ok(setup)
    }

    /// An HFile block, in whichever shape the caller asked for.
    ///
    /// The records are Avro-encoded values under HFile keys, so decoding them to
    /// Arrow is the same resolution the Avro path performs; the only difference is
    /// that each value arrives already framed by the HFile rather than by a
    /// four-byte length.
    fn decode_hfile_content(
        &self,
        reader: impl Read,
        header: &HashMap<BlockMetadataKey, String>,
    ) -> Result<LogBlockContent> {
        let records = self.decode_hfile_record_content(reader)?;
        if !self.hfile_as_records {
            return Ok(LogBlockContent::HFileRecords(records));
        }

        let writer_schema_json = header.get(&BlockMetadataKey::Schema).ok_or_else(|| {
            CoreError::LogBlockError(
                "an HFile block has no schema in its header, so its records cannot be decoded"
                    .to_string(),
            )
        })?;
        let mut decoder =
            self.avro_decoder_for(writer_schema_json, header, false, self.batch_size)?;
        let mut decoded: Vec<arrow_array::RecordBatch> = Vec::new();
        for record in &records {
            if let Some(batch) = decoder.decode(&record.value)? {
                decoded.push(batch);
            }
        }
        if let Some(batch) = decoder.flush()?
            && batch.num_rows() > 0
        {
            decoded.push(batch);
        }

        // A writer may leave the record's key field empty because the HFile entry
        // key already holds it. The keys are positional across the whole batch
        // sequence, not per batch, so the offset tracks which records produced
        // which batch.
        let entry_keys: Vec<&str> = records
            .iter()
            .map(|r| {
                r.key_as_str().ok_or_else(|| {
                    CoreError::LogBlockError("an HFile record key is not valid UTF-8".to_string())
                })
            })
            .collect::<Result<Vec<&str>>>()?;

        let mut batches = RecordBatches::new_with_capacity(decoded.len(), 0);
        let mut offset = 0usize;
        for batch in decoded {
            let rows = batch.num_rows();
            let keys = entry_keys.get(offset..offset + rows).ok_or_else(|| {
                CoreError::LogBlockError(format!(
                    "{rows} rows decoded at offset {offset} from {} HFile records; the key of \
                     each row cannot be identified",
                    entry_keys.len()
                ))
            })?;
            batches.push_data_batch(
                fill_empty_entry_keys(batch, keys).map_err(|e| CoreError::HFile(e.to_string()))?,
            );
            offset += rows;
        }
        check_decoded_rows(offset, records.len())?;
        mark_partial_update(batches, header).map(LogBlockContent::Records)
    }

    fn decode_avro_record_content(
        &self,
        mut reader: impl Read,
        header: &HashMap<BlockMetadataKey, String>,
    ) -> Result<RecordBatches> {
        let record_count = read_avro_data_block_prefix(&mut reader, DATA_LOG_AVRO_BLOCK_VERSIONS)?;
        let writer_schema_json = avro_data_block_writer_schema(header)?;

        // The block says how many records it holds, so it is decoded in batches
        // of up to that many rather than `batch_size`: the decoder is rebuilt
        // after every full batch (see `AvroBlockDecoder::decode`), and at
        // `batch_size` rows a block of tens of thousands of records spent more
        // time rebuilding it than decoding some of its columns.
        let batch_rows = (record_count as usize).clamp(1, AVRO_DATA_BATCH_ROWS_MAX);
        let mut decoder = self.avro_decoder_for(writer_schema_json, header, true, batch_rows)?;
        let mut batches =
            RecordBatches::new_with_capacity(record_count as usize / batch_rows + 1, 0);

        let mut body = Vec::new();
        for _ in 0..record_count {
            read_avro_datum(&mut reader, &mut body)?;
            if let Some(batch) = decoder.decode(&body)? {
                batches.push_data_batch(batch);
            }
        }
        if let Some(batch) = decoder.flush()?
            && batch.num_rows() > 0
        {
            batches.push_data_batch(batch);
        }
        check_decoded_rows(batches.num_data_rows(), record_count as usize)?;
        check_content_ends(&mut reader)?;
        Ok(batches)
    }

    fn decode_parquet_record_content(&self, mut reader: impl Read) -> Result<RecordBatches> {
        let mut content_bytes = Vec::new();
        reader.read_to_end(&mut content_bytes)?;
        self.decode_parquet_bytes(Bytes::from(content_bytes))
    }

    fn decode_parquet_bytes(&self, content_bytes: Bytes) -> Result<RecordBatches> {
        // Same legacy `array<map>` encoding the base file path has to handle:
        // parse the footer, rewrite the 2-level list, then build the reader from
        // that metadata. The Arrow build is what rejects the original, so the
        // rewrite has to land between the two.
        let raw =
            panic_as_error(|| Ok(ParquetMetaDataReader::new().parse_and_finish(&content_bytes)?))?;
        let raw = Arc::new(raw);
        let row_count = parquet_row_count(&raw)?;
        let normalized = panic_as_error(|| Ok(normalize_parquet_metadata(raw)))?;
        let arrow_metadata = panic_as_error(|| {
            Ok(ArrowReaderMetadata::try_new(
                normalized,
                ArrowReaderOptions::new(),
            )?)
        })?;
        let mut builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(content_bytes, arrow_metadata)
                .with_batch_size(self.batch_size);

        // Resolved here rather than by the caller because the predicate has to
        // be matched against this block's own schema, which does not exist until
        // its footer is read. A builder that declines reads every row.
        // Withheld when the block needs the logical timestamp repair, as the base
        // file read does (see `with_repair_table_schema`). That costs only the
        // pushdown, the same as a predicate that is not `mor_pk_safe`.
        let row_filter = match (&self.row_filter, &self.table_schema) {
            (Some(build), Some(table))
                if !crate::schema::batch_evolution::schema_needs_logical_type_repair(
                    builder.schema(),
                    table,
                ) =>
            {
                build(builder.parquet_schema(), builder.schema().as_ref())
            }
            (Some(_), table) => {
                log::debug!(
                    "parquet log block {}; not pushing its row filter",
                    if table.is_some() {
                        "needs the logical timestamp repair"
                    } else {
                        "has no table schema to check the logical timestamp repair against"
                    }
                );
                None
            }
            (None, _) => None,
        };
        let filtered = row_filter.is_some();
        if let Some(row_filter) = row_filter {
            builder = builder.with_row_filter(row_filter);
        }
        // The merge compares log and base columns when retaining a prior value.
        // Align Variant layouts, and columns the read needs that the table reads
        // through promotions (an Avro enum the parquet reader returns as Binary,
        // possibly nested), while preserving columns omitted by partial updates.
        let source = builder.schema();
        let needed = |name: &str| {
            self.projection
                .as_ref()
                .is_none_or(|columns| columns.iter().any(|c| c.eq_ignore_ascii_case(name)))
        };
        let mut promoted = Vec::new();
        let logical = self.table_schema.as_ref().and_then(|table| {
            let mut fields = None;
            for (i, field) in source.fields().iter().enumerate() {
                if let Ok(target) = table.field_with_name(field.name())
                    && target.data_type() != field.data_type()
                    && (target.has_valid_extension_type::<parquet::variant::VariantType>()
                        || (needed(field.name())
                            && crate::schema::batch_evolution::promotion_only(
                                field.data_type(),
                                target.data_type(),
                            ) == Some(true)))
                {
                    if !target.has_valid_extension_type::<parquet::variant::VariantType>() {
                        promoted.push(i);
                    }
                    fields.get_or_insert_with(|| source.fields().to_vec())[i] =
                        Arc::new(target.clone().with_nullable(field.is_nullable()));
                }
            }
            fields.map(|f| {
                Arc::new(arrow_schema::Schema::new_with_metadata(
                    f,
                    source.metadata().clone(),
                ))
            })
        });
        let mut parquet_reader = panic_as_error(|| Ok(builder.build()?))?;
        let mut batches = RecordBatches::new();
        while let Some(item) = panic_as_error(|| Ok(parquet_reader.next()))? {
            let batch = item.map_err(CoreError::ArrowError)?;
            batches.push_data_batch(match &logical {
                Some(target) => {
                    // Unshredding a Variant column calls into the parquet crate.
                    let projected = panic_as_error(|| {
                        crate::schema::batch_evolution::project_batch_to_schema(&batch, target)
                    })?;
                    ensure_promotions_kept_values(&batch, &projected, &promoted)?;
                    projected
                }
                None => batch,
            });
        }
        if !filtered {
            check_decoded_rows(batches.num_data_rows(), row_count as usize)?;
        }
        Ok(batches)
    }

    /// The delete records of a delete block's content, one struct per deleted key.
    pub(crate) fn decode_delete_list(mut reader: impl Read) -> Result<StructArray> {
        // A V2 delete block holds Kryo-serialized DeleteRecord objects rather than
        // the Avro HoodieDeleteRecordList of V3, which this reader cannot decode.
        Decoder::validate_log_block_version(&mut reader, &[LogBlockVersion::V3], "delete")?;

        let mut datum_len = [0u8; 4];
        reader.read_exact(&mut datum_len)?;
        let datum_len = u32::from_be_bytes(datum_len) as usize;
        let mut datum = Vec::new();
        read_frame(&mut reader, datum_len, &mut datum)?;
        check_content_ends(&mut reader)?;

        // The whole list is a single Avro datum, so one record decodes the lot:
        // a one-row batch whose only column holds the delete records.
        let mut decoder =
            AvroBlockDecoder::try_new_with_reader(delete_record_list_schema_json(), None, 1)?;
        let Some(batch) = decoder.decode(&datum)?.or(decoder.flush()?) else {
            return Err(CoreError::LogBlockError(
                "Delete block has an empty record list".to_string(),
            ));
        };

        let records = batch
            .column_by_name("deleteRecordList")
            .ok_or_else(|| {
                CoreError::LogBlockError("Delete block has no deleteRecordList".to_string())
            })?
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| CoreError::LogBlockError("deleteRecordList is not a list".to_string()))?
            .value(0);
        let records = records
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                CoreError::LogBlockError("Delete records are not structs".to_string())
            })?;
        Ok(records.clone())
    }

    fn decode_delete_record_content(
        &self,
        reader: impl Read,
        header: &HashMap<BlockMetadataKey, String>,
    ) -> Result<RecordBatches> {
        let records = Self::decode_delete_list(reader)?;
        if records.len() == 0 {
            return Ok(RecordBatches::new());
        }

        let ordering =
            unwrap_ordering_values(records.column_by_name("orderingVal").ok_or_else(|| {
                CoreError::LogBlockError("Delete record has no orderingVal".to_string())
            })?)?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("recordKey", DataType::Utf8, true),
            Field::new("partitionPath", DataType::Utf8, true),
            Field::new("orderingVal", ordering.data_type().clone(), true),
        ]));
        let columns = vec![
            records
                .column_by_name("recordKey")
                .ok_or_else(|| {
                    CoreError::LogBlockError("Delete record has no recordKey".to_string())
                })?
                .clone(),
            records
                .column_by_name("partitionPath")
                .ok_or_else(|| {
                    CoreError::LogBlockError("Delete record has no partitionPath".to_string())
                })?
                .clone(),
            ordering,
        ];

        let mut batches = RecordBatches::new_with_capacity(0, 1);
        let instant_time = header
            .get(&BlockMetadataKey::InstantTime)
            .cloned()
            .unwrap_or_default();
        batches.push_delete_batch(
            RecordBatch::try_new(schema, columns).map_err(CoreError::ArrowError)?,
            instant_time,
        );
        Ok(batches)
    }

    fn decode_hfile_record_content(&self, mut reader: impl Read) -> Result<Vec<HFileRecord>> {
        // Note: HFile blocks do NOT have the 4-byte log block version prefix
        // that Avro blocks have. The content is raw HFile data.
        let mut hfile_bytes = Vec::new();
        reader.read_to_end(&mut hfile_bytes)?;

        if hfile_bytes.is_empty() {
            return Ok(Vec::new());
        }

        let mut hfile_reader =
            HFileReader::new(hfile_bytes).map_err(|e| CoreError::HFile(e.to_string()))?;

        // With a predicate, walk only the blocks its keys can be in. The whole
        // block index is in hand, so this costs an index lookup and saves parsing
        // and decompressing every other block.
        if let Some(predicate) = self.key_predicate.as_ref() {
            let blocks = hfile_reader.blocks_for_predicate(predicate);
            // A block is the smallest readable unit, so a selected block holds
            // keys nobody asked for; only the admitted ones are built.
            let hfile_reader = &hfile_reader;
            return match predicate {
                KeyPredicate::Keys(keys) => {
                    let mut sorted: Vec<&[u8]> = keys.iter().map(String::as_bytes).collect();
                    sorted.sort_unstable();
                    sorted.dedup();
                    decode_blocks_in_parallel(&blocks, |entry| {
                        hfile_reader.records_in_block_matching(entry, &sorted)
                    })
                }
                KeyPredicate::Prefixes(_) => {
                    let matcher = predicate.matcher();
                    decode_blocks_in_parallel(&blocks, |entry| {
                        hfile_reader.records_in_block(entry, |key| matcher.admits(key))
                    })
                }
            };
        }

        hfile_reader
            .collect_records()
            .map_err(|e| CoreError::HFile(e.to_string()))
    }
}

/// Blocks a thread decodes at least, so a thread costs far less to start
/// than the inflating it takes over.
const MIN_BLOCKS_PER_THREAD: usize = 4;

/// Threads that keyed HFile log block decodes may start, shared by every
/// decode in the process, so concurrent lookups split the cores between them
/// rather than each starting a thread per core.
static DECODE_THREADS: std::sync::LazyLock<ThreadBudget> = std::sync::LazyLock::new(|| {
    ThreadBudget::new(std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get))
});

/// A count of threads that may still be started.
struct ThreadBudget(std::sync::atomic::AtomicUsize);

impl ThreadBudget {
    fn new(threads: usize) -> Self {
        Self(std::sync::atomic::AtomicUsize::new(threads))
    }

    /// Up to `wanted` threads, fewer when fewer are left, returned on drop.
    fn take(&self, wanted: usize) -> ThreadPermits<'_> {
        use std::sync::atomic::Ordering;
        let free = self
            .0
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |free| {
                Some(free - wanted.min(free))
            })
            .unwrap_or_else(|free| free);
        ThreadPermits {
            budget: self,
            count: wanted.min(free),
        }
    }
}

struct ThreadPermits<'a> {
    budget: &'a ThreadBudget,
    count: usize,
}

impl Drop for ThreadPermits<'_> {
    fn drop(&mut self) {
        self.budget
            .0
            .fetch_add(self.count, std::sync::atomic::Ordering::AcqRel);
    }
}

/// The records `decode` finds in each of `blocks`, in block order, with the
/// blocks shared out over the calling thread and up to one more thread per
/// core, as many as [`DECODE_THREADS`] has left.
///
/// A metadata table log block written by a bulk load holds every record index
/// entry of its shard, so one lookup can inflate a hundred megabytes from a
/// single log block; on one thread that is the lookup's critical path.
fn decode_blocks_in_parallel(
    blocks: &[BlockIndexEntry],
    decode: impl Fn(&BlockIndexEntry) -> crate::hfile::Result<Vec<HFileRecord>> + Sync,
) -> Result<Vec<HFileRecord>> {
    decode_blocks_with(&DECODE_THREADS, std::thread::Builder::new, blocks, decode)
}

/// [`decode_blocks_in_parallel`] with threads from `budget`, each started
/// from a `thread` builder. A part whose thread fails to start is decoded on
/// the calling thread.
fn decode_blocks_with(
    budget: &ThreadBudget,
    thread: impl Fn() -> std::thread::Builder,
    blocks: &[BlockIndexEntry],
    decode: impl Fn(&BlockIndexEntry) -> crate::hfile::Result<Vec<HFileRecord>> + Sync,
) -> Result<Vec<HFileRecord>> {
    let hfile_error = |e: crate::hfile::HFileError| CoreError::HFile(e.to_string());
    let decode_part = |part: &[BlockIndexEntry]| -> crate::hfile::Result<Vec<HFileRecord>> {
        let mut records = Vec::new();
        for entry in part {
            records.extend(decode(entry)?);
        }
        Ok(records)
    };
    let wanted = std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .min(blocks.len() / MIN_BLOCKS_PER_THREAD);
    let permits = budget.take(wanted.saturating_sub(1));
    if permits.count == 0 {
        return decode_part(blocks).map_err(hfile_error);
    }
    let parts: Vec<&[BlockIndexEntry]> = blocks
        .chunks(blocks.len().div_ceil(permits.count + 1))
        .collect();
    let decode_part = &decode_part;
    let results: Vec<crate::hfile::Result<Vec<HFileRecord>>> = std::thread::scope(|scope| {
        let spawned: Vec<_> = parts[1..]
            .iter()
            .map(|&part| {
                let handle = thread().spawn_scoped(scope, move || decode_part(part)).ok();
                (part, handle)
            })
            .collect();
        let mut results = vec![decode_part(parts[0])];
        for (part, handle) in spawned {
            results.push(match handle {
                Some(handle) => handle
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
                None => decode_part(part),
            });
        }
        results
    });
    let mut records = Vec::new();
    for part in results {
        records.extend(part.map_err(hfile_error)?);
    }
    Ok(records)
}

/// `writer_schema_json`, a top-level Avro record, with its fields narrowed to
/// `columns` (matched ignoring ASCII case), or `None` when that would keep every
/// field or does not give a schema that parses. The kept fields keep the
/// writer's order and types. A named type that a kept field refers to but a
/// dropped field defines is moved to its first use, so the narrowed schema still
/// defines every name it uses.
fn narrow_avro_record(writer_schema_json: &str, columns: &[String]) -> Option<String> {
    use serde_json::Value;
    let mut schema: Value = serde_json::from_str(writer_schema_json).ok()?;
    let top_namespace = avro_namespace(&schema, None);
    let top_name = schema
        .get("name")
        .and_then(|n| n.as_str())
        .map(|n| avro_fullname(n, top_namespace.as_deref()));
    let fields = schema.get_mut("fields")?.as_array_mut()?;
    let (mut kept, dropped): (Vec<Value>, Vec<Value>) = fields.drain(..).partition(|f| {
        f.get("name")
            .and_then(|n| n.as_str())
            .is_some_and(|n| columns.iter().any(|c| c.eq_ignore_ascii_case(n)))
    });
    if dropped.is_empty() {
        return None;
    }
    let mut definitions = HashMap::new();
    for field in &dropped {
        if let Some(t) = field.get("type") {
            collect_avro_definitions(t, top_namespace.as_deref(), &mut definitions);
        }
    }
    let mut defined: std::collections::HashSet<String> = top_name.into_iter().collect();
    for field in kept.iter_mut() {
        if let Some(t) = field.get_mut("type") {
            hoist_avro_definitions(t, top_namespace.as_deref(), &definitions, &mut defined);
        }
    }
    *fields = kept;
    let narrowed = schema.to_string();
    apache_avro::Schema::parse_str(&narrowed).ok()?;
    Some(narrowed)
}

const AVRO_PRIMITIVES: [&str; 8] = [
    "null", "boolean", "int", "long", "float", "double", "bytes", "string",
];

/// The namespace a named type declares, or the one it inherits.
fn avro_namespace(node: &serde_json::Value, enclosing: Option<&str>) -> Option<String> {
    if let Some(ns) = node.get("namespace").and_then(|n| n.as_str()) {
        return (!ns.is_empty()).then(|| ns.to_string());
    }
    if let Some((ns, _)) = node
        .get("name")
        .and_then(|n| n.as_str())
        .and_then(|n| n.rsplit_once('.'))
    {
        return Some(ns.to_string());
    }
    enclosing.map(str::to_string)
}

fn avro_fullname(name: &str, namespace: Option<&str>) -> String {
    match namespace {
        Some(ns) if !name.contains('.') => format!("{ns}.{name}"),
        _ => name.to_string(),
    }
}

fn is_named_avro_type(node: &serde_json::Value) -> bool {
    matches!(
        node.get("type").and_then(|t| t.as_str()),
        Some("record" | "error" | "enum" | "fixed")
    ) && node.get("name").is_some_and(|n| n.is_string())
}

/// Every named type `node` defines, by full name, each with its namespace made
/// explicit so it can be moved to another place in the schema.
fn collect_avro_definitions(
    node: &serde_json::Value,
    enclosing: Option<&str>,
    out: &mut HashMap<String, serde_json::Value>,
) {
    match node {
        serde_json::Value::Array(branches) => {
            for b in branches {
                collect_avro_definitions(b, enclosing, out);
            }
        }
        serde_json::Value::Object(map) => {
            let namespace = avro_namespace(node, enclosing);
            if is_named_avro_type(node) {
                let name = map["name"].as_str().unwrap_or_default();
                let mut definition = node.clone();
                if let (Some(ns), Some(obj)) = (&namespace, definition.as_object_mut()) {
                    obj.entry("namespace")
                        .or_insert_with(|| serde_json::Value::String(ns.clone()));
                }
                out.insert(avro_fullname(name, namespace.as_deref()), definition);
            }
            for key in ["type", "items", "values"] {
                if let Some(child) = map.get(key).filter(|c| !c.is_string() || key != "type") {
                    collect_avro_definitions(child, namespace.as_deref(), out);
                }
            }
            if let Some(fields) = map.get("fields").and_then(|f| f.as_array()) {
                for f in fields {
                    if let Some(t) = f.get("type") {
                        collect_avro_definitions(t, namespace.as_deref(), out);
                    }
                }
            }
        }
        _ => {}
    }
}

/// Replace each reference in `node` to a name that is not yet defined, and that
/// a dropped field defined, with that definition.
fn hoist_avro_definitions(
    node: &mut serde_json::Value,
    enclosing: Option<&str>,
    definitions: &HashMap<String, serde_json::Value>,
    defined: &mut std::collections::HashSet<String>,
) {
    if let serde_json::Value::String(name) = node {
        if AVRO_PRIMITIVES.contains(&name.as_str()) {
            return;
        }
        let fullname = avro_fullname(name, enclosing);
        if defined.contains(&fullname) {
            return;
        }
        if let Some(definition) = definitions.get(&fullname) {
            *node = definition.clone();
        } else {
            return;
        }
    }
    match node {
        serde_json::Value::Array(branches) => {
            for b in branches {
                hoist_avro_definitions(b, enclosing, definitions, defined);
            }
        }
        serde_json::Value::Object(_) => {
            let namespace = avro_namespace(node, enclosing);
            if is_named_avro_type(node) {
                let name = node["name"].as_str().unwrap_or_default().to_string();
                defined.insert(avro_fullname(&name, namespace.as_deref()));
            }
            let map = node.as_object_mut().expect("matched an object");
            for key in ["type", "items", "values"] {
                if let Some(child) = map.get_mut(key) {
                    if key == "type"
                        && child.as_str().is_some_and(|t| {
                            matches!(t, "record" | "error" | "enum" | "fixed" | "array" | "map")
                        })
                    {
                        continue;
                    }
                    hoist_avro_definitions(child, namespace.as_deref(), definitions, defined);
                }
            }
            if let Some(fields) = map.get_mut("fields").and_then(|f| f.as_array_mut()) {
                for f in fields {
                    if let Some(t) = f.get_mut("type") {
                        hoist_avro_definitions(t, namespace.as_deref(), definitions, defined);
                    }
                }
            }
        }
        _ => {}
    }
}

/// A promotion keeps every value, so a null it adds at any depth is a value the
/// table type cannot represent, such as bytes that are not UTF-8 read as text.
fn ensure_promotions_kept_values(
    file: &RecordBatch,
    table: &RecordBatch,
    columns: &[usize],
) -> Result<()> {
    fn nulls(data: &arrow::array::ArrayData) -> usize {
        data.null_count() + data.child_data().iter().map(nulls).sum::<usize>()
    }
    for &i in columns {
        if nulls(&file.column(i).to_data()) != nulls(&table.column(i).to_data()) {
            let field = table.schema_ref().field(i).clone();
            return Err(CoreError::Schema(format!(
                "parquet log block column '{}' holds a value its table type {} cannot represent",
                field.name(),
                field.data_type()
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A keyed decode of an HFile log block with enough blocks to be shared
    /// out over threads returns the wanted cells in key order, every copy of a
    /// repeated key, and nothing for keys the block does not hold.
    #[test]
    fn test_keyed_hfile_decode_over_many_blocks() -> Result<()> {
        let hfile_error = |e: crate::hfile::HFileError| CoreError::HFile(e.to_string());
        let key = |i: usize| format!("key-{i:06}");
        let mut builder = crate::hfile::HFileBuilder::new(512);
        for i in 0..20_000 {
            builder
                .append(key(i).as_bytes(), format!("v{i}").as_bytes())
                .map_err(hfile_error)?;
            if i == 7_777 {
                builder
                    .append(key(i).as_bytes(), b"second")
                    .map_err(hfile_error)?;
            }
        }
        let bytes = builder
            .finish(std::collections::BTreeMap::new())
            .map_err(hfile_error)?;
        let reader = HFileReader::new(bytes.clone()).map_err(hfile_error)?;
        let all = KeyPredicate::Prefixes(vec![String::new()]);
        let blocks = reader.blocks_for_predicate(&all).len();
        assert!(blocks >= 8 * MIN_BLOCKS_PER_THREAD, "{blocks} blocks");

        let wanted = [19_999, 0, 7_777, 12_345, 3];
        let mut keys: Vec<String> = wanted.iter().map(|&i| key(i)).collect();
        keys.push("key-absent".to_string());
        keys.push("a-below-every-key".to_string());
        let records = Decoder::new(Arc::new(HudiConfigs::empty()))
            .with_key_predicate(Some(KeyPredicate::Keys(keys)))
            .decode_hfile_record_content(bytes.as_slice())?;
        let got: Vec<(String, Vec<u8>)> = records
            .iter()
            .map(|r| (r.key_as_str().unwrap().to_string(), r.value().to_vec()))
            .collect();
        let expected: Vec<(String, Vec<u8>)> = [0, 3, 7_777, 7_777, 12_345, 19_999]
            .iter()
            .enumerate()
            .map(|(n, &i)| {
                let value = if n == 3 {
                    b"second".to_vec()
                } else {
                    format!("v{i}").into_bytes()
                };
                (key(i), value)
            })
            .collect();
        assert_eq!(got, expected);
        Ok(())
    }

    /// A prefix decode of an HFile log block over enough blocks to be shared
    /// out over threads returns each admitted cell once, in key order.
    #[test]
    fn test_prefix_hfile_decode_over_many_blocks() -> Result<()> {
        let hfile_error = |e: crate::hfile::HFileError| CoreError::HFile(e.to_string());
        let cell = |i: usize| (format!("key-{i:06}"), format!("v{i}").into_bytes());
        let mut builder = crate::hfile::HFileBuilder::new(512);
        for i in 0..20_000 {
            let (key, value) = cell(i);
            builder
                .append(key.as_bytes(), &value)
                .map_err(hfile_error)?;
        }
        let bytes = builder
            .finish(std::collections::BTreeMap::new())
            .map_err(hfile_error)?;
        // Overlapping prefixes admit a cell once; a prefix above every key
        // admits nothing.
        let predicate = KeyPredicate::Prefixes(
            ["key-015", "key-0123", "key-01", "key-9"]
                .map(str::to_string)
                .to_vec(),
        );
        let reader = HFileReader::new(bytes.clone()).map_err(hfile_error)?;
        let blocks = reader.blocks_for_predicate(&predicate).len();
        assert!(blocks >= 8 * MIN_BLOCKS_PER_THREAD, "{blocks} blocks");

        let records = Decoder::new(Arc::new(HudiConfigs::empty()))
            .with_key_predicate(Some(predicate))
            .decode_hfile_record_content(bytes.as_slice())?;
        let got: Vec<(String, Vec<u8>)> = records
            .iter()
            .map(|r| (r.key_as_str().unwrap().to_string(), r.value().to_vec()))
            .collect();
        let expected: Vec<(String, Vec<u8>)> = (10_000..20_000).map(cell).collect();
        assert_eq!(got, expected);
        Ok(())
    }

    /// `count` index entries whose offsets number them from zero; the
    /// decodes below never read the blocks they point at.
    fn numbered_blocks(count: u64) -> Vec<BlockIndexEntry> {
        (0..count)
            .map(|i| BlockIndexEntry::new(crate::hfile::Key::from_bytes(Vec::new()), None, i, 0))
            .collect()
    }

    /// Whether the blocks are decoded on one thread or several, their records
    /// come back in block order, and a block that fails to decode fails the
    /// whole decode with its error.
    #[test]
    fn test_decode_blocks_in_parallel_keeps_block_order_and_fails_on_a_bad_block() {
        for count in [0, 3, 64] {
            let blocks = numbered_blocks(count);
            let records = decode_blocks_in_parallel(&blocks, |entry| {
                Ok((0..2)
                    .map(|copy| HFileRecord::new(entry.offset.to_be_bytes().to_vec(), vec![copy]))
                    .collect())
            })
            .unwrap();
            let got: Vec<(u64, u8)> = records
                .iter()
                .map(|r| {
                    (
                        u64::from_be_bytes(r.key().try_into().unwrap()),
                        r.value()[0],
                    )
                })
                .collect();
            let expected: Vec<(u64, u8)> = (0..count).flat_map(|i| [(i, 0), (i, 1)]).collect();
            assert_eq!(got, expected, "{count} blocks");

            let bad = count / 2;
            let result = decode_blocks_in_parallel(&blocks, |entry| {
                if entry.offset == bad {
                    Err(crate::hfile::HFileError::InvalidFormat(format!(
                        "block {bad} is corrupt"
                    )))
                } else {
                    Ok(Vec::new())
                }
            });
            if count == 0 {
                assert!(result.unwrap().is_empty());
            } else {
                assert!(
                    matches!(&result, Err(CoreError::HFile(m)) if m.contains(&format!("block {bad} is corrupt"))),
                    "{count} blocks: {result:?}"
                );
            }
        }
    }

    /// The decode starts no more threads than its budget has left, gives them
    /// back when done, and decodes a part on the calling thread when its
    /// thread fails to start; the records come back in block order each way.
    #[test]
    fn test_decode_blocks_with_stays_in_its_thread_budget() {
        let blocks = numbered_blocks(64);
        let caller = std::thread::current().id();
        let run = |budget: &ThreadBudget, thread: fn() -> std::thread::Builder| {
            let threads = std::sync::Mutex::new(std::collections::HashSet::new());
            let records = decode_blocks_with(budget, thread, &blocks, |entry| {
                threads.lock().unwrap().insert(std::thread::current().id());
                Ok(vec![HFileRecord::new(
                    entry.offset.to_be_bytes().to_vec(),
                    Vec::new(),
                )])
            })
            .unwrap();
            let offsets: Vec<u64> = records
                .iter()
                .map(|r| u64::from_be_bytes(r.key().try_into().unwrap()))
                .collect();
            assert_eq!(offsets, (0..64).collect::<Vec<_>>());
            threads.into_inner().unwrap()
        };
        let cores = std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get);

        let budget = ThreadBudget::new(0);
        assert_eq!(
            run(&budget, std::thread::Builder::new),
            [caller].into_iter().collect()
        );

        let budget = ThreadBudget::new(2);
        let threads = run(&budget, std::thread::Builder::new);
        assert!(threads.contains(&caller));
        assert_eq!(threads.len(), 3.min(cores));
        assert_eq!(budget.take(usize::MAX).count, 2);

        // No thread can have a stack this large, so every spawn fails.
        let budget = ThreadBudget::new(2);
        let unstartable = || std::thread::Builder::new().stack_size(1 << 60);
        assert_eq!(run(&budget, unstartable), [caller].into_iter().collect());
        assert_eq!(budget.take(usize::MAX).count, 2);
    }

    /// A panic decoding a block reaches the caller with its payload rather
    /// than ending with the thread it happened on.
    #[test]
    fn test_decode_blocks_in_parallel_propagates_a_panic() {
        for count in [3, 64] {
            let blocks = numbered_blocks(count);
            let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                decode_blocks_in_parallel(&blocks, |entry| {
                    if entry.offset == count - 1 {
                        panic!("block {} panicked", entry.offset);
                    }
                    Ok(Vec::new())
                })
            }));
            let payload = caught.expect_err("the panic reaches the caller");
            assert_eq!(
                payload.downcast_ref::<String>().map(String::as_str),
                Some(format!("block {} panicked", count - 1).as_str()),
            );
        }
    }

    #[test]
    fn narrow_avro_record_keeps_only_the_named_fields_in_writer_order() {
        let writer = r#"{"type":"record","name":"r","fields":[
            {"name":"a","type":"int"},
            {"name":"b","type":["null","string"],"default":null},
            {"name":"c","type":"long"}]}"#;
        let narrowed = narrow_avro_record(writer, &["C".to_string(), "a".to_string()]).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&narrowed).unwrap();
        let names: Vec<&str> = parsed["fields"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["a", "c"]);
        let all = ["a", "b", "c"].map(String::from);
        assert!(narrow_avro_record(writer, &all).is_none());
        assert!(narrow_avro_record("not json", &all).is_none());
    }

    /// A named type defined by a dropped field and used by a kept one moves to
    /// the kept field, so the narrowed schema parses; nested and namespaced
    /// references move too.
    #[test]
    fn narrow_avro_record_keeps_named_types_a_kept_field_uses() {
        let writer = r#"{"type":"record","name":"r","namespace":"ns","fields":[
            {"name":"a","type":{"type":"record","name":"Inner","fields":[
                {"name":"x","type":"int"},
                {"name":"e","type":{"type":"enum","name":"Kind","symbols":["A","B"]}}]}},
            {"name":"f","type":{"type":"fixed","name":"other.Fix","size":4}},
            {"name":"b","type":["null","Inner"],"default":null},
            {"name":"c","type":{"type":"array","items":"Kind"}},
            {"name":"d","type":["null","other.Fix"],"default":null},
            {"name":"g","type":"long"}]}"#;
        assert!(apache_avro::Schema::parse_str(writer).is_ok());
        let columns = ["b", "c", "d"].map(String::from);
        let narrowed = narrow_avro_record(writer, &columns).expect("narrowed");
        let parsed = apache_avro::Schema::parse_str(&narrowed).expect("the narrowed schema parses");
        let apache_avro::Schema::Record(record) = parsed else {
            panic!("a record")
        };
        let names: Vec<&str> = record.fields.iter().map(|f| f.name.as_str()).collect();
        assert_eq!(names, vec!["b", "c", "d"]);
    }

    /// A block decoded with narrowing returns the kept columns exactly as the
    /// full decode does, with nested named types moved by the narrowing.
    #[test]
    fn narrowed_decode_matches_the_full_decode_on_the_kept_columns() -> Result<()> {
        let schema_str = r#"{"type":"record","name":"r","fields":[
            {"name":"a","type":{"type":"record","name":"Inner","fields":[{"name":"x","type":"int"}]}},
            {"name":"id","type":"long"},
            {"name":"b","type":["null","Inner"],"default":null},
            {"name":"name","type":["null","string"],"default":null}]}"#;
        let writer_schema = apache_avro::Schema::parse_str(schema_str)?;
        let inner = |x: i32| AvroValue::Record(vec![("x".to_string(), AvroValue::Int(x))]);
        let mut buf = Vec::new();
        buf.extend_from_slice(&3u32.to_be_bytes());
        buf.extend_from_slice(&3u32.to_be_bytes());
        for i in 0..3i64 {
            let mut record = AvroRecord::new(&writer_schema).unwrap();
            record.put("a", inner(i as i32));
            record.put("id", i);
            record.put("b", AvroValue::Union(1, Box::new(inner(10 + i as i32))));
            record.put(
                "name",
                if i == 1 {
                    AvroValue::Union(0, Box::new(AvroValue::Null))
                } else {
                    AvroValue::Union(1, Box::new(AvroValue::String(format!("n{i}"))))
                },
            );
            let body = to_avro_datum(&writer_schema, record)?;
            buf.extend_from_slice(&(body.len() as u32).to_be_bytes());
            buf.extend_from_slice(&body);
        }
        let header = HashMap::from([(BlockMetadataKey::Schema, schema_str.to_string())]);
        let full = Decoder::new(Arc::new(HudiConfigs::empty()))
            .decode_avro_record_content(buf.as_slice(), &header)?;
        let columns = Arc::new(["id", "b", "name"].map(String::from).to_vec());
        let narrow = Decoder::new(Arc::new(HudiConfigs::empty())).with_projection(Some(columns));
        let narrowed = narrow.decode_avro_record_content(buf.as_slice(), &header)?;
        let full = &full.data_batches[0];
        let narrowed = &narrowed.data_batches[0];
        assert_eq!(narrowed.num_columns(), 3);
        for name in ["id", "b", "name"] {
            assert_eq!(
                narrowed.column_by_name(name).unwrap().to_data(),
                full.column_by_name(name).unwrap().to_data(),
                "{name}"
            );
        }
        // A second block with the same writer schema reuses the narrowing.
        let again = narrow.decode_avro_record_content(buf.as_slice(), &header)?;
        assert_eq!(again.data_batches[0].num_columns(), 3);
        Ok(())
    }

    /// A narrowed block keeps the writer's field order, which need not be the
    /// reader schema's: here narrowing leaves `status` at the position the
    /// reader schema gives `_hoodie_operation`. Whether a record is a delete is
    /// read from the decoded batch's own `_hoodie_operation`, narrowed or not.
    #[test]
    fn narrowed_decode_keeps_the_operation_marker_of_a_reordered_writer_schema() -> Result<()> {
        use crate::file_group::reader_v2::delete_context::DeleteContext;
        use crate::file_group::reader_v2::record_context::RecordContext;

        let schema_str = r#"{"type":"record","name":"r","fields":[
            {"name":"_hoodie_record_key","type":"string"},
            {"name":"note","type":"string"},
            {"name":"_hoodie_operation","type":["null","string"],"default":null},
            {"name":"status","type":"string"}]}"#;
        let writer_schema = apache_avro::Schema::parse_str(schema_str)?;
        let mut buf = Vec::new();
        buf.extend_from_slice(&3u32.to_be_bytes());
        buf.extend_from_slice(&2u32.to_be_bytes());
        // `k1` is deleted; `k2` is an update whose `status` reads like a delete
        // marker.
        for (key, operation, status) in [("k1", "D", "open"), ("k2", "U", "D")] {
            let mut record = AvroRecord::new(&writer_schema).unwrap();
            record.put("_hoodie_record_key", key);
            record.put("note", "n");
            record.put(
                "_hoodie_operation",
                AvroValue::Union(1, Box::new(AvroValue::String(operation.to_string()))),
            );
            record.put("status", status);
            let body = to_avro_datum(&writer_schema, record)?;
            buf.extend_from_slice(&(body.len() as u32).to_be_bytes());
            buf.extend_from_slice(&body);
        }
        let header = HashMap::from([(BlockMetadataKey::Schema, schema_str.to_string())]);

        // The reader schema of a read projected to `status`.
        let reader_schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("status", DataType::Utf8, false),
            Field::new("_hoodie_operation", DataType::Utf8, true),
        ]));
        let columns: Vec<String> = reader_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let delete_context =
            DeleteContext::from_props(&HashMap::new())?.with_reader_schema(reader_schema);
        let record_context = RecordContext::default();
        for projection in [None, Some(Arc::new(columns))] {
            let narrowed = projection.is_some();
            let batches = Decoder::new(Arc::new(HudiConfigs::empty()))
                .with_projection(projection)
                .decode_avro_record_content(buf.as_slice(), &header)?;
            let batch = Arc::new(batches.data_batches[0].clone());
            assert_eq!(batch.num_columns(), if narrowed { 3 } else { 4 });
            let deleted: Vec<bool> = record_context
                .batch_to_buffered_records(&batch, Some(&delete_context))?
                .into_iter()
                .map(|(_, record)| record.is_delete())
                .collect();
            assert_eq!(deleted, vec![true, false], "narrowed: {narrowed}");
        }
        Ok(())
    }

    /// A data block decodes in one batch up to its record count rather than
    /// in `batch_size` batches, and past the cap in batches of the cap, with
    /// the union column intact across the decoder rebuild between them.
    #[test]
    fn an_avro_data_block_decodes_in_batches_of_its_record_count() -> Result<()> {
        let schema_str = r#"{"type":"record","name":"BlockBatchRecord","fields":[
            {"name":"id","type":"long"},
            {"name":"name","type":["null","string"],"default":null}]}"#;
        let writer_schema = apache_avro::Schema::parse_str(schema_str)?;
        let block = |records: u32| -> Result<Vec<u8>> {
            let mut buf = Vec::new();
            buf.extend_from_slice(&3u32.to_be_bytes());
            buf.extend_from_slice(&records.to_be_bytes());
            for i in 0..records as i64 {
                let mut record = AvroRecord::new(&writer_schema).unwrap();
                record.put("id", i);
                record.put(
                    "name",
                    if i % 3 == 0 {
                        AvroValue::Union(0, Box::new(AvroValue::Null))
                    } else {
                        AvroValue::Union(1, Box::new(AvroValue::String(format!("n{i}"))))
                    },
                );
                let body = to_avro_datum(&writer_schema, record)?;
                buf.extend_from_slice(&(body.len() as u32).to_be_bytes());
                buf.extend_from_slice(&body);
            }
            Ok(buf)
        };
        let header = HashMap::from([(BlockMetadataKey::Schema, schema_str.to_string())]);
        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()));

        for (records, expected) in [
            (0u32, vec![]),
            (3_000, vec![3_000]),
            (
                AVRO_DATA_BATCH_ROWS_MAX as u32,
                vec![AVRO_DATA_BATCH_ROWS_MAX],
            ),
            (
                70_000,
                vec![AVRO_DATA_BATCH_ROWS_MAX, 70_000 - AVRO_DATA_BATCH_ROWS_MAX],
            ),
        ] {
            let batches =
                decoder.decode_avro_record_content(block(records)?.as_slice(), &header)?;
            let sizes: Vec<usize> = batches.data_batches.iter().map(|b| b.num_rows()).collect();
            assert_eq!(sizes, expected, "{records} records");
            let mut next_id = 0i64;
            for batch in &batches.data_batches {
                let ids = batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let names = batch
                    .column_by_name("name")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    assert_eq!(ids.value(row), next_id);
                    assert_eq!(names.is_null(row), next_id % 3 == 0, "id {next_id}");
                    next_id += 1;
                }
            }
            assert_eq!(next_id, records as i64);
        }
        Ok(())
    }

    /// A block setup is shared only between blocks whose writer schema,
    /// reader schema, projection and partiality all match.
    #[test]
    fn avro_block_setups_are_shared_only_for_the_same_inputs() -> Result<()> {
        let writer = r#"{"type":"record","name":"SetupKeyRecord","fields":[
            {"name":"id","type":"long"},
            {"name":"a","type":["null","string"],"default":null},
            {"name":"b","type":["null","string"],"default":null}]}"#;
        let configs = Arc::new(HudiConfigs::empty());
        let projected = |columns: &[&str]| {
            Decoder::new(configs.clone()).with_projection(Some(Arc::new(
                columns.iter().map(|c| c.to_string()).collect(),
            )))
        };
        let id_a = projected(&["id", "a"]);
        let first = id_a.avro_block_setup(writer, false, true)?;
        let again = projected(&["id", "a"]).avro_block_setup(writer, false, true)?;
        assert!(
            Arc::ptr_eq(&first, &again),
            "a second decoder with the same inputs reuses the setup"
        );
        let id_b = projected(&["id", "b"]).avro_block_setup(writer, false, true)?;
        assert!(!Arc::ptr_eq(&first, &id_b), "another projection");
        let partial = id_a.avro_block_setup(writer, true, true)?;
        assert!(!Arc::ptr_eq(&first, &partial), "a partial-update block");
        assert!(
            partial.reader_schema_json.is_none(),
            "a partial-update block decodes at its own schema"
        );
        let whole = id_a.avro_block_setup(writer, false, false)?;
        assert!(!Arc::ptr_eq(&first, &whole), "a block decoded whole");
        assert_ne!(
            first.reader_schema_json, whole.reader_schema_json,
            "the narrowed block resolves to the projection"
        );
        Ok(())
    }

    use crate::file_group::log_file::log_block::LogBlockVersion;
    use apache_avro::to_avro_datum;
    use apache_avro::types::Record as AvroRecord;
    use apache_avro::types::Value as AvroValue;
    use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use parquet::arrow::ArrowWriter;
    use std::io::{BufReader, Cursor};
    use std::sync::Arc;

    #[test]
    fn test_shredded_variant_log_reconstructs_before_reader_resolution() -> Result<()> {
        use parquet::variant::{VariantArray, VariantType};
        let writer_json = r#"{"type":"record","name":"root","fields":[{"name":"v","type":{"type":"record","name":"v","logicalType":"variant","fields":[{"name":"metadata","type":"bytes"},{"name":"value","type":["null","bytes"]},{"name":"typed_value","type":["null","long"]}]}}]}"#;
        let required_json = r#"{"type":"record","name":"root","fields":[{"name":"v","type":{"type":"record","name":"v","logicalType":"variant","fields":[{"name":"metadata","type":"bytes"},{"name":"value","type":["null","bytes"]}]}}]}"#;
        let writer = apache_avro::Schema::parse_str(writer_json)?;
        let datum = AvroValue::Record(vec![(
            "v".into(),
            AvroValue::Record(vec![
                ("metadata".into(), AvroValue::Bytes(vec![1, 0, 0])),
                (
                    "value".into(),
                    AvroValue::Union(0, Box::new(AvroValue::Null)),
                ),
                (
                    "typed_value".into(),
                    AvroValue::Union(1, Box::new(AvroValue::Long(42))),
                ),
            ]),
        )]);
        let body = to_avro_datum(&writer, datum)?;
        let mut buf = Vec::new();
        buf.extend_from_slice(&3u32.to_be_bytes());
        buf.extend_from_slice(&1u32.to_be_bytes());
        buf.extend_from_slice(&(body.len() as u32).to_be_bytes());
        buf.extend(body);
        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()))
            .with_reader_schema(Some(required_json.into()));
        let header = HashMap::from([(BlockMetadataKey::Schema, writer_json.into())]);
        let batches = decoder.decode_avro_record_content(buf.as_slice(), &header)?;
        let batch = &batches.data_batches[0];
        batch
            .schema()
            .field(0)
            .try_extension_type::<VariantType>()?;
        assert_eq!(
            VariantArray::try_new(batch.column(0))?
                .try_value(0)?
                .as_int64(),
            Some(42)
        );
        Ok(())
    }

    #[test]
    fn test_decode_avro_content() -> Result<()> {
        // Create Avro schema
        let schema_str = r#"{
            "type": "record",
            "name": "TestRecord",
            "fields": [
                {"name": "id", "type": "long"},
                {"name": "name", "type": ["null", "string"]}
            ]
        }"#;
        let writer_schema = apache_avro::Schema::parse_str(schema_str)?;

        // Create in-memory buffer and write the data
        let mut buf = Vec::new();

        // Write format version (3)
        buf.extend_from_slice(&3u32.to_be_bytes());

        // Write record count (2)
        buf.extend_from_slice(&2u32.to_be_bytes());

        // Create records
        let mut record1 = AvroRecord::new(&writer_schema).unwrap();
        record1.put("id", 42i64);
        record1.put("name", Some("Alice"));

        let mut record2 = AvroRecord::new(&writer_schema).unwrap();
        record2.put("id", 43i64);
        record2.put("name", None::<String>);

        // Function to write a record with its size
        let write_record = |buf: &mut Vec<u8>, record: AvroRecord| -> Result<()> {
            // Convert record to Avro format
            let record_bytes = to_avro_datum(&writer_schema, record)?;

            // Write record size to buffer
            buf.extend_from_slice(&(record_bytes.len() as u32).to_be_bytes());

            // Write record bytes to buffer
            buf.extend_from_slice(&record_bytes);

            Ok(())
        };

        // Write both records
        write_record(&mut buf, record1)?;
        write_record(&mut buf, record2)?;

        // Create decoder and test
        let hudi_configs = HudiConfigs::empty();
        let decoder = Decoder::new(Arc::new(hudi_configs));
        let reader = Cursor::new(buf);

        let mut header = HashMap::new();
        header.insert(BlockMetadataKey::Schema, schema_str.to_string());
        let batches = decoder.decode_avro_record_content(reader, &header)?;

        // Verify results
        assert_eq!(batches.num_data_batches(), 1, "Should have 1 batch");
        assert_eq!(batches.num_data_rows(), 2, "Batch should have 2 rows");

        // Verify first row values
        let batch = &batches.data_batches[0];
        let id_array = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(id_array.value(0), 42);
        assert_eq!(id_array.value(1), 43);

        // Verify second row values
        let name_array = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(name_array.value(0), "Alice");
        assert!(name_array.is_null(1), "Second name value should be null");

        Ok(())
    }

    /// A partial-update block carries only the columns that were written, and
    /// must stay that way.
    ///
    /// The merge distinguishes "this column was not in the update" from "this
    /// column was set to null", and the block's own schema is the only place
    /// that signal exists. Decoding is against that schema and never against a
    /// wider table schema, so the narrowness survives.
    ///
    /// If a reader schema is ever supplied here — for Avro resolution or
    /// extended promotion — a block carrying `IsPartial` has to keep decoding
    /// against its own schema, or the absent columns get fabricated and the
    /// signal is gone.
    /// A block written before a column was promoted to string still reads.
    ///
    /// Avro refuses to build a reader for `int -> string`, so without the
    /// extended-promotion path this read fails outright with "Illegal
    /// promotion Int to String". The
    /// block decodes at its own schema and is converted afterwards.
    #[test]
    fn test_extended_promotion_int_to_string_rewrites() -> Result<()> {
        let writer_json =
            r#"{"type":"record","name":"TestRecord","fields":[{"name":"num","type":"int"}]}"#;
        let required_json =
            r#"{"type":"record","name":"TestRecord","fields":[{"name":"num","type":"string"}]}"#;
        let writer_schema = apache_avro::Schema::parse_str(writer_json)?;

        let mut buf = Vec::new();
        buf.extend_from_slice(&3u32.to_be_bytes());
        buf.extend_from_slice(&1u32.to_be_bytes());
        let mut record = AvroRecord::new(&writer_schema).unwrap();
        record.put("num", 42i32);
        let body = to_avro_datum(&writer_schema, record)?;
        buf.extend_from_slice(&(body.len() as u32).to_be_bytes());
        buf.extend_from_slice(&body);

        let header = HashMap::from([(BlockMetadataKey::Schema, writer_json.to_string())]);
        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()))
            .with_reader_schema(Some(required_json.to_string()));
        let batches = decoder.decode_avro_record_content(buf.as_slice(), &header)?;

        let batch = &batches.data_batches[0];
        assert_eq!(batch.schema().field(0).data_type(), &DataType::Utf8);
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .expect("promoted to string");
        assert_eq!(col.value(0), "42");
        Ok(())
    }

    /// A float promoted to string has to read the way Java renders it. A plain
    /// cast of `1.1f32` gives `1.100000023841858`, which is not what the table
    /// says.
    #[test]
    fn test_extended_promotion_float_to_string_matches_java() -> Result<()> {
        let writer_json =
            r#"{"type":"record","name":"TestRecord","fields":[{"name":"f","type":"float"}]}"#;
        let required_json =
            r#"{"type":"record","name":"TestRecord","fields":[{"name":"f","type":"string"}]}"#;
        let writer_schema = apache_avro::Schema::parse_str(writer_json)?;

        let mut buf = Vec::new();
        buf.extend_from_slice(&3u32.to_be_bytes());
        buf.extend_from_slice(&1u32.to_be_bytes());
        let mut record = AvroRecord::new(&writer_schema).unwrap();
        record.put("f", 1.1f32);
        let body = to_avro_datum(&writer_schema, record)?;
        buf.extend_from_slice(&(body.len() as u32).to_be_bytes());
        buf.extend_from_slice(&body);

        let header = HashMap::from([(BlockMetadataKey::Schema, writer_json.to_string())]);
        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()))
            .with_reader_schema(Some(required_json.to_string()));
        let batches = decoder.decode_avro_record_content(buf.as_slice(), &header)?;

        let col = batches.data_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .expect("promoted to string");
        assert_eq!(
            col.value(0),
            "1.1",
            "a plain f32 cast would give 1.100000023841858"
        );
        Ok(())
    }

    /// The ordering value arrives wrapped in a union of per-type records; the
    /// merge wants the value. One populated branch, unwrapped to its `value`.
    #[test]
    fn test_unwrap_ordering_values_takes_the_populated_branch() {
        use arrow_array::{Int64Array, UnionArray};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::{Fields, UnionFields};

        let wrapped = StructArray::new(
            Fields::from(vec![Field::new("value", DataType::Int64, false)]),
            vec![Arc::new(Int64Array::from(vec![4000, 3000])) as ArrayRef],
            None,
        );
        let union_fields = UnionFields::try_new(
            vec![3],
            vec![Field::new(
                "LongWrapper",
                wrapped.data_type().clone(),
                false,
            )],
        )
        .unwrap();
        let union = UnionArray::try_new(
            union_fields,
            ScalarBuffer::from(vec![3i8, 3i8]),
            Some(ScalarBuffer::from(vec![0i32, 1i32])),
            vec![Arc::new(wrapped) as ArrayRef],
        )
        .unwrap();

        let out = unwrap_ordering_values(&(Arc::new(union) as ArrayRef)).unwrap();
        let out = out.as_any().downcast_ref::<Int64Array>().expect("i64");
        assert_eq!(out.value(0), 4000);
        assert_eq!(out.value(1), 3000);
    }

    #[test]
    fn test_unwrap_ordering_values_mixes_default_int_with_longs() {
        use arrow_array::{Int32Array, Int64Array, UnionArray};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::UnionFields;

        let wrap = |value: ArrayRef| {
            Arc::new(StructArray::new(
                vec![Field::new("value", value.data_type().clone(), false)].into(),
                vec![value],
                None,
            )) as ArrayRef
        };
        let ints = wrap(Arc::new(Int32Array::from(vec![0])));
        let longs = wrap(Arc::new(Int64Array::from(vec![7, 0])));
        let fields = UnionFields::try_new(
            [2, 3],
            [
                Field::new("IntWrapper", ints.data_type().clone(), false),
                Field::new("LongWrapper", longs.data_type().clone(), false),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            fields,
            ScalarBuffer::from(vec![3i8, 2, 3]),
            Some(ScalarBuffer::from(vec![0i32, 0, 1])),
            vec![ints, longs],
        )
        .unwrap();

        let values = unwrap_ordering_values(&(Arc::new(union) as ArrayRef)).unwrap();
        let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), [Some(7), None, Some(0)]);
    }

    /// A block writes one ordering type. Two in the same block cannot both
    /// become one column, so it is rejected rather than silently reduced to
    /// whichever branch came first.
    #[test]
    fn test_unwrap_ordering_values_rejects_mixed_branches() {
        use arrow_array::{Int32Array, Int64Array, UnionArray};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::{Fields, UnionFields};

        let ints = StructArray::new(
            Fields::from(vec![Field::new("value", DataType::Int32, false)]),
            vec![Arc::new(Int32Array::from(vec![7])) as ArrayRef],
            None,
        );
        let longs = StructArray::new(
            Fields::from(vec![Field::new("value", DataType::Int64, false)]),
            vec![Arc::new(Int64Array::from(vec![4000])) as ArrayRef],
            None,
        );
        let union_fields = UnionFields::try_new(
            vec![2, 3],
            vec![
                Field::new("IntWrapper", ints.data_type().clone(), false),
                Field::new("LongWrapper", longs.data_type().clone(), false),
            ],
        )
        .unwrap();
        let union = UnionArray::try_new(
            union_fields,
            ScalarBuffer::from(vec![2i8, 3i8]),
            Some(ScalarBuffer::from(vec![0i32, 0i32])),
            vec![Arc::new(ints) as ArrayRef, Arc::new(longs) as ArrayRef],
        )
        .unwrap();

        let err = unwrap_ordering_values(&(Arc::new(union) as ArrayRef)).unwrap_err();
        assert!(
            err.to_string().contains("mixes ordering types"),
            "got: {err}"
        );
    }

    /// The block version is the first four bytes of a block's content. A data
    /// log's Avro data block is understood at V2 and V3 (an archive file's also
    /// at V1, see `ARCHIVE_AVRO_BLOCK_VERSIONS`); any other version is refused
    /// rather than decoded as if it were V3, which would misread every byte after
    /// it.
    #[test]
    fn test_decode_content_rejects_an_unsupported_block_version() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&1u32.to_be_bytes());
        buf.extend_from_slice(&0u32.to_be_bytes());
        let header = HashMap::from([(BlockMetadataKey::Schema, "{}".to_string())]);
        let err = Decoder::new(Arc::new(HudiConfigs::empty()))
            .decode_avro_record_content(buf.as_slice(), &header)
            .expect_err("a V1 block must be refused");
        assert!(
            err.to_string().contains("Avro data block version V1"),
            "the error must name the version, got: {err}"
        );
    }

    /// A table version 5 writer stamps its Avro data blocks V2, with the same
    /// layout as V3 (version, record count, records), so they decode the same.
    #[test]
    fn test_decode_avro_content_at_block_version_2() -> Result<()> {
        let schema_str = r#"{"type": "record", "name": "TestRecord",
            "fields": [{"name": "id", "type": "long"}]}"#;
        let writer_schema = apache_avro::Schema::parse_str(schema_str)?;
        let mut buf = Vec::new();
        buf.extend_from_slice(&2u32.to_be_bytes());
        buf.extend_from_slice(&2u32.to_be_bytes());
        for id in [7i64, 8] {
            let mut record = AvroRecord::new(&writer_schema).unwrap();
            record.put("id", id);
            let bytes = to_avro_datum(&writer_schema, record)?;
            buf.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            buf.extend_from_slice(&bytes);
        }
        let header = HashMap::from([(BlockMetadataKey::Schema, schema_str.to_string())]);
        let batches = Decoder::new(Arc::new(HudiConfigs::empty()))
            .decode_avro_record_content(Cursor::new(buf), &header)?;
        assert_eq!(batches.num_data_rows(), 2);
        let ids = batches.data_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!((ids.value(0), ids.value(1)), (7, 8));
        Ok(())
    }

    /// A V2 delete block holds Kryo-serialized records, not the Avro list of V3,
    /// so it is refused by name rather than misread as Avro.
    #[test]
    fn test_decode_delete_content_rejects_block_version_2() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&2u32.to_be_bytes());
        buf.extend_from_slice(&0u32.to_be_bytes());
        let err = Decoder::new(Arc::new(HudiConfigs::empty()))
            .decode_delete_record_content(buf.as_slice(), &HashMap::new())
            .expect_err("a V2 delete block must be refused");
        assert!(
            err.to_string().contains("delete block version V2"),
            "the error must name the block and version, got: {err}"
        );
    }

    /// An Avro block records the schema it was written with in its header. With
    /// none there is nothing to decode against, so the read stops rather than
    /// guessing at the table's current schema — which would misread a block
    /// written before an evolution.
    #[test]
    fn test_decode_avro_content_without_a_schema_header_is_an_error() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&3u32.to_be_bytes());
        buf.extend_from_slice(&0u32.to_be_bytes());
        let err = Decoder::new(Arc::new(HudiConfigs::empty()))
            .decode_avro_record_content(buf.as_slice(), &HashMap::new())
            .expect_err("a block with no schema header must be refused");
        assert!(err.to_string().contains("Schema not found"), "got: {err}");
    }

    /// `orderingVal` is a union of per-type wrapper records, so a decode yields
    /// a union of one-field structs and the merge wants the value. Anything else
    /// is refused rather than reduced to something that looks like a value.
    #[test]
    fn test_unwrap_ordering_values_rejects_a_non_union() {
        let plain: ArrayRef = Arc::new(Int64Array::from(vec![1i64, 2]));
        let err = unwrap_ordering_values(&plain).expect_err("a non-union must be refused");
        assert!(
            err.to_string().contains("union"),
            "the error must say what it expected, got: {err}"
        );
    }

    /// A union with no rows has no populated branch to unwrap, so it passes
    /// through unchanged rather than erroring on the absence.
    #[test]
    fn test_unwrap_ordering_values_passes_an_empty_union_through() {
        use arrow_array::{Int32Array, UnionArray};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::{Fields, UnionFields};
        let ints = StructArray::new(
            Fields::from(vec![Field::new("value", DataType::Int32, false)]),
            vec![Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef],
            None,
        );
        let union_fields = UnionFields::try_new(
            vec![2],
            vec![Field::new("IntWrapper", ints.data_type().clone(), false)],
        )
        .unwrap();
        let union = UnionArray::try_new(
            union_fields,
            ScalarBuffer::from(Vec::<i8>::new()),
            Some(ScalarBuffer::from(Vec::<i32>::new())),
            vec![Arc::new(ints) as ArrayRef],
        )
        .unwrap();
        let src: ArrayRef = Arc::new(union);
        let out = unwrap_ordering_values(&src).expect("an empty union is not an error");
        assert_eq!(out.len(), 0);
    }

    /// A wrapper is one field — the value. More than one means the block was not
    /// written by the writer this decode assumes, and picking a field would be a
    /// guess about which one carries the ordering value.
    #[test]
    fn test_unwrap_ordering_values_rejects_a_multi_field_wrapper() {
        use arrow_array::{Int32Array, UnionArray};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::{Fields, UnionFields};
        let wrapper = StructArray::new(
            Fields::from(vec![
                Field::new("value", DataType::Int32, false),
                Field::new("extra", DataType::Int32, false),
            ]),
            vec![
                Arc::new(Int32Array::from(vec![7])) as ArrayRef,
                Arc::new(Int32Array::from(vec![8])) as ArrayRef,
            ],
            None,
        );
        let union_fields = UnionFields::try_new(
            vec![2],
            vec![Field::new("IntWrapper", wrapper.data_type().clone(), false)],
        )
        .unwrap();
        let union = UnionArray::try_new(
            union_fields,
            ScalarBuffer::from(vec![2i8]),
            Some(ScalarBuffer::from(vec![0i32])),
            vec![Arc::new(wrapper) as ArrayRef],
        )
        .unwrap();
        let src: ArrayRef = Arc::new(union);
        let err = unwrap_ordering_values(&src).expect_err("a two-field wrapper must be refused");
        assert!(err.to_string().contains("one field"), "got: {err}");
    }

    #[test]
    fn test_decode_avro_partial_update_block_keeps_narrow_schema() -> Result<()> {
        // The table has id + name; this block carries only id.
        let partial_schema_str =
            r#"{"type":"record","name":"TestRecord","fields":[{"name":"id","type":"long"}]}"#;
        let writer_schema = apache_avro::Schema::parse_str(partial_schema_str)?;

        let mut buf = Vec::new();
        buf.extend_from_slice(&3u32.to_be_bytes());
        buf.extend_from_slice(&1u32.to_be_bytes());
        let mut record = AvroRecord::new(&writer_schema).unwrap();
        record.put("id", 7i64);
        let record_bytes = to_avro_datum(&writer_schema, record)?;
        buf.extend_from_slice(&(record_bytes.len() as u32).to_be_bytes());
        buf.extend_from_slice(&record_bytes);

        let header = HashMap::from([
            (BlockMetadataKey::Schema, partial_schema_str.to_string()),
            (BlockMetadataKey::IsPartial, "true".to_string()),
        ]);
        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()));
        let batches = decoder.decode_avro_record_content(buf.as_slice(), &header)?;

        assert_eq!(batches.num_data_rows(), 1);
        let batch = &batches.data_batches[0];
        assert_eq!(
            batch.num_columns(),
            1,
            "a partial block must not be widened to the table schema"
        );
        assert_eq!(batch.schema().field(0).name(), "id");
        Ok(())
    }

    /// Regression test: `IS_PARTIAL=false` marks a FULL block.
    ///
    /// Reading the flag by its mere presence would turn every full block from a
    /// writer that spells the negative case out into a partial one — decoded at
    /// its own schema, skipping the resolution up to the reader's, which is
    /// what delivers a promoted column in the promoted type. Java reads the
    /// value (`Boolean.parseBoolean(getOrDefault(IS_PARTIAL, "false"))`), so
    /// this does too.
    #[test]
    fn test_decode_avro_is_partial_false_resolves_to_the_reader_schema() -> Result<()> {
        // Written narrow; the reader schema promotes `id` to a wider type and
        // adds `name`, which only the resolving path can deliver.
        let writer_schema_str =
            r#"{"type":"record","name":"TestRecord","fields":[{"name":"id","type":"int"}]}"#;
        let reader_schema_str = r#"{"type":"record","name":"TestRecord","fields":[{"name":"id","type":"long"},{"name":"name","type":["null","string"],"default":null}]}"#;
        let writer_schema = apache_avro::Schema::parse_str(writer_schema_str)?;

        let mut buf = Vec::new();
        buf.extend_from_slice(&3u32.to_be_bytes());
        buf.extend_from_slice(&1u32.to_be_bytes());
        let mut record = AvroRecord::new(&writer_schema).unwrap();
        record.put("id", 7i32);
        let record_bytes = to_avro_datum(&writer_schema, record)?;
        buf.extend_from_slice(&(record_bytes.len() as u32).to_be_bytes());
        buf.extend_from_slice(&record_bytes);

        let header = HashMap::from([
            (BlockMetadataKey::Schema, writer_schema_str.to_string()),
            (BlockMetadataKey::IsPartial, "false".to_string()),
        ]);
        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()))
            .with_reader_schema(Some(reader_schema_str.to_string()));
        let batches = decoder.decode_avro_record_content(buf.as_slice(), &header)?;

        let batch = &batches.data_batches[0];
        assert_eq!(
            batch.num_columns(),
            2,
            "IS_PARTIAL=false is a full block, so it resolves up to the reader schema"
        );
        assert_eq!(
            batch.schema().field_with_name("id")?.data_type(),
            &DataType::Int64,
            "the promoted column must arrive promoted"
        );
        Ok(())
    }

    /// Only a block whose header says `IS_PARTIAL=true` has its batches marked
    /// partial, so the merge can tell a partial record from a full one that
    /// carries the same columns.
    #[test]
    fn test_mark_partial_update_marks_only_partial_blocks() -> Result<()> {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)])),
            vec![Arc::new(arrow_array::Int32Array::from(vec![1, 2]))],
        )?;
        let marked_value = |header: HashMap<BlockMetadataKey, String>| -> Result<Option<String>> {
            let batches = mark_partial_update(
                RecordBatches::new_with_data_batches(vec![batch.clone(), batch.clone()]),
                &header,
            )?;
            let values: Vec<Option<String>> = batches
                .data_batches
                .iter()
                .map(|b| {
                    b.schema()
                        .metadata()
                        .get(PARTIAL_UPDATE_SCHEMA_KEY)
                        .cloned()
                })
                .collect();
            assert!(values.windows(2).all(|w| w[0] == w[1]));
            Ok(values[0].clone())
        };
        assert_eq!(
            marked_value(HashMap::from([(
                BlockMetadataKey::IsPartial,
                "TRUE".to_string()
            )]))?,
            Some("true".to_string())
        );
        assert_eq!(
            marked_value(HashMap::from([(
                BlockMetadataKey::IsPartial,
                "false".to_string()
            )]))?,
            None
        );
        assert_eq!(marked_value(HashMap::new())?, None);
        Ok(())
    }

    /// A parquet log block written by the Hudi Avro write path carries its
    /// `array<map>` column as a legacy 2-level list, which the parquet→arrow
    /// builder rejects with "Map cannot be repeated" unless the schema is
    /// normalized first. The block is unreadable without it, so returning rows
    /// at all is the assertion.
    #[test]
    fn test_decode_parquet_content_accepts_a_legacy_two_level_list() -> Result<()> {
        const LEGACY_2LEVEL: &[u8] =
            include_bytes!("../../../tests/data/i3/legacy_2level_repeated_map.parquet");

        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()));
        let batches = decoder.decode_parquet_record_content(LEGACY_2LEVEL)?;

        assert!(
            batches.num_data_rows() > 0,
            "a legacy 2-level list block must decode"
        );
        Ok(())
    }

    #[test]
    fn test_decode_parquet_content() -> Result<()> {
        // Create sample parquet bytes
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ]));

        let ids = Int64Array::from(vec![1, 2, 3]);
        let names = StringArray::from(vec!["a", "b", "c"]);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(ids) as ArrayRef, Arc::new(names) as ArrayRef],
        )?;

        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, None)?;
            writer.write(&batch)?;
            writer.close()?;
        }

        let hudi_configs = HudiConfigs::empty();
        let decoder = Decoder::new(Arc::new(hudi_configs));
        let bytes = Bytes::from(buf);
        let mut reader = BufReader::with_capacity(bytes.len(), Cursor::new(bytes));

        let batches = decoder.decode_parquet_record_content(&mut reader)?;
        assert_eq!(batches.num_data_batches(), 1);
        assert_eq!(batches.num_data_rows(), 3);

        Ok(())
    }

    /// Union positions in `HoodieDeleteRecordList.avsc`: 0 = null,
    /// 3 = `LongWrapper`, 12 = `ArrayWrapper`.
    fn delete_record_with_ordering(key: &str, ordering: AvroValue) -> AvroValue {
        AvroValue::Record(vec![
            (
                "recordKey".to_string(),
                AvroValue::Union(1, Box::new(AvroValue::String(key.to_string()))),
            ),
            (
                "partitionPath".to_string(),
                AvroValue::Union(1, Box::new(AvroValue::String(String::new()))),
            ),
            ("orderingVal".to_string(), ordering),
        ])
    }

    fn long_wrapper(value: i64) -> AvroValue {
        AvroValue::Union(
            3,
            Box::new(AvroValue::Record(vec![(
                "value".to_string(),
                AvroValue::Long(value),
            )])),
        )
    }

    fn null_ordering() -> AvroValue {
        AvroValue::Union(0, Box::new(AvroValue::Null))
    }

    fn array_wrapper(values: Vec<AvroValue>) -> AvroValue {
        AvroValue::Union(
            12,
            Box::new(AvroValue::Record(vec![(
                "wrappedValues".to_string(),
                AvroValue::Union(1, Box::new(AvroValue::Array(values))),
            )])),
        )
    }

    /// Serialize delete records into the block-content byte layout
    /// `decode_delete_record_content` reads: version, datum length, datum.
    fn delete_block_bytes(records: Vec<AvroValue>) -> Result<Vec<u8>> {
        let schema = crate::schema::delete::avro_schema_for_delete_record_list()?;
        let value = AvroValue::Record(vec![(
            "deleteRecordList".to_string(),
            AvroValue::Array(records),
        )]);
        let datum = to_avro_datum(schema, value)?;
        let mut buf = Vec::new();
        buf.extend_from_slice(&(LogBlockVersion::V3 as u32).to_be_bytes());
        buf.extend_from_slice(&(datum.len() as u32).to_be_bytes());
        buf.extend_from_slice(&datum);
        Ok(buf)
    }

    fn decode_delete_block(records: Vec<AvroValue>) -> Result<RecordBatches> {
        let buf = delete_block_bytes(records)?;
        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()));
        decoder.decode_delete_record_content(Cursor::new(buf), &HashMap::new())
    }

    fn ordering_column(batches: &RecordBatches) -> ArrayRef {
        batches.delete_batches[0].0.column(2).clone()
    }

    /// Regression test: a delete written without an ordering value shares its block
    /// with typed ones: null is a union branch, not a second ordering type.
    /// The null slot decodes as a null cell, which the merge treats as a
    /// natural-order delete, matching Hudi.
    #[test]
    fn test_delete_block_null_ordering_among_typed_decodes_as_null_slots() -> Result<()> {
        let batches = decode_delete_block(vec![
            delete_record_with_ordering("k0", null_ordering()),
            delete_record_with_ordering("k1", long_wrapper(5)),
            delete_record_with_ordering("k2", null_ordering()),
        ])?;

        let ordering = ordering_column(&batches);
        let ordering = ordering.as_any().downcast_ref::<Int64Array>().unwrap();
        assert!(ordering.is_null(0));
        assert_eq!(ordering.value(1), 5);
        assert!(ordering.is_null(2));
        Ok(())
    }

    /// Regression test: a block whose deletes all carry no ordering value must not
    /// produce a `DataType::Null` column, which no ordering reader accepts.
    #[test]
    fn test_delete_block_all_null_ordering_decodes_readably() -> Result<()> {
        let batches = decode_delete_block(vec![
            delete_record_with_ordering("k0", null_ordering()),
            delete_record_with_ordering("k1", null_ordering()),
        ])?;

        let ordering = ordering_column(&batches);
        assert_ne!(ordering.data_type(), &DataType::Null);
        assert_eq!(ordering.null_count(), 2);
        Ok(())
    }

    /// Regression test: multiple ordering fields serialize to `ArrayWrapper`, whose
    /// composite value only the per-row union decode can represent. The union
    /// passes through whole and decodes to the composite the merge compares,
    /// so a stale composite delete can lose to a newer row instead of the read
    /// failing (or the delete winning unconditionally).
    #[test]
    fn test_delete_block_array_wrapper_ordering_decodes_as_composite() -> Result<()> {
        use crate::file_group::reader_v2::buffered_record::OrderingValue;
        use crate::file_group::reader_v2::record_context::RecordContext;

        let batches = decode_delete_block(vec![
            delete_record_with_ordering(
                "k0",
                array_wrapper(vec![long_wrapper(9), long_wrapper(1)]),
            ),
            delete_record_with_ordering("k1", long_wrapper(7)),
        ])?;

        let ordering = ordering_column(&batches);
        assert!(matches!(ordering.data_type(), DataType::Union(_, _)));

        let record_context = RecordContext::new(&HashMap::new(), String::new());
        let entries =
            record_context.delete_batch_to_keys_with_ordering(&batches.delete_batches[0].0)?;
        assert_eq!(
            entries[0],
            (
                "k0".to_string(),
                Some(OrderingValue::Composite(vec![
                    OrderingValue::Long(9),
                    OrderingValue::Long(1),
                ]))
            )
        );
        assert_eq!(entries[1], ("k1".to_string(), Some(OrderingValue::Long(7))));
        Ok(())
    }

    #[test]
    fn test_delete_block_composite_timestamp_uses_its_own_ordering_unit() -> Result<()> {
        use crate::file_group::reader_v2::buffered_record::OrderingValue::{Composite, Long};
        use crate::file_group::reader_v2::record_context::RecordContext;
        use arrow_schema::TimeUnit;

        let timestamp = AvroValue::Union(
            11,
            Box::new(AvroValue::Record(vec![(
                "value".into(),
                AvroValue::Long(19_000),
            )])),
        );
        let batch = decode_delete_block(vec![delete_record_with_ordering(
            "k",
            array_wrapper(vec![long_wrapper(19_000), timestamp]),
        )])?;
        let mut context = RecordContext {
            ordering_field_names: vec!["version".into(), "ts".into()],
            ..Default::default()
        };
        context.bind_ordering_units(&Schema::new(vec![
            Field::new("version", DataType::Int64, false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                false,
            ),
        ]));
        let entries = context.delete_batch_to_keys_with_ordering(&batch.delete_batches[0].0)?;
        assert_eq!(entries[0].1, Some(Composite(vec![Long(19_000), Long(19)])));
        Ok(())
    }

    /// Two scalar ordering types in one block are rejected: collapsing them
    /// to either type would compare across types the merge keeps apart.
    #[test]
    fn test_delete_block_mixing_scalar_ordering_types_errors() {
        let int_wrapper = AvroValue::Union(
            2,
            Box::new(AvroValue::Record(vec![(
                "value".to_string(),
                AvroValue::Int(1),
            )])),
        );
        let err = decode_delete_block(vec![
            delete_record_with_ordering("k0", int_wrapper),
            delete_record_with_ordering("k1", long_wrapper(2)),
        ])
        .unwrap_err();
        assert!(err.to_string().contains("mixes"), "got: {err}");
    }

    /// A record cannot be longer than what is left of its block, and the length
    /// is checked without first setting that much memory aside.
    #[test]
    fn test_read_frame_rejects_a_length_past_the_content() -> Result<()> {
        let mut frame = Vec::new();
        for len in [4, MAX_PREALLOCATED_FRAME + 1, u32::MAX as usize] {
            assert!(read_frame(&mut Cursor::new([1u8, 2, 3]), len, &mut frame).is_err());
            assert!(frame.capacity() <= MAX_PREALLOCATED_FRAME);
        }
        let large = vec![7u8; MAX_PREALLOCATED_FRAME + 1];
        read_frame(&mut Cursor::new(&large), large.len(), &mut frame)?;
        assert_eq!(frame, large);
        read_frame(&mut Cursor::new([1u8, 2, 3]), 2, &mut frame)?;
        assert_eq!(frame, [1, 2]);
        Ok(())
    }

    /// The Avro decoder skips an empty body, which must not lose the record.
    #[test]
    fn test_avro_block_with_an_empty_record_body_is_an_error() {
        let schema = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"}]}"#;
        let header = HashMap::from([(BlockMetadataKey::Schema, schema.to_string())]);
        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()));
        let decode = |content: &[u32], body: &[u8]| {
            let mut bytes: Vec<u8> = content.iter().flat_map(|v| v.to_be_bytes()).collect();
            bytes.extend_from_slice(body);
            decoder.decode_avro_record_content(Cursor::new(bytes), &header)
        };
        assert_eq!(decode(&[3, 1, 1], &[2]).unwrap().num_data_rows(), 1);
        let err = decode(&[3, 1, 0], &[]).unwrap_err();
        assert!(err.to_string().contains("holds 1 records"), "got: {err}");
        // Two records, of which the block declares one.
        let err = decode(&[3, 1, 1], &[2, 0, 0, 0, 1, 4]).unwrap_err();
        assert!(err.to_string().contains("after the records"), "got: {err}");
    }

    /// An HFile block that declares more entries than it has lost some.
    #[test]
    fn test_hfile_block_with_missing_records_is_an_error() {
        let mut writer = crate::hfile::HFileBuilder::new(1024);
        writer.append(b"key", b"value").unwrap();
        let good = writer.finish(Default::default()).unwrap();
        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()));
        let records = decoder
            .decode_hfile_record_content(good.as_slice())
            .unwrap();
        assert_eq!(records.len(), 1);

        // The trailer's entry count is protobuf field 7, a varint.
        let mut bad = good.clone();
        let trailer_at = bad.len() - crate::hfile::trailer::TRAILER_SIZE;
        let field = bad[trailer_at..].windows(2).position(|w| w == [7 << 3, 1]);
        bad[trailer_at + field.unwrap() + 1] = 2;
        let err = decoder
            .decode_hfile_record_content(bad.as_slice())
            .unwrap_err();
        assert!(err.to_string().contains("declares 2 entries"), "got: {err}");
    }

    /// An empty list still encodes its length, so a list of no bytes is damage
    /// and not a block that deletes nothing.
    #[test]
    fn test_delete_block_without_a_list_is_an_error() -> Result<()> {
        let empty_list = delete_block_bytes(vec![])?;
        assert_eq!(
            Decoder::decode_delete_list(Cursor::new(empty_list))?.len(),
            0
        );
        let no_list = [3u32.to_be_bytes(), 0u32.to_be_bytes()].concat();
        let err = Decoder::decode_delete_list(Cursor::new(no_list)).unwrap_err();
        assert!(err.to_string().contains("empty record list"), "got: {err}");
        let mut trailing = delete_block_bytes(vec![])?;
        trailing.push(0);
        let err = Decoder::decode_delete_list(Cursor::new(trailing)).unwrap_err();
        assert!(err.to_string().contains("after the records"), "got: {err}");
        Ok(())
    }

    /// The parquet reader returns nothing when the file's own row count is zero,
    /// whatever its row groups hold.
    #[test]
    fn test_parquet_row_count_must_match_the_row_groups() -> Result<()> {
        use parquet::file::metadata::FileMetaData;
        let block = one_ts_row_parquet_block(DataType::Int64, 1);
        let good = ParquetMetaDataReader::new().parse_and_finish(&block)?;
        assert_eq!(parquet_row_count(&good)?, 1);
        let file = good.file_metadata();
        for rows in [0, 2, -1] {
            let file = FileMetaData::new(
                file.version(),
                rows,
                None,
                None,
                file.schema_descr_ptr(),
                None,
            );
            let damaged = ParquetMetaData::new(file, good.row_groups().to_vec());
            assert!(parquet_row_count(&damaged).is_err(), "{rows} rows");
        }
        Ok(())
    }

    /// A panic in a call into the parquet reader is an error, with its reason.
    #[test]
    fn test_a_panic_of_the_parquet_reader_is_an_error() {
        let err = panic_as_error::<()>(|| panic!("bad page")).unwrap_err();
        assert!(
            err.to_string()
                .contains("Parquet block could not be decoded: bad page"),
            "got: {err}"
        );
        let reason = String::from("bad footer");
        let err = panic_as_error::<()>(|| panic!("{reason}")).unwrap_err();
        assert!(err.to_string().contains("bad footer"), "got: {err}");
        assert_eq!(panic_as_error(|| Ok(1)).unwrap(), 1);
    }

    /// Damage to any byte of a parquet block returns, as data or an error, and
    /// never lets a panic out. Which damage reaches a panic is not checked.
    #[test]
    fn test_decoding_a_damaged_parquet_block_returns() {
        let good = one_ts_row_parquet_block(DataType::Int64, 1);
        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()));
        for at in 0..good.len() {
            for value in [0, 4, 0xFF] {
                let mut bytes = good.to_vec();
                bytes[at] = value;
                let _ = decoder.decode_parquet_record_content(bytes.as_slice());
            }
        }
    }

    /// Pages that hold fewer rows than the whole footer declares have lost some.
    #[test]
    fn test_parquet_block_with_missing_rows_is_an_error() -> Result<()> {
        use parquet::file::metadata::{FileMetaData, ParquetMetaDataWriter};
        let block = one_ts_row_parquet_block(DataType::Int64, 1);
        let good = ParquetMetaDataReader::new().parse_and_finish(&block)?;
        let file = good.file_metadata();
        let file = FileMetaData::new(file.version(), 2, None, None, file.schema_descr_ptr(), None);
        let group = good.row_group(0).clone().into_builder().set_num_rows(2);
        let damaged = ParquetMetaData::new(file, vec![group.build()?]);
        let mut bytes = block.to_vec();
        ParquetMetaDataWriter::new(&mut bytes, &damaged).finish()?;

        let decoder = Decoder::new(Arc::new(HudiConfigs::empty()));
        let err = decoder
            .decode_parquet_record_content(bytes.as_slice())
            .unwrap_err();
        assert!(
            err.to_string().contains("holds 2 records but 1"),
            "got: {err}"
        );

        // A pushed filter drops rows on purpose, so the count is not checked, even
        // for a filter that keeps every row: a filtered read of a block missing
        // rows returns what it can read.
        let filtered = Decoder::new(Arc::new(HudiConfigs::empty()))
            .with_row_filter(Some(ts_at_least(i64::MIN)))
            .with_repair_table_schema(Some(table_with_ts(DataType::Int64)))
            .decode_parquet_record_content(bytes.as_slice())?;
        assert_eq!(filtered.num_data_rows(), 1);
        Ok(())
    }

    /// Listing deleted keys does not depend on how their ordering values compare.
    #[test]
    fn test_decode_delete_list_allows_mixed_ordering_types() -> Result<()> {
        let int_wrapper = AvroValue::Union(
            2,
            Box::new(AvroValue::Record(vec![(
                "value".to_string(),
                AvroValue::Int(1),
            )])),
        );
        let bytes = delete_block_bytes(vec![
            delete_record_with_ordering("k0", int_wrapper),
            delete_record_with_ordering("k1", long_wrapper(2)),
        ])?;
        let records = Decoder::decode_delete_list(Cursor::new(bytes))?;
        assert_eq!(records.len(), 2);
        Ok(())
    }

    /// A parquet log block holding one row: `key` = "k" and `ts` of `file_type`
    /// storing `stored`.
    fn one_ts_row_parquet_block(file_type: DataType, stored: i64) -> Bytes {
        use arrow_array::TimestampMicrosecondArray;
        let ts: ArrayRef = match &file_type {
            DataType::Int64 => Arc::new(Int64Array::from(vec![stored])),
            DataType::Timestamp(TimeUnit::Microsecond, tz) => Arc::new(
                TimestampMicrosecondArray::from(vec![stored]).with_timezone_opt(tz.clone()),
            ),
            other => panic!("unsupported type {other:?}"),
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("ts", file_type, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec!["k"])) as ArrayRef, ts],
        )
        .unwrap();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buf)
    }

    /// Keeps rows whose `ts` (column 1), read as the physical i64 the block's
    /// footer describes, is at least `min`. This is how a pushed predicate sees
    /// a column: on the block's values, before any repair relabels them.
    struct TsAtLeast {
        projection: parquet::arrow::ProjectionMask,
        min: i64,
    }

    impl parquet::arrow::arrow_reader::ArrowPredicate for TsAtLeast {
        fn projection(&self) -> &parquet::arrow::ProjectionMask {
            &self.projection
        }
        fn evaluate(
            &mut self,
            batch: RecordBatch,
        ) -> std::result::Result<arrow_array::BooleanArray, arrow_schema::ArrowError> {
            let raw = arrow_cast::cast(batch.column(0), &DataType::Int64)?;
            let raw = raw.as_any().downcast_ref::<Int64Array>().unwrap();
            Ok((0..raw.len())
                .map(|i| Some(raw.value(i) >= self.min))
                .collect())
        }
    }

    fn ts_at_least(min: i64) -> RowFilterBuilder {
        Arc::new(move |parquet_schema, _projected| {
            Some(parquet::arrow::arrow_reader::RowFilter::new(vec![
                Box::new(TsAtLeast {
                    projection: parquet::arrow::ProjectionMask::roots(parquet_schema, vec![1]),
                    min,
                }),
            ]))
        })
    }

    fn table_with_ts(ts_type: DataType) -> arrow_schema::SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("ts", ts_type, false),
        ]))
    }

    fn one_row_parquet_block(column: ArrayRef) -> Bytes {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("c", column.data_type().clone(), true),
        ]));
        let key: ArrayRef = Arc::new(StringArray::from(vec!["k"]));
        let batch = RecordBatch::try_new(schema.clone(), vec![key, column]).unwrap();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buf)
    }

    /// The parquet reader returns an ENUM-annotated column as Binary where the table
    /// reads the Avro enum as Utf8. At the top level and inside a struct that
    /// promotion must bring the block to the table's type, while a difference that
    /// is not a promotion is left for the merge to refuse rather than cast here.
    #[test]
    fn parquet_log_block_promotes_a_nested_column_to_the_table_type() {
        use arrow_array::cast::AsArray;
        use arrow_array::{BinaryArray, StructArray};
        let child = |name: &str, data_type| Arc::new(Field::new(name, data_type, true));
        let decode = |column: ArrayRef, table_type: DataType| {
            let table = Arc::new(Schema::new(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("c", table_type, true),
            ]));
            Decoder::new(Arc::new(HudiConfigs::empty()))
                .with_repair_table_schema(Some(table))
                .decode_parquet_record_content(one_row_parquet_block(column).as_ref())
                .map(|batches| batches.data_batches[0].column(1).clone())
        };
        let table_struct = |children: Vec<Arc<Field>>| DataType::Struct(children.into());

        let top_level = |value: &[u8]| -> ArrayRef { Arc::new(BinaryArray::from(vec![value])) };
        let text = decode(top_level(b"INLINE"), DataType::Utf8).unwrap();
        assert_eq!(text.as_string::<i32>().value(0), "INLINE");
        let err = decode(top_level(&[0xFF]), DataType::Utf8).unwrap_err();
        assert!(err.to_string().contains("cannot represent"), "{err}");

        // The sibling ahead of the enum checks children are matched by name.
        let enum_struct: ArrayRef = Arc::new(StructArray::from(vec![
            (
                child("n", DataType::Int64),
                Arc::new(Int64Array::from(vec![7])) as ArrayRef,
            ),
            (
                child("type", DataType::Binary),
                Arc::new(BinaryArray::from(vec![b"INLINE".as_ref()])) as ArrayRef,
            ),
        ]));
        let promoted = decode(
            enum_struct,
            table_struct(vec![
                child("n", DataType::Int64),
                child("type", DataType::Utf8),
            ]),
        )
        .unwrap();
        let promoted = promoted.as_struct();
        assert_eq!(
            promoted
                .column(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .value(0),
            7
        );
        assert_eq!(promoted.column(1).as_string::<i32>().value(0), "INLINE");

        let wide_struct: ArrayRef = Arc::new(StructArray::from(vec![(
            child("n", DataType::Int64),
            Arc::new(Int64Array::from(vec![5_000_000_000])) as ArrayRef,
        )]));
        let narrowed =
            decode(wide_struct, table_struct(vec![child("n", DataType::Int32)])).unwrap();
        assert_eq!(
            narrowed.as_struct().column(0).data_type(),
            &DataType::Int64,
            "a narrowing is not converted at decode time"
        );

        // Bytes that are not UTF-8 are refused rather than read as a null string,
        // and a null stays null.
        let types = |value: Option<&[u8]>| -> ArrayRef {
            Arc::new(StructArray::from(vec![(
                child("type", DataType::Binary),
                Arc::new(BinaryArray::from(vec![value])) as ArrayRef,
            )]))
        };
        let text_struct = || table_struct(vec![child("type", DataType::Utf8)]);
        let err = decode(types(Some(&[0xFF])), text_struct()).unwrap_err();
        assert!(err.to_string().contains("cannot represent"), "{err}");
        let null = decode(types(None), text_struct()).unwrap();
        let null = null.as_struct().column(0);
        assert_eq!(null.data_type(), &DataType::Utf8);
        assert!(null.is_null(0));
    }

    /// A column the read does not need keeps its file type: bytes it could not
    /// promote do not fail the read, and it is not cast. One it needs is promoted,
    /// matched to the projection ignoring case.
    #[test]
    fn parquet_log_block_promotes_only_the_projected_columns() {
        use arrow_array::BinaryArray;
        use arrow_array::cast::AsArray;
        let table = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("c", DataType::Utf8, true),
        ]));
        let decode = |value: &[u8], projection: &[&str]| {
            let column: ArrayRef = Arc::new(BinaryArray::from(vec![value]));
            Decoder::new(Arc::new(HudiConfigs::empty()))
                .with_repair_table_schema(Some(table.clone()))
                .with_projection(Some(Arc::new(
                    projection.iter().map(|c| c.to_string()).collect(),
                )))
                .decode_parquet_record_content(one_row_parquet_block(column).as_ref())
                .map(|batches| batches.data_batches[0].clone())
        };

        let unneeded = decode(&[0xFF], &["key"]).unwrap();
        assert_eq!(unneeded.column(0).as_string::<i32>().value(0), "k");
        assert_eq!(unneeded.column(1).as_binary::<i32>().value(0), [0xFF]);

        let needed = decode(b"INLINE", &["KEY", "C"]).unwrap();
        assert_eq!(needed.column(1).as_string::<i32>().value(0), "INLINE");
        assert!(decode(&[0xFF], &["key", "c"]).is_err());
    }

    /// A predicate pushed into a parquet log block that needs the logical
    /// timestamp repair is evaluated on mislabelled values and drops a row that
    /// matches. The gate must withhold it for that block, and only that block.
    #[test]
    fn parquet_log_block_withholds_the_row_filter_when_the_block_needs_timestamp_repair() {
        // 2020-01-01T00:00:00.001Z as millis. The predicate asks for
        // ts >= 2020-01-01T00:00:00Z in the unit the footer claims.
        const STORED_MS: i64 = 1_577_836_800_001;
        let cases = [
            // Labelled tz-aware micros: the literal is 1_577_836_800_000_000.
            (
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                1_577_836_800_000_000,
            ),
            // A plain long the table reads as a local timestamp. Compared as a
            // bare long against a micros-scaled literal it drops the row too.
            (
                DataType::Int64,
                DataType::Timestamp(TimeUnit::Millisecond, None),
                1_577_836_800_000_000,
            ),
        ];
        for (file_type, table_type, literal) in cases {
            let content = one_ts_row_parquet_block(file_type.clone(), STORED_MS);
            let decode = |table: Option<arrow_schema::SchemaRef>| {
                Decoder::new(Arc::new(HudiConfigs::empty()))
                    .with_row_filter(Some(ts_at_least(literal)))
                    .with_repair_table_schema(table)
                    .decode_parquet_record_content(content.as_ref())
                    .unwrap()
                    .num_data_rows()
            };

            // Pushed, the predicate drops the matching row: what the gate prevents.
            assert_eq!(
                decode(Some(table_with_ts(file_type.clone()))),
                0,
                "{file_type}: a table that agrees with the footer keeps the filter"
            );
            assert_eq!(
                decode(Some(table_with_ts(table_type.clone()))),
                1,
                "{file_type} -> {table_type}: the filter must be withheld, not drop the row"
            );
            assert_eq!(
                decode(None),
                1,
                "{file_type}: with no table schema the filter must be withheld"
            );
        }
    }
}
