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

//! Single-file writes for engines that own the Hudi timeline and routing.

mod builder;
mod ordering;

pub use builder::WriteHandleBuilder;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow::compute::{CastOptions, cast_with_options};
use arrow_array::{
    Array, BooleanArray, RecordBatch, RecordBatchOptions, StringArray, new_null_array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;

use self::ordering::delete_block;
use super::cow::{GroupOp, MergeCtx, MergePlan};
use super::rows::{delete_marker_rows, delete_marker_rows_with_marker, take_batch, winning_rows};
use crate::Result;
use crate::config::HudiConfigs;
use crate::config::table::HudiTableConfig::TableVersion;
use crate::error::CoreError;
use crate::file_group::base_file::BaseFile;
use crate::file_group::file_slice::FileSlice;
use crate::file_group::reader::FileGroupReader;
use crate::metadata::commit::HoodieWriteStat;
use crate::metadata::meta_field::MetaField;
use crate::metadata::table::column_stats::ColumnRangeStats;
use crate::storage::Storage;
use crate::table::ReadOptions;
use crate::util::boxed;
use crate::write::append::{arrow_schema_to_avro_json, repeated_strings, with_meta_columns};
use crate::write::file::{base_file_bloom_filter_config, parquet_writer_props};
use crate::write::markers::{self, Marker, MarkerIoType};
use crate::write::metadata::is_column_stats_listed;
use crate::write::{ParquetFileWriter, align_batch_to_schema, normalize_write_schema};

const DELETE_FIELD: &str = "_hoodie_is_deleted";

// Match the JVM writers' process-wide row counter. Multiple handles can write
// the same instant from one task partition, so a handle-local counter can
// stamp two versions of the same key with the same sequence number.
static NEXT_SEQUENCE: AtomicUsize = AtomicUsize::new(0);

/// The Java-compatible statistics for a single staged file. It serializes so
/// a caller can checkpoint it and pass it to [`Table::recommit`](crate::table::Table::recommit);
/// its JSON form stays readable, and fields added later are `#[serde(default)]`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct WriteStatus {
    stat: HoodieWriteStat,
    #[serde(
        rename = "columnRanges",
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "column_ranges_or_none"
    )]
    column_ranges: Option<Vec<ColumnRangeStats>>,
}

/// Checkpointed column ranges, or `None` when they do not parse, as in a
/// form a later release writes, so the commit reads the file's footer.
fn column_ranges_or_none<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<Vec<ColumnRangeStats>>, D::Error> {
    let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
    Ok(serde_json::from_value(value).ok())
}

impl WriteStatus {
    /// Borrow the file statistics to send to the caller's commit coordinator.
    pub fn stat(&self) -> &HoodieWriteStat {
        &self.stat
    }

    /// The column ranges of the staged base file, from its Parquet footer
    /// (Java `HoodieWriteStat#getColumnStats`). Present when the handle's
    /// table options list the `column_stats` metadata table partition; a
    /// commit reads the footer of a file whose status has none.
    pub fn column_ranges(&self) -> Option<&[ColumnRangeStats]> {
        self.column_ranges.as_deref()
    }
}

struct StagedWrite {
    storage: Arc<Storage>,
    configs: Arc<HudiConfigs>,
    /// The caller's data schema, which input batches must match.
    input: SchemaRef,
    /// `input` as `Table::append` stores it.
    schema: SchemaRef,
    instant: String,
    partition: String,
    file_id: String,
    file_name: String,
    path: String,
    task_partition: u32,
    ordering: Vec<String>,
    base: Option<BaseFile>,
    first_file: bool,
    limit: usize,
    marker_io_type: MarkerIoType,
    /// Set once this handle's marker is stored, by `create_marker` or `put`.
    marked: Arc<AtomicBool>,
}

fn staged_string_array(batch: &RecordBatch, field: &str) -> Result<StringArray> {
    let array = batch
        .column_by_name(field)
        .ok_or_else(|| CoreError::Schema(format!("field '{field}' is missing")))?;
    let array = if matches!(array.data_type(), DataType::Utf8) {
        array.clone()
    } else if matches!(array.data_type(), DataType::LargeUtf8 | DataType::Utf8View) {
        cast_with_options(
            array.as_ref(),
            &DataType::Utf8,
            &CastOptions {
                safe: false,
                ..Default::default()
            },
        )
        .map_err(|e| CoreError::Schema(format!("field '{field}' must be string: {e}")))?
    } else {
        return Err(CoreError::Unsupported(format!(
            "field '{field}' must be Utf8, LargeUtf8, or Utf8View"
        )));
    };
    let strings = array
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| CoreError::Schema(format!("field '{field}' must be string")))?;
    if strings.null_count() > 0 {
        return Err(CoreError::Write(format!("field '{field}' cannot be null")));
    }
    Ok(strings.clone())
}

impl StagedWrite {
    fn base_writer(&self) -> Result<ParquetFileWriter> {
        ParquetFileWriter::for_base_file(self.physical_schema())
            .with_resolved_options(self.configs.as_options())
            .with_column_ranges(is_column_stats_listed(&self.configs))
            .build()
    }

    fn physical_schema(&self) -> SchemaRef {
        let mut fields = MetaField::schema().fields().to_vec();
        fields.extend(self.schema.fields().iter().cloned());
        Arc::new(Schema::new(fields))
    }

    fn mutation_schema(&self) -> SchemaRef {
        let mut fields = MetaField::schema().fields().to_vec();
        fields.extend(
            self.schema
                .fields()
                .iter()
                .map(|field| Arc::new(field.as_ref().clone().with_nullable(true))),
        );
        if self.schema.column_with_name(DELETE_FIELD).is_none() {
            fields.push(Arc::new(Field::new(DELETE_FIELD, DataType::Boolean, true)));
        }
        Arc::new(Schema::new(fields))
    }

    // Owns its inputs: a handle holding a Parquet writer is not `Sync`.
    fn create_marker(&self) -> impl Future<Output = Result<()>> + Send + 'static {
        let storage = self.storage.clone();
        let instant = self.instant.clone();
        let marker = Marker {
            partition_path: self.partition.clone(),
            file_name: self.file_name.clone(),
            io_type: self.marker_io_type,
        };
        let marked = self.marked.clone();
        async move {
            markers::create_direct_marker(&storage, &instant, &marker).await?;
            marked.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    fn prepare(
        &self,
        batch: &RecordBatch,
        mutations: bool,
        file_name: &str,
    ) -> Result<RecordBatch> {
        let keys = staged_string_array(batch, MetaField::RecordKey.as_ref())?;
        if batch
            .column_by_name(MetaField::PartitionPath.as_ref())
            .is_some()
        {
            let partitions = staged_string_array(batch, MetaField::PartitionPath.as_ref())?;
            if partitions
                .iter()
                .any(|path| path != Some(self.partition.as_str()))
            {
                return Err(write_error(format!(
                    "input partition does not match '{}'",
                    self.partition
                )));
            }
        }

        let marker = batch
            .column_by_name(DELETE_FIELD)
            .map(|array| {
                array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| CoreError::Schema(format!("'{DELETE_FIELD}' must be Boolean")))
            })
            .transpose()?;
        let rows = batch.num_rows();
        let deleted = |row| marker.is_some_and(|a| !a.is_null(row) && a.value(row));
        let has_data = (0..rows).any(|row| !deleted(row));

        let mut fields = Vec::with_capacity(self.schema.fields().len() + 1);
        let mut targets = Vec::with_capacity(fields.capacity());
        let mut arrays = Vec::with_capacity(fields.capacity());
        for (input, target) in self.input.fields().iter().zip(self.schema.fields()) {
            let name = input.name();
            let array = match batch.column_by_name(name) {
                Some(array) if array.data_type() == target.data_type() => array.clone(),
                Some(array) => {
                    let source = batch.schema();
                    let field = source.field_with_name(name).map_err(|e| {
                        CoreError::Schema(format!("cannot find input column '{name}': {e}"))
                    })?;
                    let source_field = if array.data_type() == input.data_type() {
                        input.as_ref()
                    } else {
                        field
                    };
                    crate::write::variant::validate(source_field, array)?;
                    let version = self.configs.get(TableVersion).map_or(0, isize::from);
                    let normalized =
                        normalize_write_schema(&Schema::new(vec![source_field.clone()]), version)?;
                    let normalized_type = normalized.field(0).data_type();
                    if normalized_type != target.data_type() {
                        return Err(CoreError::Schema(format!(
                            "input column '{name}' has type {}, expected {}",
                            array.data_type(),
                            target.data_type()
                        )));
                    }
                    cast_with_options(
                        array.as_ref(),
                        target.data_type(),
                        &CastOptions {
                            safe: false,
                            ..Default::default()
                        },
                    )
                    .map_err(|e| {
                        CoreError::Schema(format!(
                            "cannot convert input column '{name}' from {} to {}: {e}",
                            array.data_type(),
                            target.data_type()
                        ))
                    })?
                }
                None if name == DELETE_FIELD && !target.is_nullable() => {
                    Arc::new(BooleanArray::from(vec![false; rows]))
                }
                None if name == DELETE_FIELD || !has_data => {
                    new_null_array(target.data_type(), rows)
                }
                None => {
                    return Err(CoreError::Schema(format!(
                        "write batch is missing data column '{name}'"
                    )));
                }
            };
            if !target.is_nullable()
                && array.null_count() > 0
                && (0..rows).any(|row| array.is_null(row) && !deleted(row))
            {
                return Err(CoreError::Schema(format!(
                    "write batch has a null in required column '{name}'"
                )));
            }
            crate::write::variant::validate(target, &array)?;
            let nullable = |field: &Arc<Field>| {
                if mutations {
                    Arc::new(field.as_ref().clone().with_nullable(true))
                } else {
                    field.clone()
                }
            };
            fields.push(nullable(target));
            targets.push(nullable(target));
            arrays.push(array);
        }
        if mutations && self.schema.column_with_name(DELETE_FIELD).is_none() {
            let delete = Arc::new(Field::new(DELETE_FIELD, DataType::Boolean, true));
            fields.push(delete.clone());
            targets.push(delete);
            arrays.push(
                batch
                    .column_by_name(DELETE_FIELD)
                    .cloned()
                    .unwrap_or_else(|| new_null_array(&DataType::Boolean, rows)),
            );
        }

        // Refuse unrecognized data columns rather than silently dropping an
        // update whose column was left out of the supplied table schema.
        let mut names = HashSet::new();
        for field in batch.schema().fields() {
            let name = field.name();
            if !names.insert(name) {
                return Err(CoreError::Schema(format!(
                    "duplicate write column '{name}'"
                )));
            }
            if name != DELETE_FIELD
                && !MetaField::is_meta_field(name)
                && self.schema.column_with_name(name).is_none()
            {
                return Err(CoreError::Schema(format!(
                    "unexpected write column '{name}'"
                )));
            }
        }
        let data = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?;
        let data = crate::write::cast_batch_to(&data, &Arc::new(Schema::new(targets)))?;
        let offset = NEXT_SEQUENCE
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |start| {
                start.checked_add(rows)
            })
            .map_err(|_| write_error("Hudi commit sequence counter overflow"))?;
        with_meta_columns(
            &data,
            Arc::new(keys.clone()),
            Arc::new(repeated_strings(&self.partition, rows)?),
            &self.instant,
            file_name,
            offset,
            self.task_partition,
        )
    }

    fn output_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        // A delete control column is transient unless it is in the data schema.
        let batch = if self.schema.column_with_name(DELETE_FIELD).is_none()
            && let Some((index, _)) = batch.schema().column_with_name(DELETE_FIELD)
        {
            let indices: Vec<_> = (0..batch.num_columns()).filter(|&i| i != index).collect();
            batch.project(&indices)?
        } else {
            batch.clone()
        };
        align_batch_to_schema(&batch, &self.physical_schema()).ok_or_else(|| {
            CoreError::Schema("staged rows do not match the physical table schema".into())
        })
    }

    fn prepare_stored(&self, mut batch: RecordBatch) -> Result<RecordBatch> {
        // The reader supplies the table's data fields and original metadata,
        // including on files written by earlier flushes of this instant.
        let schema = self.mutation_schema();
        if self.schema.column_with_name(DELETE_FIELD).is_none() {
            let mut fields = batch.schema().fields().to_vec();
            fields.push(Arc::new(Field::new(DELETE_FIELD, DataType::Boolean, true)));
            let mut arrays = batch.columns().to_vec();
            arrays.push(new_null_array(&DataType::Boolean, batch.num_rows()));
            batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)?;
        }
        align_batch_to_schema(&batch, &schema).ok_or_else(|| {
            CoreError::Schema("input base file does not match the table schema".into())
        })
    }

    /// Finish and stage the first base file of a group, counting every row as
    /// an insert and `deletes` as the delete-marked rows it skipped.
    async fn put_new_base_file(
        self,
        writer: ParquetFileWriter,
        deletes: i64,
    ) -> Result<WriteStatus> {
        let mut encoded = tokio::task::spawn_blocking(move || writer.finish_parquet(deletes == 0))
            .await
            .map_err(|e| write_error(format!("create footer task failed: {e}")))??;
        let rows = encoded.num_records() as i64;
        let column_ranges = encoded.column_ranges.take();
        let mut stat = boxed(self.put(encoded.into_bytes())).await?;
        stat.base_file = Some(self.file_name);
        stat.prev_commit = Some("null".into());
        stat.num_writes = Some(rows);
        stat.num_inserts = Some(rows);
        stat.num_update_writes = Some(0);
        stat.num_deletes = Some(deletes);
        Ok(WriteStatus {
            stat,
            column_ranges,
        })
    }

    async fn put(&self, bytes: Vec<u8>) -> Result<HoodieWriteStat> {
        let size = i64::try_from(bytes.len())
            .map_err(|e| write_error(format!("invalid file size: {e}")))?;
        // Rollback and commit delete only marked files, so the marker is
        // stored before the file, as Java's handles store it before writing.
        if !self.marked.load(Ordering::SeqCst) {
            self.create_marker().await?;
        }
        // Use create-only put, including on retry. A stale handle must never
        // overwrite output an earlier attempt or flush already staged.
        self.storage.put_file_if_absent(&self.path, bytes).await?;
        Ok(HoodieWriteStat {
            file_id: Some(self.file_id.clone()),
            partition_path: Some(self.partition.clone()),
            path: Some(self.path.clone()),
            total_write_bytes: Some(size),
            file_size_in_bytes: Some(size),
            total_write_errors: Some(0),
            ..Default::default()
        })
    }
}

fn write_error(message: impl Into<String>) -> CoreError {
    CoreError::Write(message.into())
}

fn invalid_handle() -> CoreError {
    write_error("write handle has been invalidated")
}

/// Stages a Parquet base file for inserts into a caller-assigned file group.
///
/// [`Self::close`] stores the file's marker before the file, unless
/// [`Self::create_marker`] already did. Pass the returned status to
/// [`Table::commit`](crate::table::Table::commit).
///
/// # Example
/// ```
/// use hudi_core::write::{CreateHandle, make_write_token, new_file_id};
/// # use std::sync::Arc;
/// # use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
/// # use arrow_schema::{DataType, Field, Schema};
/// # use object_store::memory::InMemory;
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let store = Arc::new(InMemory::new());
/// # let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
/// # let options = [
/// #     ("hoodie.table.name", "events"),
/// #     ("hoodie.table.version", "9"),
/// #     ("hoodie.table.type", "COPY_ON_WRITE"),
/// # ];
/// # let batch = RecordBatch::try_from_iter([
/// #     ("_hoodie_record_key", Arc::new(StringArray::from(vec!["event-1"])) as ArrayRef),
/// #     ("value", Arc::new(Int64Array::from(vec![5])) as ArrayRef),
/// # ])?;
/// # let base = "memory://engine/table";
/// # let instant = "20261201000000001";
///
/// let mut handle = CreateHandle::builder(base)
///     .with_resolved_options(options)
///     .with_object_store(store)
///     .with_data_schema(schema)
///     .with_instant_time(instant)
///     .with_partition_path("")
///     .with_file_id(new_file_id())
///     .with_write_token(make_write_token(0, 1, 0))
///     .with_task_partition_id(0)
///     .build()?;
/// handle.create_marker().await?;
/// handle.write(&batch).await?;
/// let status = handle.close().await?;
/// assert_eq!(status.stat().num_inserts, Some(1));
/// # Ok(())
/// # }
/// ```
pub struct CreateHandle {
    staged: StagedWrite,
    writer: Option<ParquetFileWriter>,
    deletes: i64,
}

impl CreateHandle {
    /// Start building a fresh base-file handle with resolved table options.
    pub fn builder(base_uri: impl Into<String>) -> WriteHandleBuilder<Self> {
        WriteHandleBuilder::new(base_uri)
    }

    fn new(staged: StagedWrite) -> Result<Self> {
        let writer = staged.base_writer()?;
        Ok(Self {
            staged,
            writer: Some(writer),
            deletes: 0,
        })
    }

    /// The output path relative to the table root, available before any writes.
    pub fn path(&self) -> &str {
        &self.staged.path
    }

    /// Create the CREATE marker for [`Self::path`], as Flink's handles do with
    /// `WriteMarkers#createIfNotExists`. Optional: [`Self::close`] creates it
    /// before storing the file unless this future completed first; await it
    /// before the first [`Self::write`] to fail before any rows are encoded.
    pub fn create_marker(&self) -> impl Future<Output = Result<()>> + Send + 'static {
        self.staged.create_marker()
    }

    /// Whether the estimated size is below the base-file size limit.
    pub fn can_write(&self) -> bool {
        self.writer
            .as_ref()
            .is_some_and(|writer| writer.estimated_size() < self.staged.limit)
    }

    /// Add rows with precomputed UTF-8 record keys. Delete-marked rows are
    /// counted and skipped.
    /// Build `_hoodie_record_key` with [`crate::keygen::record_key_column`].
    ///
    /// # Errors
    /// Invalid input or an encoding error invalidates the handle.
    pub async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let mut writer = self.writer.take().ok_or_else(invalid_handle)?;
        let markers = batch
            .column_by_name(DELETE_FIELD)
            .and_then(|array| array.as_any().downcast_ref::<BooleanArray>());
        let deletes = markers.map_or(0, BooleanArray::true_count);
        let batch = self
            .staged
            .prepare(batch, deletes > 0, &self.staged.file_name)?;
        let batch = if let Some(markers) = markers.filter(|_| deletes > 0) {
            let keep = BooleanArray::from_iter(markers.iter().map(|value| value != Some(true)));
            self.staged
                .output_batch(&filter_record_batch(&batch, &keep)?)?
        } else {
            batch
        };
        let writer = tokio::task::spawn_blocking(move || {
            if batch.num_rows() > 0 {
                writer.write(&batch)?;
            }
            Ok::<_, CoreError>(writer)
        })
        .await
        .map_err(|e| write_error(format!("create encoding task failed: {e}")))??;
        self.writer = Some(writer);
        self.deletes += deletes as i64;
        Ok(())
    }

    /// Finish and stage one new base file without publishing the instant.
    ///
    /// # Errors
    /// Returns an error for an empty or invalid handle, an existing output path, or an I/O failure.
    pub async fn close(self) -> Result<WriteStatus> {
        let writer = self.writer.ok_or_else(invalid_handle)?;
        self.staged.put_new_base_file(writer, self.deletes).await
    }
}

/// Stages one COW rewrite of a caller-supplied base file, including a base
/// file staged by an earlier flush of the same instant and task attempt.
/// [`WriteHandleBuilder::with_empty_file_group`] instead stages the first base
/// file of a group with no committed base file.
///
/// # Example
/// ```
/// use hudi_core::write::MergeHandle;
/// # use std::sync::Arc;
/// # use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
/// # use arrow_schema::{DataType, Field, Schema};
/// # use object_store::memory::InMemory;
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let store = Arc::new(InMemory::new());
/// # let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
/// # let options = [
/// #     ("hoodie.table.name", "events"),
/// #     ("hoodie.table.version", "9"),
/// #     ("hoodie.table.type", "COPY_ON_WRITE"),
/// # ];
/// # let batch = RecordBatch::try_from_iter([
/// #     ("_hoodie_record_key", Arc::new(StringArray::from(vec!["event-1"])) as ArrayRef),
/// #     ("value", Arc::new(Int64Array::from(vec![5])) as ArrayRef),
/// # ])?;
/// # let base = "memory://engine/table";
/// # let instant = "20261201000000001";
/// # use hudi_core::write::CreateHandle;
/// # let mut initial = CreateHandle::builder(base)
/// #     .with_resolved_options(options)
/// #     .with_object_store(store.clone())
/// #     .with_data_schema(schema.clone())
/// #     .with_instant_time(instant)
/// #     .with_file_id("group-0")
/// #     .with_write_token("0-1-0")
/// #     .with_task_partition_id(0)
/// #     .build()?;
/// # let previous_path = initial.path().to_owned();
/// # initial.write(&batch).await?;
/// # initial.close().await?;
///
/// let mut handle = MergeHandle::builder(base)
///     .with_resolved_options(options)
///     .with_object_store(store)
///     .with_data_schema(schema)
///     .with_instant_time(instant)
///     .with_partition_path("")
///     .with_file_id("group-0")
///     .with_write_token("0-1-0")
///     .with_task_partition_id(0)
///     .with_file_slice(Some(&previous_path), &[])
///     .build()?;
/// handle.create_marker().await?;
/// handle.write(&batch).await?;
/// let status = handle.close().await?.expect("the key was updated");
/// assert_eq!(status.stat().num_update_writes, Some(1));
/// # Ok(())
/// # }
/// ```
pub struct MergeHandle {
    staged: StagedWrite,
    batches: Option<Vec<RecordBatch>>,
}

impl MergeHandle {
    /// Start building a merge handle for a COW file group.
    pub fn builder(base_uri: impl Into<String>) -> WriteHandleBuilder<Self> {
        WriteHandleBuilder::new(base_uri)
    }

    fn new(staged: StagedWrite) -> Self {
        Self {
            staged,
            batches: Some(Vec::new()),
        }
    }

    /// The output path relative to the table root, including any derived rollover token.
    pub fn path(&self) -> &str {
        &self.staged.path
    }

    /// Create the marker for [`Self::path`], as Flink's handles do with
    /// `WriteMarkers#createIfNotExists`: MERGE for a rewrite, CREATE for the
    /// first base file of an empty file group. Optional: [`Self::close`]
    /// creates it before storing the file unless this future completed first;
    /// await it before the first [`Self::write`] to fail before any rows are
    /// encoded.
    pub fn create_marker(&self) -> impl Future<Output = Result<()>> + Send + 'static {
        self.staged.create_marker()
    }

    /// Add a batch of upserts or deletes for this file group.
    /// Build `_hoodie_record_key` with [`crate::keygen::record_key_column`].
    ///
    /// # Errors
    /// Invalid input invalidates the handle.
    pub async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        add_mutations(
            &self.staged,
            &mut self.batches,
            batch,
            &self.staged.file_name,
        )
    }

    /// Apply this flush and return its status. A no-op returns `None`.
    ///
    /// Send each flush's status to the coordinator in flush order.
    ///
    /// # Errors
    /// Returns an error for an invalid handle, unreadable inputs, or an encoding or storage error.
    pub async fn close(self) -> Result<Option<WriteStatus>> {
        let Some(incoming) = collect_mutations(self.batches)? else {
            return Ok(None);
        };
        let staged = self.staged;
        let Some(base) = staged.base.clone() else {
            return Self::stage_new_group(staged, incoming).await;
        };
        let reader = FileGroupReader::from_storage(staged.configs.clone(), staged.storage.clone())?
            .with_data_schema(staged.physical_schema());
        let slice = FileSlice::new(base.clone(), staged.partition.clone());
        let old = reader.read_file_slice(&slice, &ReadOptions::new()).await?;
        let old = staged.prepare_stored(old)?;
        let ctx = MergeCtx {
            hudi_configs: staged.configs.clone(),
            storage: staged.storage.clone(),
            reader: None,
            instant: staged.instant.clone(),
            props: parquet_writer_props(&staged.configs),
            bloom: base_file_bloom_filter_config(&staged.configs),
            collect_ranges: false,
            event_time: !staged.ordering.is_empty(),
            variant_shredding: Arc::default(),
            collect_rli_deletes: false,
            pending_clustering: None,
        };
        let ordering = staged.ordering.clone();
        let out_name = staged.file_name.clone();
        let (output, merged) = tokio::task::spawn_blocking(move || {
            let incoming = take_batch(&incoming, &winning_rows(&incoming, &ordering)?)?;
            let custom_marker =
                crate::file_group::reader_v2::delete_context::DeleteContext::get_custom_delete_marker(
                    ctx.hudi_configs.raw_options(),
                )?;
            let delete_markers = delete_marker_rows_with_marker(&incoming, custom_marker.as_ref());
            let plan = MergePlan {
                partition: slice.partition_path.clone(),
                file_id: base.file_id.clone(),
                out_name,
                slice,
                op: GroupOp::Upsert {
                    incoming,
                    delete_markers,
                    partial_columns: None,
                    evictions: Arc::new(HashMap::new()),
                    by_event_time: !ordering.is_empty(),
                },
                prev_commit: base.commit_time.clone(),
            };
            plan.merge(ctx, old)
        })
        .await
        .map_err(|e| write_error(format!("staged merge task failed: {e}")))??;
        let Some(merged) = merged else {
            return Ok(None);
        };
        let batches = merged
            .iter()
            .map(|batch| staged.output_batch(batch))
            .collect::<Result<Vec<_>>>()?;
        let mut writer = staged.base_writer()?;
        let mut encoded = tokio::task::spawn_blocking(move || {
            for batch in batches {
                writer.write(&batch)?;
            }
            writer.finish_parquet(false)
        })
        .await
        .map_err(|e| write_error(format!("merge encoding task failed: {e}")))??;
        let column_ranges = encoded.column_ranges.take();
        let mut stat = boxed(staged.put(encoded.into_bytes())).await?;
        if let Some(base) = staged.base {
            stat.prev_base_file = Some(base.file_name());
            stat.prev_commit = Some(base.commit_time);
        }
        stat.base_file = Some(staged.file_name);
        stat.num_writes = Some(output.num_rows as i64);
        stat.num_inserts = Some(output.inserted as i64);
        stat.num_update_writes = Some(output.matched as i64);
        stat.num_deletes = Some(output.marker_deletes as i64);
        Ok(Some(WriteStatus {
            stat,
            column_ranges,
        }))
    }

    async fn stage_new_group(
        staged: StagedWrite,
        incoming: RecordBatch,
    ) -> Result<Option<WriteStatus>> {
        let ordering = staged.ordering.clone();
        let selected = tokio::task::spawn_blocking(move || {
            let (data, deletes) = select_mutations(&incoming, Some(&ordering))?;
            if data.is_empty() {
                return Ok::<_, CoreError>(None);
            }
            Ok(Some((take_selected(incoming, &data)?, deletes.len())))
        })
        .await
        .map_err(|e| write_error(format!("staged merge task failed: {e}")))??;
        let Some((batch, deletes)) = selected else {
            return Ok(None);
        };
        let batch = staged.output_batch(&batch)?;
        let mut writer = staged.base_writer()?;
        let writer = tokio::task::spawn_blocking(move || {
            writer.write(&batch)?;
            Ok::<_, CoreError>(writer)
        })
        .await
        .map_err(|e| write_error(format!("merge encoding task failed: {e}")))??;
        staged
            .put_new_base_file(writer, deletes as i64)
            .await
            .map(Some)
    }
}

/// Stages a MOR log file for a flush of upserts and deletes. Each flush
/// writes up to one Parquet data block followed by up to one delete block.
///
/// # Example
/// ```
/// use hudi_core::write::AppendHandle;
/// # use std::sync::Arc;
/// # use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
/// # use arrow_schema::{DataType, Field, Schema};
/// # use object_store::memory::InMemory;
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// # let store = Arc::new(InMemory::new());
/// # let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Int64, false)]));
/// # let options = [
/// #     ("hoodie.table.name", "events"),
/// #     ("hoodie.table.version", "9"),
/// #     ("hoodie.table.type", "MERGE_ON_READ"),
/// # ];
/// # let batch = RecordBatch::try_from_iter([
/// #     ("_hoodie_record_key", Arc::new(StringArray::from(vec!["event-1"])) as ArrayRef),
/// #     ("value", Arc::new(Int64Array::from(vec![5])) as ArrayRef),
/// # ])?;
/// # let base = "memory://engine/table";
/// # let instant = "20261201000000001";
///
/// let mut handle = AppendHandle::builder(base)
///     .with_resolved_options(options)
///     .with_object_store(store)
///     .with_data_schema(schema)
///     .with_instant_time(instant)
///     .with_partition_path("")
///     .with_file_id("group-0")
///     .with_write_token("0-1-0")
///     .with_task_partition_id(0)
///     .with_log_version(1)
///     .build()?;
/// handle.write(&batch).await?;
/// let status = handle.close().await?;
/// assert_eq!(status.stat().total_log_blocks, Some(1));
/// # Ok(())
/// # }
/// ```
pub struct AppendHandle {
    staged: StagedWrite,
    batches: Option<Vec<RecordBatch>>,
    estimated_size: usize,
    version: i32,
    precombine: bool,
}

impl AppendHandle {
    /// Start building a new log file for a caller-assigned MOR file group.
    pub fn builder(base_uri: impl Into<String>) -> WriteHandleBuilder<Self> {
        WriteHandleBuilder::new(base_uri)
    }

    fn new(staged: StagedWrite, version: i32, precombine: bool) -> Self {
        Self {
            staged,
            version,
            precombine,
            batches: Some(Vec::new()),
            estimated_size: 0,
        }
    }

    /// The log path relative to the table root, available before any writes.
    pub fn path(&self) -> &str {
        &self.staged.path
    }

    /// Create the CREATE marker for [`Self::path`], as Java's log writers do
    /// with `WriteMarkers#createLogMarkerIfNotExists`. Optional:
    /// [`Self::close`] creates it before storing the file unless this future
    /// completed first; await it before the first [`Self::write`] to fail
    /// before any rows are encoded.
    pub fn create_marker(&self) -> impl Future<Output = Result<()>> + Send + 'static {
        self.staged.create_marker()
    }

    /// Whether the buffered Arrow data is below the configured log size limit.
    pub fn can_write(&self) -> bool {
        self.batches.is_some() && self.estimated_size < self.staged.limit
    }

    /// Add a batch of upserts or deletes to this log flush.
    /// Build `_hoodie_record_key` with [`crate::keygen::record_key_column`].
    ///
    /// # Errors
    /// Invalid input invalidates the handle.
    pub async fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        let size = if batch.num_rows() == 0 {
            0
        } else {
            batch.get_array_memory_size()
        };
        add_mutations(&self.staged, &mut self.batches, batch, &self.staged.file_id)?;
        self.estimated_size = self.estimated_size.saturating_add(size);
        Ok(())
    }

    /// Resolve per-key winners unless precombine is off, stage the log file,
    /// and return its status.
    ///
    /// # Errors
    /// Returns an error for an empty or invalid handle, an encoding error, or a storage failure.
    pub async fn close(self) -> Result<WriteStatus> {
        let batch = collect_mutations(self.batches)?
            .ok_or_else(|| write_error("cannot finish an empty log file"))?;
        let staged = self.staged;
        let ordering = self.precombine.then(|| staged.ordering.clone());
        let (batch, data, deletes) = tokio::task::spawn_blocking(move || {
            let (data, deletes) = select_mutations(&batch, ordering.as_deref())?;
            Ok::<_, CoreError>((batch, data, deletes))
        })
        .await
        .map_err(|e| write_error(format!("append merge task failed: {e}")))??;
        let mut bytes = Vec::new();
        if !data.is_empty() {
            let batch = staged.output_batch(&take_selected(batch.clone(), &data)?)?;
            let schema = arrow_schema_to_avro_json(batch.schema().as_ref())?;
            let mut writer = ParquetFileWriter::for_log_block(batch.schema())
                .with_resolved_options(staged.configs.as_options())
                .build()?;
            let encoded = tokio::task::spawn_blocking(move || {
                writer.write(&batch)?;
                writer.finish()
            })
            .await
            .map_err(|e| write_error(format!("append encoding task failed: {e}")))??;
            bytes = encoded
                .into_log_block(&staged.instant, &schema)
                .into_bytes();
        }
        if !deletes.is_empty() {
            bytes.extend(delete_block(
                &batch,
                &deletes,
                &staged.instant,
                &staged.partition,
                &staged.ordering,
            )?);
        }
        let mut stat = boxed(staged.put(bytes)).await?;
        let data_rows = data.len() as i64;
        let deleted_rows = deletes.len() as i64;
        // Java's v8+ append stats use the delta instant and start a new log
        // file. CDC, which would require the previous slice in the stat, is excluded.
        stat.base_file = Some(String::new());
        stat.prev_commit = Some(staged.instant);
        stat.log_version = Some(self.version);
        stat.log_offset = Some(0);
        stat.log_files = Some(vec![staged.file_name]);
        stat.num_writes = Some(data_rows);
        stat.num_inserts = Some(if staged.first_file { data_rows } else { 0 });
        stat.num_update_writes = Some(if staged.first_file { 0 } else { data_rows });
        stat.num_deletes = Some(deleted_rows);
        stat.total_log_records = Some(data_rows + deleted_rows);
        stat.total_log_files = Some(1);
        stat.total_log_blocks = Some(i64::from(!data.is_empty()) + i64::from(!deletes.is_empty()));
        Ok(WriteStatus {
            stat,
            column_ranges: None,
        })
    }
}

fn select_mutations(
    batch: &RecordBatch,
    ordering: Option<&[String]>,
) -> Result<(Vec<u32>, Vec<u32>)> {
    let markers = delete_marker_rows(batch);
    let is_data = |row: &u32| !markers[*row as usize];
    match ordering {
        Some(ordering) => Ok(winning_rows(batch, ordering)?
            .into_iter()
            .partition(is_data)),
        None => Ok((0..batch.num_rows() as u32).partition(is_data)),
    }
}

fn take_selected(batch: RecordBatch, rows: &[u32]) -> Result<RecordBatch> {
    if rows.len() == batch.num_rows() {
        Ok(batch)
    } else {
        take_batch(&batch, rows)
    }
}

fn add_mutations(
    staged: &StagedWrite,
    batches: &mut Option<Vec<RecordBatch>>,
    batch: &RecordBatch,
    file_name: &str,
) -> Result<()> {
    let mut pending = batches.take().ok_or_else(invalid_handle)?;
    let batch = staged.prepare(batch, true, file_name)?;
    if batch.num_rows() > 0 {
        pending.push(batch);
    }
    *batches = Some(pending);
    Ok(())
}

fn collect_mutations(batches: Option<Vec<RecordBatch>>) -> Result<Option<RecordBatch>> {
    let batches = batches.ok_or_else(invalid_handle)?;
    if batches.is_empty() {
        return Ok(None);
    }
    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
    u32::try_from(rows).map_err(|_| write_error("too many mutations for one file flush"))?;
    Ok(Some(super::rows::concat(&batches)?))
}

#[cfg(test)]
mod tests;
