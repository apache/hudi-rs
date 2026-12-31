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
//! Write APIs for Hudi tables.
//!
//! The writes are methods on [`Table`](crate::table::Table): `append`, `upsert`, `upsert_with`,
//! `update`, `delete`, `delete_keys`, `overwrite`, and `dynamic_partition_overwrite`. A write that
//! changes data is one commit, and updates the metadata table (when enabled) in the same
//! transaction. Merge-on-read tables also compact (experimental) with `compact` and
//! `await_compaction`. Files staged with [`CreateHandle`], [`MergeHandle`] and [`AppendHandle`]
//! are committed with `start_commit`, which takes a [`WriteOperationType`] and starts a commit,
//! a deltacommit on a merge-on-read table, or, for an overwrite, a replacecommit,
//! `start_commit_with_options`, which also takes [`StartCommitOptions`] and starts a partition
//! delete, `commit` and `recommit`, which take [`CommitOptions`], `rollback`, `pending_commits`
//! and `has_live_heartbeat`. This module holds
//! [`WriteResult`], [`UpsertOptions`], [`CompactionResult`], the [`TableCreateBuilder`] behind
//! [`Table::create`](crate::table::Table::create), and the lock provider types. Every write
//! returns a [`WriteResult`].

pub(crate) mod append;
pub(crate) mod archival;
mod clustering;
mod compaction_plan;
mod create;
mod file;
pub(crate) mod heartbeat;
mod keygen;
pub mod lock;
pub(crate) mod markers;
pub(crate) mod metadata;
mod metadata_compaction;
mod operation;
#[cfg(test)]
mod request_tests;
mod rewrite;
mod variant;
pub use variant::AppendOptions;
pub(crate) mod rollback;
pub(crate) mod savepoint;
pub(crate) mod sizing;
pub(crate) mod table_service;
pub(crate) mod transaction;

pub(crate) use append::append_batches;
pub use clustering::ClusteringOptions;
pub use compaction_plan::CompactionOptions;
pub use create::TableCreateBuilder;
pub use file::{EncodedFile, ParquetFileWriter, ParquetFileWriterBuilder};
pub(crate) use keygen::ensure_supported_key_generator;
pub use lock::{InProcessLockProvider, LockLease, LockProvider};
pub use operation::WriteOperationType;
pub use rewrite::handles::{
    AppendHandle, CreateHandle, MergeHandle, WriteHandleBuilder, WriteStatus,
};
pub use rewrite::{ClusteringResult, CompactionResult, UpsertOptions};
pub(crate) use rewrite::{
    await_async_compaction, cluster_table, compact_table, delete_filter, delete_keys,
    delete_records, dynamic_partition_overwrite_batches, maybe_compact_inline, overwrite_batches,
    resolve_sort_columns, run_clustering, schedule_clustering, update_filter, upsert_batches,
};
pub(crate) use rewrite::{ensure_parquet_base_file_format, ensure_writable_table_version};
pub use savepoint::Savepoint;
pub use transaction::{CommitOptions, StartCommitOptions};

use std::collections::HashMap;
use std::collections::HashSet;
use std::str::FromStr;

use crate::Result;
use crate::error::CoreError;
use crate::file_group::log_file::writer::LogFileWriter;
use crate::file_group::log_file::{BlockMetadataKey, BlockType};
use crate::metadata::meta_field::MetaField;
use crate::metadata::table::records::MetadataPartitionType;
use crate::schema::delete::delete_record_list_avro_schema_json;
use crate::storage::Storage;
use crate::storage::error::StorageError;
use crate::table::partition::PARTITION_METAFIELD_PREFIX;
use crate::timeline::instant::{Action, Instant};
use crate::util::concurrency::AbortOnDrop;

/// Write `.hoodie_partition_metadata` if missing (required for Spark FS partition listing).
pub(crate) async fn ensure_partition_metadata(
    storage: &Storage,
    partition_path: &str,
    instant: &str,
) -> Result<()> {
    if partition_path.is_empty() {
        return Ok(());
    }
    let meta_rel = format!("{partition_path}/{PARTITION_METAFIELD_PREFIX}");
    if storage.exists(&meta_rel).await? {
        return Ok(());
    }
    let depth = partition_path.matches('/').count() + 1;
    // Java `Properties.store` format consumed by HoodiePartitionMetadata.
    let body = format!(
        "#partition metadata\n\
         commitTime={instant}\n\
         partitionDepth={depth}\n"
    );
    storage.put_file(&meta_rel, body.into_bytes()).await?;
    Ok(())
}

/// Ensure `.hoodie_partition_metadata` exists for each partition in
/// `partition_paths`, running the checks together at a bounded concurrency
/// rather than one after another, so the round trips do not grow with the
/// number of partitions a write touches (see #1444).
///
/// Duplicate partition paths are checked once. A single failure aborts the
/// write: without the metadata a Spark FS read would not list the partition.
pub(crate) async fn ensure_partition_metadata_bulk(
    storage: &Storage,
    partition_paths: impl IntoIterator<Item = impl AsRef<str>>,
    instant: &str,
    concurrency: usize,
) -> Result<()> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut unique: Vec<String> = Vec::new();
    for partition_path in partition_paths {
        let partition_path = partition_path.as_ref();
        if !partition_path.is_empty() && seen.insert(partition_path.to_string()) {
            unique.push(partition_path.to_string());
        }
    }
    for chunk in unique.chunks(concurrency.max(1)) {
        let running = chunk
            .iter()
            .map(|partition_path| ensure_partition_metadata(storage, partition_path, instant));
        futures::future::try_join_all(running).await?;
    }
    Ok(())
}

/// Align `batch` to `target` when the two schemas differ only in nullability
/// or field metadata, or in the order of Variant storage children. Spark may
/// order the Variant children differently and may evolve a table schema to
/// all-nullable fields. Returns `None` for incompatible fields,
/// or when tightening nullability would be invalidated by actual nulls.
pub(crate) fn align_batch_to_schema(
    batch: &arrow_array::RecordBatch,
    target: &std::sync::Arc<arrow_schema::Schema>,
) -> Option<arrow_array::RecordBatch> {
    if &batch.schema() == target {
        return Some(batch.clone());
    }
    if batch.num_columns() != target.fields().len() {
        return None;
    }
    let source = batch.schema();
    let columns = source
        .fields()
        .iter()
        .zip(target.fields())
        .zip(batch.columns())
        .map(|((from, to), array)| {
            if !append::write_fields_match(from, to) {
                return None;
            }
            if from.data_type() == to.data_type() {
                return Some(array.clone());
            }
            // Compatible Variant structs may differ in child order. Arrow casts
            // these by name, retaining the parent validity bitmap.
            arrow_cast::cast(array, to.data_type()).ok()
        })
        .collect::<Option<Vec<_>>>()?;
    arrow_array::RecordBatch::try_new(target.clone(), columns).ok()
}

/// Never tightens a column the table declares nullable: older files may hold
/// nulls, and a commit schema that tightened the column would fail every later
/// read of them (Java's `canonicalizeSchema` widens the same way).
/// Callers have already matched the batches to `table_schema` by name and type.
pub(crate) fn widen_to_table_nullability(
    batches: &[arrow_array::RecordBatch],
    table_schema: &arrow_schema::Schema,
) -> Result<Vec<arrow_array::RecordBatch>> {
    batches
        .iter()
        .map(|batch| {
            let source = batch.schema();
            let fields: Vec<arrow_schema::Field> = source
                .fields()
                .iter()
                .map(|field| {
                    let table_nullable = table_schema
                        .field_with_name(field.name())
                        .is_ok_and(|table_field| table_field.is_nullable());
                    field
                        .as_ref()
                        .clone()
                        .with_nullable(field.is_nullable() || table_nullable)
                })
                .collect();
            let schema = arrow_schema::Schema::new_with_metadata(fields, source.metadata().clone());
            arrow_array::RecordBatch::try_new(std::sync::Arc::new(schema), batch.columns().to_vec())
                .map_err(CoreError::ArrowError)
        })
        .collect()
}

/// Drops the writer-managed meta columns; `_hoodie_is_deleted` and other
/// `_hoodie_`-prefixed data columns stay.
pub(crate) fn strip_meta_columns(
    batch: &arrow_array::RecordBatch,
) -> Result<arrow_array::RecordBatch> {
    let keep: Vec<usize> = (0..batch.num_columns())
        .filter(|&i| !MetaField::is_meta_field(batch.schema().field(i).name()))
        .collect();
    batch.project(&keep).map_err(CoreError::ArrowError)
}

fn table_version(table: &crate::table::Table) -> isize {
    table
        .hudi_configs
        .get(crate::config::table::HudiTableConfig::TableVersion)
        .map_or(0, isize::from)
}

/// Normalizes caller batches at a public write entry point.
///
/// Meta columns are dropped as in a non-prepped Java write, since the writer
/// assigns them. Each column is cast to the type its commit schema reads back
/// (the Avro round trip of [`append::arrow_schema_to_avro_json`]), so a later
/// write with the same input schema matches the table and every file carries
/// the commit schema's types. The first write is included so that every file
/// of the table agrees, which a reader taking each file's own schema needs in
/// order to combine them.
pub(crate) fn normalize_for_write(
    table: &crate::table::Table,
    batches: &[arrow_array::RecordBatch],
) -> Result<Vec<arrow_array::RecordBatch>> {
    let version = table_version(table);
    batches
        .iter()
        .map(|batch| normalize_write_batch(batch, version))
        .collect()
}

pub(crate) fn normalize_write_batch(
    batch: &arrow_array::RecordBatch,
    version: isize,
) -> Result<arrow_array::RecordBatch> {
    let batch = strip_meta_columns(batch)?;
    let source = batch.schema();
    for (field, column) in source.fields().iter().zip(batch.columns()) {
        check_variant_version(field, version)?;
        variant::validate(field, column)?;
    }
    let target = normalize_write_schema(&source, version)?;
    cast_batch_to(&batch, &std::sync::Arc::new(target))
}

/// Casts each column of `batch` whose type differs from the same column of `target`.
pub(crate) fn cast_batch_to(
    batch: &arrow_array::RecordBatch,
    target: &arrow_schema::SchemaRef,
) -> Result<arrow_array::RecordBatch> {
    let mut changed = false;
    let mut columns = Vec::with_capacity(batch.num_columns());
    for ((field, column), to) in batch
        .schema()
        .fields()
        .iter()
        .zip(batch.columns())
        .zip(target.fields())
    {
        let to = to.data_type();
        if to == field.data_type() {
            columns.push(column.clone());
            continue;
        }
        changed = true;
        // A lossy cast must fail rather than write nulls.
        let options = arrow::compute::CastOptions {
            safe: false,
            ..Default::default()
        };
        let casted = arrow::compute::cast_with_options(column.as_ref(), to, &options)
            .map_err(|e| write_cast_error(field, to, e))?;
        columns.push(casted);
    }
    if !changed {
        return Ok(batch.clone());
    }
    arrow_array::RecordBatch::try_new_with_options(
        target.clone(),
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(|e| CoreError::Schema(format!("cannot rebuild batch for writing: {e}")))
}

pub(crate) fn write_cast_error(
    field: &arrow_schema::Field,
    to: &arrow_schema::DataType,
    detail: impl std::fmt::Display,
) -> CoreError {
    CoreError::Schema(format!(
        "cannot convert column '{}' from {} to {to} for writing: {detail}",
        field.name(),
        field.data_type()
    ))
}

/// The schema [`normalize_write_batch`] gives a batch of `source` without meta columns.
pub(crate) fn normalize_write_schema(
    source: &arrow_schema::Schema,
    version: isize,
) -> Result<arrow_schema::Schema> {
    use arrow_schema::Field;
    for field in source.fields() {
        check_variant_version(field, version)?;
    }
    let read_back = crate::schema::resolver::avro_json_to_arrow_schema(
        &append::arrow_schema_to_avro_json(source)?,
    )?;
    let fields: Vec<_> = source
        .fields()
        .iter()
        .zip(read_back.fields())
        .map(|(field, read_back)| {
            if read_back.data_type() == field.data_type() {
                field.clone()
            } else {
                std::sync::Arc::new(
                    Field::new(
                        field.name(),
                        read_back.data_type().clone(),
                        field.is_nullable(),
                    )
                    .with_metadata(field.metadata().clone()),
                )
            }
        })
        .collect();
    Ok(arrow_schema::Schema::new_with_metadata(
        fields,
        source.metadata().clone(),
    ))
}

fn check_variant_version(field: &arrow_schema::Field, version: isize) -> Result<()> {
    if version < 9 && crate::schema::variant::contains_variant(field) {
        return Err(CoreError::Unsupported(
            "Variant writes require table version 9".into(),
        ));
    }
    Ok(())
}

/// A file ID for a new file group, as Java's create handles name one: a random
/// UUID prefix (`FSUtils.createNewFileIdPfx`) with the `-0` suffix
/// `FSUtils.createNewFileId(prefix, 0)` appends for the first file written
/// under it. Pass it to [`WriteHandleBuilder::with_file_id`].
///
/// # Example
///
/// ```
/// let file_id = hudi_core::write::new_file_id();
/// assert_eq!(file_id.len(), 38);
/// assert!(file_id.ends_with("-0"));
/// ```
pub fn new_file_id() -> String {
    format!("{}-0", uuid::Uuid::new_v4())
}

/// The write token of one attempt at a handle, Java
/// `FSUtils.makeWriteToken(taskPartitionId, stageId, taskAttemptId)`:
/// `{task_partition_id}-{stage_id}-{task_attempt_id}`. It names the handle's
/// output file, so a retried attempt takes a new token. Pass it to
/// [`WriteHandleBuilder::with_write_token`], with the same task partition ID
/// passed to [`WriteHandleBuilder::with_task_partition_id`].
///
/// # Example
///
/// ```
/// assert_eq!(hudi_core::write::make_write_token(3, 1, 12), "3-1-12");
/// ```
pub fn make_write_token(task_partition_id: u32, stage_id: u32, task_attempt_id: u64) -> String {
    format!("{task_partition_id}-{stage_id}-{task_attempt_id}")
}

/// Write `{ts}.{action}.requested` then inflight markers (Java ActiveTimeline fencing).
///
/// COW commit inflight uses `{ts}.inflight` (no action infix); other actions use
/// `{ts}.{action}.inflight`. Java v2 content parity: `requested` is empty except
/// for replacecommits (which carry `HoodieRequestedReplaceMetadata`); `inflight`
/// carries a `HoodieCommitMetadata` container with the operation type.
pub(crate) async fn fence_timeline_instant(
    storage: &Storage,
    timeline_dir: &str,
    timestamp: &str,
    action: Action,
    requested_bytes: Vec<u8>,
    inflight_bytes: Vec<u8>,
) -> Result<()> {
    fence_timeline_instant_and(
        storage,
        timeline_dir,
        timestamp,
        action,
        requested_bytes,
        inflight_bytes,
        async { Ok(()) },
    )
    .await
}

/// [`fence_timeline_instant`], running `beside` once the requested file is
/// stored, while the inflight file is.
pub(crate) async fn fence_timeline_instant_and(
    storage: &Storage,
    timeline_dir: &str,
    timestamp: &str,
    action: Action,
    requested_bytes: Vec<u8>,
    inflight_bytes: Vec<u8>,
    beside: impl Future<Output = Result<()>>,
) -> Result<()> {
    store_fencing_files(
        storage,
        timeline_dir,
        timestamp,
        action,
        requested_bytes,
        inflight_bytes,
        beside,
    )
    .await
    .map_err(|failure| match failure.error {
        CoreError::Storage(error @ StorageError::AlreadyExists(..)) => instant_conflict(error),
        error => error,
    })
}

/// The requested instant of `action` at `timestamp`: `{ts}.{action}.requested`.
pub(crate) fn requested_instant(timestamp: &str, action: &Action) -> Result<Instant> {
    Instant::from_str(&format!("{timestamp}.{}.requested", action.as_ref()))
        .map_err(|e| CoreError::Write(format!("invalid fencing instant: {e}")))
}

/// The inflight instant of `action` at `timestamp`. A COW commit's is
/// `{ts}.inflight`, with no action infix; every other action's is
/// `{ts}.{action}.inflight`.
pub(crate) fn inflight_instant(timestamp: &str, action: &Action) -> Result<Instant> {
    if *action == Action::Commit {
        Instant::from_str(&format!("{timestamp}.inflight"))
    } else {
        Instant::from_str(&format!("{timestamp}.{}.inflight", action.as_ref()))
    }
    .map_err(|e| CoreError::Write(format!("invalid fencing instant: {e}")))
}

/// Why [`store_fencing_files`] failed, and whether it had stored the
/// requested file.
struct FencingFailure {
    error: CoreError,
    requested_stored: bool,
}

async fn store_fencing_files(
    storage: &Storage,
    timeline_dir: &str,
    timestamp: &str,
    action: Action,
    requested_bytes: Vec<u8>,
    inflight_bytes: Vec<u8>,
    beside: impl Future<Output = Result<()>>,
) -> std::result::Result<(), FencingFailure> {
    let failed = |requested_stored| {
        move |error: CoreError| FencingFailure {
            error,
            requested_stored,
        }
    };
    let requested = requested_instant(timestamp, &action).map_err(failed(false))?;
    let inflight = inflight_instant(timestamp, &action).map_err(failed(false))?;
    let requested_path = requested
        .relative_path_with_base(timeline_dir)
        .map_err(failed(false))?;
    let inflight_path = inflight
        .relative_path_with_base(timeline_dir)
        .map_err(failed(false))?;

    // Create-if-absent: a second writer minting the same instant must surface
    // as a conflict here, not silently share (and later clobber) the instant.
    storage
        .put_file_if_absent(&requested_path, requested_bytes)
        .await
        .map_err(|e| failed(false)(e.into()))?;
    // Both are awaited before a failure is reported, so neither put is
    // dropped in flight to land behind a later rollback.
    let (inflight, beside) = futures::join!(
        storage.put_file_if_absent(&inflight_path, inflight_bytes),
        beside
    );
    // A metadata table fencing file another writer stored says it holds the
    // instant time, whatever became of the inflight put.
    match beside {
        Err(error) if is_fencing_file_taken(&error) => Err(failed(true)(error)),
        beside => {
            inflight.map_err(|e| failed(true)(e.into()))?;
            beside.map_err(failed(true))
        }
    }
}

/// Whether `error` says another writer stored a fencing file first: the
/// storage error, or the write conflict [`fence_timeline_instant`] reports it
/// as, which is the only write conflict it returns.
fn is_fencing_file_taken(error: &CoreError) -> bool {
    matches!(
        error,
        CoreError::Storage(StorageError::AlreadyExists(..)) | CoreError::WriteConflict { .. }
    )
}

/// Delete the requested and inflight files [`fence_timeline_instant`] stored.
pub(crate) async fn delete_fencing_files(
    storage: &Storage,
    timeline_dir: &str,
    instant: &str,
    action: Action,
) -> Result<()> {
    let requested = requested_instant(instant, &action)?.relative_path_with_base(timeline_dir)?;
    let inflight = inflight_instant(instant, &action)?.relative_path_with_base(timeline_dir)?;
    storage.delete_file(&requested).await?;
    storage.delete_file(&inflight).await?;
    Ok(())
}

/// What a data write needs to fence its instant besides the fencing files:
/// the heartbeat it starts before them and the snapshot it checks the
/// timeline against after them.
///
/// Together these refuse a second writer without a cross-process lock. A
/// write that finds another write's instant pending with a live heartbeat
/// does not roll it back (see `rollback_failed_writes`), and each write lists
/// the timeline again once its own fencing files are stored, so of two writes
/// that overlap, at least one sees the other and fails before it writes a data
/// file.
pub(crate) struct WriteFence {
    storage: std::sync::Arc<Storage>,
    timeline_dir: String,
    heartbeats: std::sync::Arc<heartbeat::HeartbeatClient>,
    heartbeat_settings: heartbeat::HeartbeatSettings,
    scope: Option<std::sync::Weak<()>>,
    /// Requested times of the completed commits the write plans from.
    planned_from: std::collections::HashSet<String>,
    /// Whether a completed `commit` is a compaction, which completes beside a
    /// write on a merge-on-read table.
    commit_is_compaction: bool,
    fences_metadata_commit: bool,
    /// For an instant of `Table::start_commit`, the pending writes its start
    /// found failed. Those, and the open instants this handle keeps, are not
    /// another writer, and nothing is planned yet, so only a write completed
    /// at the start's own instant time is checked. `None` for a write verb.
    staged_start: Option<std::collections::HashSet<String>>,
}

impl WriteFence {
    /// The fence of a write on `table`, whose timeline was listed for the
    /// write. `fences_metadata_commit` says whether the fencing stores the
    /// metadata delta commit's fencing files too.
    pub(crate) fn new(table: &crate::table::Table, fences_metadata_commit: bool) -> Result<Self> {
        Ok(Self {
            storage: table.file_system_view.storage.clone(),
            timeline_dir: append::timeline_dir(table),
            heartbeats: table.heartbeats.clone(),
            heartbeat_settings: heartbeat::HeartbeatSettings::from_configs(&table.hudi_configs)?,
            scope: table.current_write_scope(),
            planned_from: table
                .timeline
                .completed_commits
                .iter()
                .map(|instant| instant.requested_time.clone())
                .collect(),
            commit_is_compaction: table.is_mor(),
            fences_metadata_commit,
            staged_start: None,
        })
    }

    /// The fence of an instant of `Table::start_commit` on `table`, whose
    /// start found the pending writes `failed`.
    pub(crate) fn for_staged_commit(
        table: &crate::table::Table,
        failed: std::collections::HashSet<String>,
    ) -> Result<Self> {
        Ok(Self {
            staged_start: Some(failed),
            ..Self::new(table, false)?
        })
    }

    /// Start the heartbeat of `instant`, store its fencing files as
    /// [`fence_timeline_instant_and`] does with `beside`, release
    /// `critical_section`, then refuse the write if the timeline shows another
    /// writer, removing the fencing files again.
    ///
    /// The heartbeat goes first, as in Java's `startCommit`, so a writer that
    /// sees the pending instant also sees its heartbeat.
    pub(crate) async fn fence(
        self,
        instant: &str,
        action: Action,
        requested_bytes: Vec<u8>,
        inflight_bytes: Vec<u8>,
        critical_section: lock::LockLease,
        beside: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        let started = self
            .heartbeats
            .start(
                self.storage.clone(),
                instant,
                self.heartbeat_settings,
                self.scope.clone(),
            )
            .await?;
        if let Err(failure) = store_fencing_files(
            self.storage.as_ref(),
            &self.timeline_dir,
            instant,
            action.clone(),
            requested_bytes,
            inflight_bytes,
            beside,
        )
        .await
        {
            let Some(conflict) = same_instant_time_conflict(instant, &failure.error) else {
                return Err(failure.error);
            };
            // The heartbeat, named by the instant time alone, is the other
            // writer's too; only the files this write stored are its own.
            if started {
                self.heartbeats.release(instant);
            }
            if failure.requested_stored
                && let Err(error) =
                    delete_fencing_files(self.storage.as_ref(), &self.timeline_dir, instant, action)
                        .await
            {
                log::warn!(
                    "removing the fencing files of refused instant {instant} failed: {error}"
                );
            }
            return Err(conflict);
        }
        drop(critical_section);
        self.refuse_other_writer(instant, action, started).await
    }

    /// Refuse the write of `instant`, whose fencing files are stored, if the
    /// timeline shows another writer, removing those fencing files again.
    /// `started` says whether the write started the instant's heartbeat; it
    /// is left to the other writer when that writer holds the same instant
    /// time.
    pub(crate) async fn refuse_other_writer(
        &self,
        instant: &str,
        action: Action,
        started: bool,
    ) -> Result<()> {
        let Some(conflict) = self.find_other_writer(instant, &action).await? else {
            return Ok(());
        };
        if conflict.same_instant_time && started {
            self.heartbeats.release(instant);
        }
        if let Err(error) = self.unfence(instant, action).await {
            log::warn!("removing the fencing files of refused instant {instant} failed: {error}");
        }
        Err(CoreError::instant_lost(format!(
            "instant {instant} was not committed because {}; the table takes one writer at a \
             time",
            conflict.description
        )))
    }

    /// Another writer's instant on the timeline as listed now: a pending data
    /// write, which started while this one did, or a completed data write the
    /// plan did not see. A compaction is a table service, not a writer. An
    /// instant of another action at this write's own instant time is another
    /// writer's too.
    async fn find_other_writer(
        &self,
        instant: &str,
        action: &Action,
    ) -> Result<Option<OtherWriter>> {
        let listing = rollback::list_timeline(self.storage.as_ref(), &self.timeline_dir).await?;
        let is_write = |action: &str| matches!(action, "commit" | "deltacommit" | "replacecommit");
        let not_a_writer = |timestamp: &str| {
            self.staged_start.as_ref().is_some_and(|failed| {
                failed.contains(timestamp) || self.heartbeats.runs_unscoped(timestamp)
            })
        };
        // The timeline groups fencing files by instant time, so another
        // action's files at this instant time are told apart by name. Any
        // other action at this instant time collides with this write.
        let other_action_at_instant_time = |pending: &rollback::PendingInstant| {
            pending.fencing_files.iter().find_map(|name| {
                let found = match rollback::action_from_fencing_name(name, instant) {
                    found if found.is_empty() => "commit".to_string(),
                    found => found,
                };
                (found != action.as_ref()).then_some(found)
            })
        };
        // Whatever conflict is reported, another instant at this instant time
        // holds the heartbeat too.
        let same_instant_time = listing.pending.iter().any(|pending| {
            pending.timestamp == instant && other_action_at_instant_time(pending).is_some()
        }) || listing
            .completed
            .iter()
            .any(|(timestamp, _)| timestamp == instant);
        let conflict = |description: String| {
            Ok(Some(OtherWriter {
                description,
                same_instant_time,
            }))
        };
        for pending in &listing.pending {
            if pending.timestamp != instant {
                if is_write(&pending.action) && !not_a_writer(&pending.timestamp) {
                    return conflict(format!(
                        "{} {} of another writer is pending",
                        pending.action, pending.timestamp
                    ));
                }
            } else if let Some(other) = other_action_at_instant_time(pending) {
                return conflict(format!(
                    "{other} {instant} of another writer is pending at the same instant time"
                ));
            }
        }
        match listing.completed.iter().find(|(timestamp, action)| {
            timestamp == instant
                || (self.staged_start.is_none()
                    && is_write(action)
                    && !(self.commit_is_compaction && action == "commit")
                    && !self.planned_from.contains(timestamp))
        }) {
            Some((timestamp, action)) => conflict(format!(
                "{action} {timestamp} of another writer completed after this write listed the \
                 timeline"
            )),
            None => Ok(None),
        }
    }

    async fn unfence(&self, instant: &str, action: Action) -> Result<()> {
        if self.fences_metadata_commit {
            metadata::abort_metadata_commit(self.storage.as_ref(), instant).await?;
        }
        delete_fencing_files(self.storage.as_ref(), &self.timeline_dir, instant, action).await
    }
}

/// The refusal of a write that lost a fencing file of `instant` to another
/// writer that minted the same instant time, as two processes can, or `None`
/// when `error` is not that.
pub(crate) fn same_instant_time_conflict(instant: &str, error: &CoreError) -> Option<CoreError> {
    is_fencing_file_taken(error).then(|| {
        CoreError::instant_lost(format!(
            "instant {instant} was not committed because another writer started an instant \
             at the same time ({error}); the table takes one writer at a time"
        ))
    })
}

/// Another writer [`WriteFence::find_other_writer`] found.
struct OtherWriter {
    description: String,
    /// Whether the timeline holds another instant at this write's instant
    /// time, which then holds its heartbeat too.
    same_instant_time: bool,
}

pub(crate) fn instant_conflict(error: StorageError) -> CoreError {
    match error {
        StorageError::AlreadyExists(path, _) => CoreError::instant_lost(format!(
            "'{path}' already exists: another writer started the same instant or a failed write left it"
        )),
        error => error.into(),
    }
}

/// Concurrent file-write tasks per write (optional
/// `hoodie.write.task.parallelism`; default 2 × available cores to overlap
/// CPU-bound parquet encoding with storage I/O). `1` runs sequentially.
pub(crate) fn write_task_parallelism(table: &crate::table::Table) -> usize {
    table
        .hudi_configs
        .as_options()
        .get("hoodie.write.task.parallelism")
        .and_then(|v| v.parse().ok())
        .filter(|n: &usize| *n >= 1)
        .unwrap_or_else(|| 2 * crate::util::concurrency::available_cores())
}

/// Run write tasks with bounded concurrency on the runtime's worker threads;
/// results come back in input order.
pub(crate) async fn run_write_tasks<T: Send + 'static>(
    tasks: Vec<futures::future::BoxFuture<'static, Result<T>>>,
    parallelism: usize,
) -> Vec<Result<T>> {
    use futures::StreamExt;
    let count = tasks.len();
    let mut results: Vec<Option<Result<T>>> = std::iter::repeat_with(|| None).take(count).collect();
    // Collected rather than mapped lazily: a stream that projects through the
    // closure's output defeats the compiler's Send check on callers' futures.
    let indexed: Vec<_> = tasks
        .into_iter()
        .enumerate()
        .map(|(index, task)| async move {
            let result = AbortOnDrop(tokio::spawn(task))
                .await
                .unwrap_or_else(|e| Err(CoreError::Write(format!("write task failed: {e}"))));
            (index, result)
        })
        .collect();
    let mut stream = futures::stream::iter(indexed).buffer_unordered(parallelism.max(1));
    while let Some((index, result)) = stream.next().await {
        results[index] = Some(result);
    }
    results
        .into_iter()
        .map(|r| r.unwrap_or_else(|| Err(CoreError::Write("write task vanished".to_string()))))
        .collect()
}

/// Output of one parquet base-file or log-file write task.
#[derive(Clone)]
pub(crate) struct FileTaskOutput {
    pub size: i64,
    /// Footer column ranges when column_stats collection was requested.
    pub ranges: Option<Vec<crate::metadata::table::column_stats::ColumnRangeStats>>,
}

/// What a file write task waits for and reports between encoding its file
/// and putting it.
pub(crate) struct BeforePut {
    /// The write's markers, stored before the put starts.
    pub markers: markers::MarkersGate,
    /// Sent the file's size and column ranges once it is encoded.
    pub encoded: Option<futures::channel::oneshot::Sender<FileTaskOutput>>,
}

impl BeforePut {
    async fn ready(self, output: &FileTaskOutput) -> Result<()> {
        if let Some(encoded) = self.encoded {
            let _ = encoded.send(output.clone());
        }
        self.markers.stored().await
    }
}

/// A base-file write task: encode, then put after `before_put`, when given.
pub(crate) fn parquet_file_task(
    storage: std::sync::Arc<Storage>,
    props: parquet::file::properties::WriterProperties,
    bloom: Option<crate::bloom::BloomFilterConfig>,
    prepare: impl FnOnce() -> Result<Vec<arrow_array::RecordBatch>> + Send + 'static,
    relative_path: String,
    collect_ranges: bool,
    before_put: Option<BeforePut>,
) -> futures::future::BoxFuture<'static, Result<FileTaskOutput>> {
    Box::pin(async move {
        let prepared = tokio::task::spawn_blocking(prepare)
            .await
            .map_err(|e| CoreError::Write(format!("write task panicked: {e}")))??;
        let encoded = file::encode_parquet(props, bloom, prepared, collect_ranges).await?;
        let output = FileTaskOutput {
            size: encoded.bytes.len() as i64,
            ranges: encoded.column_ranges,
        };
        if let Some(before_put) = before_put {
            before_put.ready(&output).await?;
        }
        storage.put_file(&relative_path, encoded.bytes).await?;
        Ok(output)
    })
}

/// A MOR log-file write task: encode the parquet payload, wrap it into a
/// `ParquetData` log block, then put after `before_put`, when given.
#[allow(clippy::too_many_arguments)]
pub(crate) fn log_file_task(
    storage: std::sync::Arc<Storage>,
    props: parquet::file::properties::WriterProperties,
    prepare: impl FnOnce() -> Result<Vec<arrow_array::RecordBatch>> + Send + 'static,
    relative_path: String,
    instant: String,
    schema_json: String,
    collect_ranges: bool,
    before_put: Option<BeforePut>,
) -> futures::future::BoxFuture<'static, Result<FileTaskOutput>> {
    Box::pin(async move {
        let prepared = tokio::task::spawn_blocking(prepare)
            .await
            .map_err(|e| CoreError::Write(format!("write task panicked: {e}")))??;
        let encoded = file::encode_parquet(props, None, prepared, collect_ranges).await?;
        let encoded =
            tokio::task::spawn_blocking(move || encoded.into_log_block(&instant, &schema_json))
                .await
                .map_err(|e| CoreError::Write(format!("log block task panicked: {e}")))?;
        let output = FileTaskOutput {
            size: encoded.bytes.len() as i64,
            ranges: encoded.column_ranges,
        };
        if let Some(before_put) = before_put {
            before_put.ready(&output).await?;
        }
        storage.put_file(&relative_path, encoded.bytes).await?;
        Ok(output)
    })
}

/// Completion-side bookkeeping, run inside the second critical section after
/// the action completes: archival of the data timeline (user design; Java
/// archives post-commit outside the lock). The caller deletes the write's
/// markers.
///
/// `listed_at_start` says the handle listed its timeline as this write began
/// and nothing but the write has added to it since, which holds for a write
/// and not for a compaction that ran beside writes.
pub(crate) async fn post_complete_bookkeeping(
    table: &crate::table::Table,
    storage: &Storage,
    listed_at_start: bool,
) -> Result<()> {
    let (min_keep, max_keep) = archival::validated_keep_range(&table.hudi_configs)?;
    // Archival starts past `max_keep` completed commits. The write listed
    // the timeline when it began and has added one commit, so with fewer
    // than `max_keep` listed there is nothing to archive and no need to list.
    if listed_at_start && table.timeline.completed_commits.len() < max_keep {
        return Ok(());
    }
    // `hoodie.archive.automatic=false` skips archival on write (Java's
    // `autoArchiveOnCommit` early return), right next to the archival call
    // so the check moves with it if the call is relocated.
    if archival::archive_automatic_enabled(&table.hudi_configs) {
        // A handle can enable the metadata table of a table that never built one.
        let files = MetadataPartitionType::Files.partition_name().to_string();
        let metadata_timeline = (table.is_metadata_table_enabled()
            && table.get_metadata_table_partitions().contains(&files))
        .then_some(metadata_compaction::MDT_TIMELINE);
        archival::archive_timeline_if_needed(
            storage,
            &crate::write::append::timeline_dir(table),
            &crate::timeline::lsm_tree::history_dir(&table.hudi_configs),
            metadata_timeline,
            min_keep,
            max_keep,
        )
        .await?;
    }
    // The metadata table's own timeline is not archived. Java's writers archive
    // it as far as the data table's active timeline.
    Ok(())
}

/// Inflight instant metadata: a `HoodieCommitMetadata` with the operation type
/// and empty stats (Java writes the workload profile here; readers only need a
/// parseable container).
pub(crate) fn inflight_commit_metadata_bytes(operation: &str, layout_two: bool) -> Result<Vec<u8>> {
    let metadata = crate::metadata::commit::HoodieCommitMetadata {
        version: Some(1),
        operation_type: Some(operation.to_string()),
        partition_to_write_stats: Some(std::collections::HashMap::new()),
        compacted: Some(false),
        extra_metadata: Some(std::collections::HashMap::new()),
        partition_to_replace_file_ids: None,
    };
    if layout_two {
        metadata.to_avro_bytes()
    } else {
        metadata.to_json_bytes()
    }
}

/// Build a v3 `BlockType::Delete` log block (`HoodieDeleteRecordList` Avro payload).
///
/// `ordering_val` of `0` matches Java's commit-time / unknown-ordering fallback so a later
/// re-insert is not permanently shadowed under event-time merge.
pub(crate) fn build_delete_log_block<K: AsRef<str>, P: AsRef<str>>(
    instant: &str,
    keys: &[(K, P)],
    ordering_val: i64,
) -> Result<Vec<u8>> {
    let payload = encode_delete_record_list(keys, ordering_val);
    frame_delete_log_block(instant, payload)
}

fn frame_delete_log_block(instant: &str, payload: Vec<u8>) -> Result<Vec<u8>> {
    let length = u32::try_from(payload.len())
        .map_err(|e| CoreError::Write(format!("delete log block is too large: {e}")))?;
    let mut content = Vec::with_capacity(8 + payload.len());
    content.extend_from_slice(&3u32.to_be_bytes());
    content.extend_from_slice(&length.to_be_bytes());
    content.extend_from_slice(&payload);
    Ok(LogFileWriter::write_log_block(
        BlockType::Delete,
        HashMap::from([
            (BlockMetadataKey::InstantTime, instant.to_string()),
            (
                BlockMetadataKey::Schema,
                delete_record_list_avro_schema_json().to_string(),
            ),
        ]),
        &content,
    ))
}

/// The `HoodieDeleteRecordList` Avro datum deleting `keys`, each a record key
/// and its partition path.
///
/// Java wraps ordering primitives in wrapper records inside the `orderingVal`
/// union. `HoodieRecord.DEFAULT_ORDERING_VALUE` (0, commit-time fallback) is
/// an Integer serialized via IntWrapper (union position 2); readers only treat
/// the Int32 zero as the default. A real bigint ordering value goes through
/// LongWrapper (position 3).
fn encode_delete_record_list<K: AsRef<str>, P: AsRef<str>>(
    keys: &[(K, P)],
    ordering_val: i64,
) -> Vec<u8> {
    use crate::metadata::table::encode::{put_long, put_string};
    let key_bytes: usize = keys
        .iter()
        .map(|(key, path)| key.as_ref().len() + path.as_ref().len())
        .sum();
    let mut out = Vec::with_capacity(key_bytes + keys.len() * 16 + 16);
    // An array is one block of its items, then an empty block.
    if !keys.is_empty() {
        put_long(&mut out, keys.len() as i64);
    }
    for (record_key, partition_path) in keys {
        put_long(&mut out, 1);
        put_string(&mut out, record_key.as_ref());
        put_long(&mut out, 1);
        put_string(&mut out, partition_path.as_ref());
        if ordering_val == 0 {
            put_long(&mut out, 2);
            put_long(&mut out, 0);
        } else {
            put_long(&mut out, 3);
            put_long(&mut out, ordering_val);
        }
    }
    put_long(&mut out, 0);
    out
}

/// The same datum through the generic Avro encoder; the reference for
/// [`encode_delete_record_list`].
#[cfg(test)]
fn encode_delete_record_list_generic(
    keys: &[(String, String)],
    ordering_val: i64,
) -> Result<Vec<u8>> {
    use apache_avro::types::Value as AvroValue;
    let records = keys
        .iter()
        .map(|(record_key, partition_path)| {
            AvroValue::Record(vec![
                (
                    "recordKey".to_string(),
                    AvroValue::Union(1, Box::new(AvroValue::String(record_key.clone()))),
                ),
                (
                    "partitionPath".to_string(),
                    AvroValue::Union(1, Box::new(AvroValue::String(partition_path.clone()))),
                ),
                (
                    "orderingVal".to_string(),
                    if ordering_val == 0 {
                        AvroValue::Union(
                            2,
                            Box::new(AvroValue::Record(vec![(
                                "value".to_string(),
                                AvroValue::Int(0),
                            )])),
                        )
                    } else {
                        AvroValue::Union(
                            3,
                            Box::new(AvroValue::Record(vec![(
                                "value".to_string(),
                                AvroValue::Long(ordering_val),
                            )])),
                        )
                    },
                ),
            ])
        })
        .collect();
    Ok(apache_avro::to_avro_datum(
        crate::schema::delete::avro_schema_for_delete_record_list()?,
        AvroValue::Record(vec![(
            "deleteRecordList".to_string(),
            AvroValue::Array(records),
        )]),
    )?)
}

/// What a write adds to the metadata table when it completes.
#[derive(Default)]
pub(crate) struct MetadataTableUpdates {
    /// `files` partition entries as (partition path, file name, size, is_deleted).
    pub files: Vec<(String, String, i64, bool)>,
    pub record_index: Vec<crate::metadata::table::encode::RecordIndexEntry>,
    /// Record index puts grouped by the file their keys were written to. A
    /// write sends its puts through this or through `record_index`, not both.
    pub record_index_inserts: Vec<metadata::RecordIndexInserts>,
    /// Write stats of record index logs the write already stored, in place of
    /// `record_index` and `record_index_inserts`.
    pub record_index_stats: Option<Vec<crate::metadata::commit::HoodieWriteStat>>,
    pub column_stats: Vec<metadata::StatsFileUpdate>,
    /// Whether the metadata delta commit was fenced with the data instant
    /// (see [`metadata::fences_metadata_commit_with_instant`]), so completing
    /// the write stores only its completed file.
    pub metadata_commit_fenced: bool,
    /// Base files this write replaced or rewrote. The column stats update
    /// leaves them out of its partition_stats scan; they stay listed in the
    /// `files` partition until clean, like Java, because readers exclude
    /// replaced file groups through the replacecommit metadata and deleting
    /// them here would break time travel.
    pub replaced_paths: Vec<String>,
}

/// Group flat write stats by partition path, the shape commit metadata carries.
pub(crate) fn stats_by_partition(
    stats: Vec<crate::metadata::commit::HoodieWriteStat>,
) -> HashMap<String, Vec<crate::metadata::commit::HoodieWriteStat>> {
    let mut by_partition: HashMap<String, Vec<_>> = HashMap::new();
    for stat in stats {
        let partition = stat.partition_path.clone().unwrap_or_default();
        by_partition.entry(partition).or_default().push(stat);
    }
    by_partition
}

/// The bytes a completed data instant carries: commit metadata, or
/// replacecommit metadata when `partition_to_replace_file_ids` is given, as
/// Avro on timeline layout 2 and JSON otherwise. The recorded schema carries
/// no `_hoodie_*` meta fields, like the Java writer; callers may pass batches
/// that were read back with them.
pub(crate) fn commit_metadata_bytes(
    table: &crate::table::Table,
    operation: &str,
    partition_to_write_stats: HashMap<String, Vec<crate::metadata::commit::HoodieWriteStat>>,
    partition_to_replace_file_ids: Option<HashMap<String, Vec<String>>>,
    schema: &arrow_schema::Schema,
) -> Result<Vec<u8>> {
    commit_metadata_bytes_with_extra(
        table,
        operation,
        partition_to_write_stats,
        partition_to_replace_file_ids,
        schema,
        &HashMap::new(),
    )
}

/// [`commit_metadata_bytes`] with caller entries in `extraMetadata`, under
/// the `schema` entry as Java's `CommitUtils#buildMetadata` adds them.
pub(crate) fn commit_metadata_bytes_with_extra(
    table: &crate::table::Table,
    operation: &str,
    partition_to_write_stats: HashMap<String, Vec<crate::metadata::commit::HoodieWriteStat>>,
    partition_to_replace_file_ids: Option<HashMap<String, Vec<String>>>,
    schema: &arrow_schema::Schema,
    extra_metadata: &HashMap<String, String>,
) -> Result<Vec<u8>> {
    data_instant_metadata_bytes(
        table,
        operation,
        partition_to_write_stats,
        partition_to_replace_file_ids,
        schema,
        extra_metadata,
        false,
    )
}

/// [`commit_metadata_bytes`] for a compaction: Java marks the commit metadata
/// `compacted`, which is how its readers tell a compaction commit from a
/// copy-on-write one.
pub(crate) fn compaction_commit_metadata_bytes(
    table: &crate::table::Table,
    partition_to_write_stats: HashMap<String, Vec<crate::metadata::commit::HoodieWriteStat>>,
    schema: &arrow_schema::Schema,
) -> Result<Vec<u8>> {
    data_instant_metadata_bytes(
        table,
        "COMPACT",
        partition_to_write_stats,
        None,
        schema,
        &HashMap::new(),
        true,
    )
}

fn data_instant_metadata_bytes(
    table: &crate::table::Table,
    operation: &str,
    partition_to_write_stats: HashMap<String, Vec<crate::metadata::commit::HoodieWriteStat>>,
    partition_to_replace_file_ids: Option<HashMap<String, Vec<String>>>,
    schema: &arrow_schema::Schema,
    extra_metadata: &HashMap<String, String>,
    compacted: bool,
) -> Result<Vec<u8>> {
    let schema_json =
        append::arrow_schema_to_avro_json(&append::strip_meta_fields_from_schema(schema))?;
    let mut extra_metadata = extra_metadata.clone();
    extra_metadata.insert("schema".to_string(), schema_json);
    let extra_metadata = Some(extra_metadata);
    let layout_two = append::is_layout_two(table);
    match partition_to_replace_file_ids {
        Some(partition_to_replace_file_ids) => {
            let metadata = crate::metadata::replace_commit::HoodieReplaceCommitMetadata {
                version: Some(1),
                operation_type: Some(operation.to_string()),
                partition_to_write_stats: Some(partition_to_write_stats),
                compacted: Some(compacted),
                extra_metadata,
                partition_to_replace_file_ids: Some(partition_to_replace_file_ids),
            };
            if layout_two {
                metadata.to_avro_bytes()
            } else {
                metadata.to_json_bytes()
            }
        }
        None => {
            let metadata = crate::metadata::commit::HoodieCommitMetadata {
                version: Some(1),
                operation_type: Some(operation.to_string()),
                partition_to_write_stats: Some(partition_to_write_stats),
                compacted: Some(compacted),
                extra_metadata,
                partition_to_replace_file_ids: None,
            };
            if layout_two {
                metadata.to_avro_bytes()
            } else {
                metadata.to_json_bytes()
            }
        }
    }
}

/// Complete a write whose data files are already on storage, in the order
/// crash consistency needs: metadata table updates first, then under the lock
/// the metadata table deltacommit, the completed data instant and post-commit
/// bookkeeping, then a reload of this handle's timeline. Finishing the data
/// timeline last lets readers fence metadata table contents by completed data
/// instants. The metadata table log writes are work and run unlocked; only
/// completion runs in the critical section.
///
/// A failure before the completed instant is stored deletes `written_paths`.
/// An errored PUT of the instant may still have stored it, so the files stay
/// and the next write's rollback removes them only if the instant is still
/// pending. From the stored instant on, bookkeeping and the reload are best
/// effort: a transient failure must not turn a committed write into an error
/// the caller would retry.
///
/// Returns the completed instant's path relative to the table base and its
/// completion time (timeline layout v2 only).
pub(crate) async fn complete_write(
    table: &mut crate::table::Table,
    instant: &str,
    action: Action,
    commit_bytes: Vec<u8>,
    schema: &arrow_schema::Schema,
    updates: MetadataTableUpdates,
    written_paths: &[String],
) -> Result<CompletedWrite> {
    complete_write_checked(
        table,
        instant,
        action,
        commit_bytes,
        schema,
        updates,
        written_paths,
        CompletionCheck::Write,
    )
    .await
}

/// What [`complete_updated_write`] checks under the lock before the
/// completed instant is stored.
#[derive(Clone)]
pub(crate) enum CompletionCheck<'a> {
    /// A write verb's instant: [`transaction::ensure_not_rolled_back`].
    Write,
    /// A staged commit's, whose markers are direct:
    /// [`transaction::ensure_committable`], then as for a write.
    Staged(transaction::StagedCommit<'a>),
    /// A table service's inflight instant of the given action:
    /// [`table_service::ensure_still_inflight`].
    TableService(Action),
}

/// [`complete_write`] with the completion `check` to run under the lock.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn complete_write_checked(
    table: &mut crate::table::Table,
    instant: &str,
    action: Action,
    commit_bytes: Vec<u8>,
    schema: &arrow_schema::Schema,
    updates: MetadataTableUpdates,
    written_paths: &[String],
    check: CompletionCheck<'_>,
) -> Result<CompletedWrite> {
    // The metadata table logs of an instant are named by the instant alone, so
    // a table service runner another one overtook would write over that
    // runner's: it is refused before it writes them, and they are stored only
    // where none is, for one overtaken after this check.
    let created_logs = std::sync::Mutex::new(Vec::new());
    let log_put = match &check {
        CompletionCheck::TableService(pending_action) => {
            table_service::ensure_still_inflight(
                table,
                instant,
                pending_action,
                written_paths,
                false,
            )
            .await?;
            metadata::LogPut::CreateOnly(&created_logs)
        }
        CompletionCheck::Write | CompletionCheck::Staged(_) => metadata::LogPut::Overwrite,
    };
    let updated = match update_metadata_table(table, instant, schema, updates, log_put).await {
        Ok(mut updated) => {
            updated.created_logs = created_logs
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            updated
        }
        Err(error) => {
            let created_logs = created_logs
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            discard_uncommitted(table, instant, written_paths, &created_logs).await;
            return Err(error);
        }
    };
    complete_updated_write(
        table,
        instant,
        action,
        commit_bytes,
        updated,
        written_paths,
        check,
    )
    .await
}

/// Remove what a write that failed before its completion lock stored: its data
/// files, and the metadata table logs a table service runner created, unless
/// another runner may hold them
/// ([`table_service::remove_refused_metadata_logs`]).
async fn discard_uncommitted(
    table: &crate::table::Table,
    instant: &str,
    written_paths: &[String],
    created_logs: &[metadata::CreatedLog],
) {
    let storage = table.file_system_view.storage.clone();
    for path in written_paths {
        let _ = storage.delete_file(path).await;
    }
    if let Err(cleanup) =
        table_service::remove_refused_metadata_logs(table, instant, created_logs).await
    {
        log::warn!(
            "the metadata table logs {instant} stored before it was refused were not \
             removed: {cleanup}"
        );
    }
}

/// The metadata table partitions a write has updated, for its delta commit.
pub(crate) struct UpdatedMetadataTable {
    stats: HashMap<String, Vec<crate::metadata::commit::HoodieWriteStat>>,
    index_definitions: Option<metadata::IndexDefinitionsUpdate>,
    codec: crate::hfile::CompressionCodec,
    fences_metadata_commit: bool,
    fenced_with_instant: bool,
    /// The logs a table service runner stored create-only, for it to remove
    /// those no delta commit takes if it is refused under the lock.
    created_logs: Vec<metadata::CreatedLog>,
}

/// The first half of [`complete_write`]: the metadata table partition
/// updates. A write may run them beside its data file puts once it knows what
/// it writes, since the metadata delta commit, completed only after both,
/// keeps them from every reader until then.
///
/// `log_put` is how the logs of every partition are stored, the record
/// index's included, which a clustering moves keys in.
pub(crate) async fn update_metadata_table(
    table: &crate::table::Table,
    instant: &str,
    schema: &arrow_schema::Schema,
    mut updates: MetadataTableUpdates,
    log_put: metadata::LogPut<'_>,
) -> Result<UpdatedMetadataTable> {
    let storage = table.file_system_view.storage.clone();
    // Resolved once so every metadata HFile of this write, compaction
    // included, uses one codec; validate_for_write rejected a bad value before
    // the write started.
    let codec = metadata::metadata_hfile_codec_for(table)?;
    let mut mdt_stats = HashMap::new();
    let mut index_definitions = None;
    // A write that added files to the table has a files partition update, so
    // its metadata delta commit is fenced while the partitions are updated,
    // unless it was fenced with the data instant.
    let fenced_with_instant = updates.metadata_commit_fenced && table.is_metadata_table_enabled();
    let fences_metadata_commit =
        table.is_metadata_table_enabled() && !fenced_with_instant && !updates.files.is_empty();
    if table.is_metadata_table_enabled() {
        // Each partition's update reads and writes only its own partition, so
        // the three run together.
        let record_index_entries = std::mem::take(&mut updates.record_index);
        let record_index_inserts = std::mem::take(&mut updates.record_index_inserts);
        let record_index_stats = updates.record_index_stats.take();
        let files = async {
            if updates.files.is_empty() {
                return Ok(None);
            }
            metadata::update_files_partition_entries(
                storage.as_ref(),
                instant,
                &updates.files,
                codec,
                log_put,
            )
            .await
            .map(Some)
        };
        let record_index = async {
            // An append built its record index while its data files were put.
            if let Some(stats) = record_index_stats {
                return Ok(stats);
            }
            if !crate::index::is_record_index_enabled(table)
                || (record_index_entries.is_empty() && record_index_inserts.is_empty())
            {
                return Ok(Vec::new());
            }
            metadata::update_record_index_with(
                storage.as_ref(),
                instant,
                record_index_entries,
                record_index_inserts,
                metadata::record_index_num_file_groups_for_write(table).await?,
                write_task_parallelism(table),
                codec,
                log_put,
            )
            .await
        };
        let column_stats = async {
            if !metadata::is_column_stats_enabled(table) || updates.column_stats.is_empty() {
                return Ok((HashMap::new(), None));
            }
            // Readers order metadata table logs by requested instant. An
            // instant requested earlier and pending in the listing these stats
            // are computed from may complete later with its records read before
            // these, so these widen the records before them instead.
            let tight = !table
                .timeline
                .listed
                .pending_writes
                .iter()
                .any(|pending| pending.as_str() < instant);
            metadata::update_column_stats_partitions(
                table,
                instant,
                &updates.column_stats,
                schema,
                &updates.replaced_paths,
                tight,
                codec,
                log_put,
            )
            .await
        };
        let fence_metadata_commit = async {
            if fences_metadata_commit {
                metadata::fence_metadata_commit(storage.as_ref(), instant).await?;
            }
            Ok::<_, CoreError>(())
        };
        // Every update is awaited before a failure is reported: a put that
        // is dropped while in flight can still land, after the rollback of
        // this write has listed what to remove.
        let (files, record_index, column_stats, fenced) =
            futures::join!(files, record_index, column_stats, fence_metadata_commit);
        let updated = (|| {
            fenced?;
            Ok::<_, CoreError>((files?, record_index?, column_stats?))
        })();
        let (files, record_index, (column_stats, column_stats_definitions)) = updated?;
        index_definitions = column_stats_definitions;
        if let Some(files) = files {
            mdt_stats.insert("files".to_string(), files);
        }
        if !record_index.is_empty() {
            mdt_stats.insert("record_index".to_string(), record_index);
        }
        mdt_stats.extend(column_stats);
    }
    Ok(UpdatedMetadataTable {
        stats: mdt_stats,
        index_definitions,
        codec,
        fences_metadata_commit,
        fenced_with_instant,
        created_logs: Vec::new(),
    })
}

/// The second half of [`complete_write`], after [`update_metadata_table`]:
/// the index definitions, then under the lock the metadata delta commit, the
/// completed data instant and post-commit bookkeeping, then a reload of this
/// handle's timeline. `check` says what is checked under the lock before
/// the completed instant is stored.
pub(crate) async fn complete_updated_write(
    table: &mut crate::table::Table,
    instant: &str,
    action: Action,
    commit_bytes: Vec<u8>,
    updated: UpdatedMetadataTable,
    written_paths: &[String],
    check: CompletionCheck<'_>,
) -> Result<CompletedWrite> {
    // The completion task outlives the borrow a staged commit holds, so it
    // carries only the table service's action.
    let (staged, table_service_action) = match check {
        CompletionCheck::Staged(staged) => (Some(staged), None),
        CompletionCheck::TableService(pending_action) => (None, Some(pending_action)),
        CompletionCheck::Write => (None, None),
    };
    let storage = table.file_system_view.storage.clone();
    let UpdatedMetadataTable {
        stats: mdt_stats,
        index_definitions,
        codec,
        fences_metadata_commit,
        fenced_with_instant,
        created_logs,
    } = updated;
    if let Some(index_definitions) = index_definitions
        && let Err(error) = index_definitions.put(storage.as_ref()).await
    {
        discard_uncommitted(table, instant, written_paths, &created_logs).await;
        return Err(error);
    }
    // A write whose heartbeat expired may be rolled back by another writer
    // already, so it must not complete. A table service's check under the lock
    // covers it, and removes what the service wrote.
    if table_service_action.is_none() {
        table.heartbeats.ensure_not_expired(instant)?;
    }
    let lock = lock::lock_provider_for(table);
    let critical_section = match lock.lock().await {
        Ok(lease) => lease,
        Err(error) => {
            if table_service_action.is_some() {
                discard_uncommitted(table, instant, written_paths, &created_logs).await;
            }
            return Err(error);
        }
    };
    let is_staged = staged.is_some();
    let is_table_service = table_service_action.is_some();
    let is_clustering = table_service_action == Some(Action::Clustering);
    if let Some(staged) = staged {
        transaction::ensure_committable(table, instant, staged).await?;
    } else if table_service_action.is_none() {
        transaction::ensure_written_groups_not_clustering(
            table,
            instant,
            &action,
            &commit_bytes,
            written_paths,
        )
        .await?;
    }
    // Before the metadata delta commit, which a refused table service must not
    // complete under an instant another runner may be completing.
    if let Some(pending_action) = &table_service_action {
        if let Err(error) = table_service::ensure_still_inflight(
            table,
            instant,
            pending_action,
            written_paths,
            true,
        )
        .await
        {
            // Completed by another runner: the logs this one stored that its
            // delta commit does not take go too.
            if let Err(cleanup) =
                metadata::remove_uncommitted_created_logs(storage.as_ref(), instant, &created_logs)
                    .await
            {
                log::warn!(
                    "the metadata table logs {instant} stored before it was refused were not \
                     removed: {cleanup}"
                );
            }
            return Err(error);
        }
        // A runner this one overtook may have stored a file of the instant
        // after this one's claim rolled its earlier ones back; the commits
        // below would hand it to readers. Under the lock, so no refused
        // runner's cleanup runs meanwhile.
        let removed = async {
            let clustered = if is_clustering {
                let metadata =
                    crate::metadata::replace_commit::HoodieReplaceCommitMetadata::from_avro_bytes(
                        &commit_bytes,
                    )?;
                transaction::ensure_clustered_schema_unchanged(table, instant, &metadata).await?;
                Some(metadata)
            } else {
                None
            };
            if table.is_metadata_table_enabled() {
                let named: std::collections::HashSet<String> = mdt_stats
                    .values()
                    .flatten()
                    .filter_map(|stat| stat.path.clone())
                    .collect();
                rollback::remove_unnamed_metadata_logs(storage.as_ref(), instant, &named).await?;
            }
            if let Some(metadata) = clustered {
                // Every planned group is replaced, so these are all the
                // partitions any run of the plan writes. Layout 2 only.
                let partitions: Vec<String> = metadata
                    .partition_to_replace_file_ids
                    .unwrap_or_default()
                    .into_keys()
                    .collect();
                rollback::remove_unnamed_base_files(
                    storage.as_ref(),
                    instant,
                    written_paths,
                    &partitions,
                )
                .await?;
            }
            Ok::<_, CoreError>(())
        };
        if let Err(error) = removed.await {
            // As on a refusal: what this attempt wrote goes, and the
            // stopped heartbeat lets the next run roll the instant back
            // from its markers at once.
            table.stop_holding(instant).await;
            for path in written_paths {
                let _ = storage.delete_file(path).await;
            }
            return Err(error);
        }
    }
    let timezone = metadata::timeline_timezone(&table.hudi_configs);
    let timeline_dir = append::timeline_dir(table);
    let commit_bytes = bytes::Bytes::from(commit_bytes);
    let completed_writes = lock::completed_write_count(table);
    // A clustering this process completes retires file groups a write that
    // listed before may be writing; the write's completion re-checks them
    // when this count moved since it listed. The move as the run started
    // already covers this; this one is kept as a second guard.
    let clustering_runs = is_clustering.then(|| lock::scheduled_clustering_count(table));
    // Keep the heartbeat running in the client if the caller stops waiting once
    // completion starts, so one spawned task holds the table lock across the
    // metadata delta commit, rollback check, and data commit put.
    table.heartbeats.mark_completing(instant);
    let task_table = table.clone();
    let task_storage = storage.clone();
    // Read here: a dropped caller ends the scope while the task runs on.
    let owner = table.current_write_scope();
    let instant_owned = instant.to_string();
    let written_paths_owned = written_paths.to_vec();
    let commit_bytes_for_put = commit_bytes.clone();
    let completion_task = tokio::spawn(async move {
        let result = async {
            let metadata_commit = if fences_metadata_commit || fenced_with_instant {
                metadata::complete_metadata_commit(
                    task_storage.as_ref(),
                    &instant_owned,
                    mdt_stats,
                    &timezone,
                )
                .await
            } else if task_table.is_metadata_table_enabled() {
                metadata::write_metadata_commit(
                    task_storage.as_ref(),
                    &instant_owned,
                    mdt_stats,
                    &timezone,
                )
                .await
            } else {
                Ok(())
            };
            if let Err(error) = metadata_commit {
                for path in &written_paths_owned {
                    let _ = task_storage.delete_file(path).await;
                }
                return Err(error);
            }
            let completion = if append::is_layout_two(&task_table) {
                Some(append::generate_instant_time(&timezone).await)
            } else {
                None
            };
            // A table service was checked under this lock before the metadata
            // delta commit.
            if !is_table_service {
                transaction::ensure_not_rolled_back(
                    &task_table,
                    &instant_owned,
                    &action,
                    &written_paths_owned,
                )
                .await?;
            }
            let completed =
                Instant::new_completed(instant_owned.clone(), action, completion.clone())?;
            let commit_relative_path = completed.relative_path_with_base(&timeline_dir)?;
            // Counted before the put, which can land and still report a failure, and
            // again after it, so a write that read the count while the put was under
            // way, and may have listed without this commit, finds it moved on.
            let completed_before =
                completed_writes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(runs) = &clustering_runs {
                runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            let put = task_storage
                .put_file_if_absent(&commit_relative_path, commit_bytes_for_put)
                .await;
            completed_writes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(runs) = &clustering_runs {
                runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            put?;
            Ok((completed, completed_before))
        }
        .await;
        match result {
            Ok((completed, completed_before)) => {
                let heartbeats = task_table.heartbeats.clone();
                let stop_heartbeat = tokio::spawn(async move {
                    heartbeats.stop(&instant_owned).await;
                });
                Ok((
                    completed,
                    completed_before,
                    critical_section,
                    stop_heartbeat,
                ))
            }
            Err(error) => {
                // A staged commit stays open for recommit when a step fails,
                // so keep its heartbeat running even if the caller stopped waiting.
                // A table service another runner claimed since keeps that
                // runner's.
                if is_table_service {
                    let heartbeats = &task_table.heartbeats;
                    heartbeats
                        .stop_if_unexpired(&instant_owned, owner.as_ref())
                        .await;
                } else if !is_staged {
                    task_table.heartbeats.stop(&instant_owned).await;
                }
                Err(error)
            }
        }
    });
    let (completed, completed_before, critical_section, stop_heartbeat) =
        completion_task
            .await
            .map_err(|e| CoreError::Write(format!("commit task failed: {e}")))??;
    let completion = completed.completion_time.clone();
    // The commit is durable, so nothing from here on fails the write. The
    // next plan reads this commit for the table schema.
    if let Err(error) = table
        .timeline
        .keep_written_instant_file(&completed, commit_bytes)
    {
        log::warn!("keeping the commit file of {instant} failed: {error}");
    }
    // A compaction completes as a `commit` on a merge-on-read table, and may
    // have run beside this process's writes, so what its handle listed when
    // it started does not tell whether archival or metadata compaction is due.
    // Nor does a write's listing once another handle, such as a compaction
    // running beside the write, has completed an instant after it.
    let listed_at_start = !(completed.action == Action::Commit && table.is_mor())
        && table.completed_writes_before_listing == Some(completed_before);
    // Bookkeeping retries on the next write. The write's markers, which
    // nothing below reads, are deleted meanwhile, and so is the heartbeat: it
    // was spawned once the commit was durable, and keeps running even if the
    // caller stops waiting.
    let bookkeeping = async {
        if let Err(error) =
            post_complete_bookkeeping(table, storage.as_ref(), listed_at_start).await
        {
            log::warn!("post-commit bookkeeping for {instant} failed: {error}");
        }
        // Under the lock: a compaction instant minted here sorts above every
        // metadata log block this process wrote so far and below every one it
        // writes later.
        if !(listed_at_start && metadata_compaction::metadata_compaction_not_due(table))
            && let Err(error) =
                metadata_compaction::compact_metadata_table_if_needed(table, codec).await
        {
            log::warn!("metadata table compaction after {instant} failed: {error}");
        }
        drop(critical_section);

        let _ = table.timeline.reload_completed_commits().await;
    };
    let delete_markers = async {
        if let Some(staged) = staged {
            markers::delete_markers(storage.as_ref(), instant, staged.marker_files).await;
        } else if is_clustering {
            // Each attempt at a clustering has a markers file of its own.
            markers::delete_marker_dir(storage.as_ref(), instant).await;
        } else {
            markers::delete_written_markers(storage.as_ref(), instant).await;
        }
    };
    let stop_heartbeat = async {
        let _ = stop_heartbeat.await;
    };
    futures::join!(delete_markers, stop_heartbeat, bookkeeping);
    table.clear_read_caches();
    Ok(CompletedWrite {
        completion_time: completion,
    })
}

/// Result of a write on [`Table`](crate::table::Table), shared by every write verb.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct WriteResult {
    /// Requested time of the completed commit's instant, or `None` when the
    /// write matched nothing and made no commit.
    pub requested_time: Option<String>,
    /// Completion time of the instant on timeline layout v2, which is what an
    /// incremental read's start bound is compared against on that layout.
    /// `None` on layout v1 and when no commit was written.
    pub completion_time: Option<String>,
    /// Rows in the data files this write produced: every row of each base
    /// file it wrote, or each row appended to a merge-on-read log (deletes
    /// append none).
    pub num_writes: usize,
    /// Number of input keys that replaced existing rows.
    pub num_updates: usize,
    /// Number of input keys not previously present. An append looks up no
    /// keys and counts every row.
    pub num_inserts: usize,
    /// Rows removed by this write. Delete operations count the rows they
    /// remove: copy-on-write rewrites its file groups and counts the removed
    /// rows, plus any incoming `_hoodie_is_deleted` marker that evicts a stored
    /// row; merge-on-read writes one tombstone per record key the index locates
    /// and counts those keys, so the count matches the rows a later scan removes
    /// while the index is accurate. A filter or key list matching no row makes
    /// no commit and reports zero. Upserts count `_hoodie_is_deleted` markers
    /// that remove existing rows on both table types; markers for missing keys
    /// or rows that lose event-time ordering are not counted.
    pub num_deletes: usize,
}

/// What [`complete_write`] stored on the timeline.
pub(crate) struct CompletedWrite {
    /// Completion time of the instant on timeline layout v2; `None` on v1,
    /// which records none.
    pub completion_time: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::WriteConflictReason;

    #[test]
    fn test_delete_record_list_matches_generic_avro_encoding() -> Result<()> {
        let key = |key: &str, path: &str| (key.to_string(), path.to_string());
        let cases = [
            vec![],
            vec![key("k", "")],
            vec![
                key("id-1", "city=sf"),
                key("wr_order_number:7,wr_item_sk:9", ""),
                key(&"k".repeat(300), "p=\u{e9}t\u{e9}"),
            ],
        ];
        for keys in &cases {
            for ordering_val in [0, 1, -1, 1_780_000_000_000, i64::MIN, i64::MAX] {
                assert_eq!(
                    encode_delete_record_list(keys, ordering_val),
                    encode_delete_record_list_generic(keys, ordering_val)?,
                    "{} keys, ordering value {ordering_val}",
                    keys.len()
                );
            }
        }
        Ok(())
    }

    /// The post-fence check of a write at `T`: an instant of another action
    /// at `T`, a compaction included, and any instant completed at `T` are
    /// another writer's. With one at `T`, the heartbeat is shared whichever
    /// conflict is reported, as when an earlier pending write is reported.
    #[tokio::test]
    async fn test_find_other_writer_at_the_same_instant_time() {
        use crate::config::table::TableTypeValue::{CopyOnWrite, MergeOnRead};
        const T: &str = "20260101000000500";
        const EARLIER: &str = "20260101000000100";
        let earlier = [
            "20260101000000100.commit.requested",
            "20260101000000100.inflight",
        ];
        let cases: [(&[&str], _, Option<&str>, bool); 6] = [
            (&[], CopyOnWrite, None, false),
            (&earlier, CopyOnWrite, Some(EARLIER), false),
            (
                &[
                    earlier[0],
                    earlier[1],
                    "20260101000000500.replacecommit.requested",
                ],
                CopyOnWrite,
                Some(EARLIER),
                true,
            ),
            (
                &["20260101000000500.replacecommit.requested"],
                CopyOnWrite,
                Some("replacecommit"),
                true,
            ),
            (
                &["20260101000000500.compaction.requested"],
                MergeOnRead,
                Some("compaction"),
                true,
            ),
            (
                &["20260101000000500_20260101000000600.commit"],
                MergeOnRead,
                Some("completed"),
                true,
            ),
        ];
        for (others, table_type, conflict, same_instant_time) in cases {
            let case = format!("{others:?} on {table_type:?}");
            let dir = tempfile::tempdir().unwrap();
            let table = crate::table::Table::create(dir.path().to_str().unwrap())
                .with_table_name("t")
                .with_table_type(table_type.clone())
                .with_record_key_fields(["id"])
                .with_metadata_table_enabled(false)
                .create()
                .await
                .unwrap();
            let action = if table_type == MergeOnRead {
                Action::DeltaCommit
            } else {
                Action::Commit
            };
            let fence = WriteFence::new(&table, false).unwrap();
            let own = match action {
                Action::Commit => [format!("{T}.commit.requested"), format!("{T}.inflight")],
                _ => [
                    format!("{T}.deltacommit.requested"),
                    format!("{T}.deltacommit.inflight"),
                ],
            };
            let timeline = dir.path().join(".hoodie/timeline");
            for name in own.iter().map(String::as_str).chain(others.iter().copied()) {
                std::fs::write(timeline.join(name), b"").unwrap();
            }
            let found = fence.find_other_writer(T, &action).await.unwrap();
            match conflict {
                None => assert!(found.is_none(), "{case}"),
                Some(expected) => {
                    let found = found.unwrap_or_else(|| panic!("{case}: no conflict found"));
                    assert!(
                        found.description.contains(expected),
                        "{case}: {}",
                        found.description
                    );
                    assert_eq!(found.same_instant_time, same_instant_time, "{case}");
                }
            }
        }
    }

    /// A metadata table fencing file another writer stored first is reported,
    /// so the write knows it lost its instant time, even when its inflight put
    /// failed too.
    #[tokio::test]
    async fn test_store_fencing_files_reports_a_lost_metadata_fencing_file() {
        use crate::storage::error::StorageError;
        use crate::storage::fault::{FaultyPutStore, PutFault};
        let dir = tempfile::tempdir().unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let local = Storage::new_with_base_url(base_url.clone()).unwrap();
        let store = FaultyPutStore::new(local.object_store.clone(), PutFault::NotLanded, |path| {
            path.as_ref().ends_with(".inflight")
        });
        let storage = Storage::new_with_object_store(base_url, store, local.hudi_configs.clone());
        let failure = store_fencing_files(
            &storage,
            ".hoodie/timeline",
            "20260101000000000",
            Action::Commit,
            Vec::new(),
            Vec::new(),
            async {
                Err(CoreError::Storage(StorageError::AlreadyExists(
                    "metadata requested file".to_string(),
                    "stored by another writer".into(),
                )))
            },
        )
        .await
        .err()
        .unwrap();
        assert!(
            matches!(
                failure.error,
                CoreError::Storage(StorageError::AlreadyExists(..))
            ),
            "{}",
            failure.error
        );
        assert!(failure.requested_stored);
    }

    /// Two writers fencing the same instant: the second must get a conflict,
    /// not silently share the instant.
    #[tokio::test]
    async fn test_fence_timeline_instant_conflicts_on_same_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();

        fence_timeline_instant(
            &storage,
            ".hoodie/timeline",
            "20260101000000000",
            Action::Commit,
            Vec::new(),
            Vec::new(),
        )
        .await
        .unwrap();

        let err = fence_timeline_instant(
            &storage,
            ".hoodie/timeline",
            "20260101000000000",
            Action::Commit,
            Vec::new(),
            Vec::new(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message }
                if message.contains("already exists")),
            "expected instant conflict, got: {err}"
        );
    }

    #[test]
    fn test_instant_conflict_keeps_other_storage_errors() {
        let err = instant_conflict(StorageError::AlreadyExists("p".to_string(), "e".into()));
        assert!(
            matches!(&err, CoreError::WriteConflict { reason: WriteConflictReason::InstantLost, message }
                if message.starts_with("'p' already exists")),
            "{err:?}"
        );
        let err = instant_conflict(StorageError::InvalidPath("p".to_string()));
        assert!(
            matches!(&err, CoreError::Storage(StorageError::InvalidPath(p)) if p == "p"),
            "{err:?}"
        );
    }

    /// Non-zero ordering values take the LongWrapper union branch; zero takes
    /// IntWrapper (Java DEFAULT_ORDERING_VALUE). Both must produce parseable
    /// delete blocks.
    #[test]
    fn test_build_delete_log_block_both_ordering_branches() {
        for ordering in [0i64, 42i64] {
            let block = build_delete_log_block(
                "20260101000000000",
                &[("k1".to_string(), "p".to_string())],
                ordering,
            )
            .unwrap();
            assert!(!block.is_empty());
            assert_eq!(&block[..6], b"#HUDI#");
        }
    }

    /// Bare-path partition metadata: empty partition is a no-op; a real
    /// partition writes the metafile once and never rewrites it.
    #[tokio::test]
    async fn test_ensure_partition_metadata_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        ensure_partition_metadata(&storage, "", "20260101000000000")
            .await
            .unwrap();
        ensure_partition_metadata(&storage, "city=sf", "20260101000000000")
            .await
            .unwrap();
        let meta = dir.path().join("city=sf/.hoodie_partition_metadata");
        let first = std::fs::read_to_string(&meta).unwrap();
        assert!(first.contains("commitTime=20260101000000000"));
        assert!(first.contains("partitionDepth=1"));
        ensure_partition_metadata(&storage, "city=sf", "20270101000000000")
            .await
            .unwrap();
        assert_eq!(std::fs::read_to_string(&meta).unwrap(), first);
    }

    #[tokio::test]
    async fn test_ensure_partition_metadata_bulk_creates_each_partition() {
        let dir = tempfile::tempdir().unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        // Empty path and a duplicate are skipped; the rest each get metadata.
        ensure_partition_metadata_bulk(
            &storage,
            ["city=sf", "", "city=nyc", "city=sf"],
            "20260101000000000",
            4,
        )
        .await
        .unwrap();
        for partition in ["city=sf", "city=nyc"] {
            let meta = dir
                .path()
                .join(partition)
                .join(".hoodie_partition_metadata");
            let body = std::fs::read_to_string(&meta).unwrap();
            assert!(body.contains("commitTime=20260101000000000"), "{partition}");
        }
        assert!(!dir.path().join(".hoodie_partition_metadata").exists());
    }

    /// Inflight commit metadata bytes: Avro OCF for layout v2, JSON for v1.
    #[test]
    fn test_inflight_commit_metadata_bytes_both_layouts() {
        let avro = inflight_commit_metadata_bytes("UPSERT", true).unwrap();
        assert_eq!(&avro[..4], b"Obj\x01");
        let json = inflight_commit_metadata_bytes("UPSERT", false).unwrap();
        assert!(std::str::from_utf8(&json).unwrap().contains("UPSERT"));
    }

    fn list_of(name: &str, item: arrow_schema::DataType) -> arrow_schema::DataType {
        arrow_schema::DataType::List(std::sync::Arc::new(arrow_schema::Field::new(
            name, item, true,
        )))
    }

    #[test]
    fn test_normalize_write_batch_renames_items_and_widens_lists_at_any_depth() {
        use arrow_schema::{DataType, Field, Fields, Schema};
        let item = std::sync::Arc::new(Field::new("item", DataType::Float32, true));
        let element = list_of("element", DataType::Float32);
        let in_struct =
            |vec: DataType| DataType::Struct(Fields::from(vec![Field::new("vec", vec, true)]));
        let cases = [
            (DataType::FixedSizeList(item.clone(), 2), element.clone()),
            (list_of("item", DataType::Float32), element.clone()),
            (DataType::LargeList(item.clone()), element.clone()),
            (
                list_of("item", DataType::FixedSizeList(item.clone(), 2)),
                list_of("element", element.clone()),
            ),
            (
                in_struct(DataType::FixedSizeList(item, 2)),
                in_struct(element.clone()),
            ),
            (DataType::Int64, DataType::Int64),
            (element.clone(), element),
        ];
        let schema = Schema::new(
            cases
                .iter()
                .enumerate()
                .map(|(index, (input, _))| Field::new(format!("c{index}"), input.clone(), true))
                .collect::<Vec<_>>(),
        );
        let batch = arrow_array::RecordBatch::new_empty(std::sync::Arc::new(schema));
        let normalized = normalize_write_batch(&batch, 9).unwrap().schema();
        for ((_, expected), field) in cases.iter().zip(normalized.fields()) {
            assert_eq!(field.data_type(), expected, "{}", field.name());
        }
    }

    #[test]
    fn test_normalize_write_batch_casts_list_columns_and_keeps_the_rest() {
        use arrow_array::{Array, ArrayRef, FixedSizeListArray, Float32Array, Int64Array};
        use arrow_schema::{DataType, Field, Schema};
        let item = std::sync::Arc::new(Field::new("item", DataType::Float32, true));
        let embedding = FixedSizeListArray::new(
            item.clone(),
            2,
            std::sync::Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0, 4.0])),
            Some(vec![true, false].into()),
        );
        let field_metadata = HashMap::from([("k".to_string(), "v".to_string())]);
        let schema = std::sync::Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("embedding", DataType::FixedSizeList(item, 2), true)
                .with_metadata(field_metadata.clone()),
        ]));
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![
                std::sync::Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                std::sync::Arc::new(embedding),
            ],
        )
        .unwrap();

        let normalized = normalize_write_batch(&batch, 9).unwrap();
        let field = normalized.schema().field(1).clone();
        assert_eq!(field.data_type(), &list_of("element", DataType::Float32));
        assert_eq!(field.metadata(), &field_metadata);
        assert_eq!(normalized.schema().field(0), batch.schema().field(0));
        let list = normalized
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::ListArray>()
            .unwrap();
        assert!(list.is_null(1));
        let first = list.value(0);
        let first = first.as_any().downcast_ref::<Float32Array>().unwrap();
        assert_eq!(first.values(), &[1.0, 2.0]);

        // A batch without lists, or already normalized, comes back unchanged.
        assert_eq!(normalize_write_batch(&normalized, 9).unwrap(), normalized);
        let ids = batch.project(&[0]).unwrap();
        assert_eq!(normalize_write_batch(&ids, 9).unwrap(), ids);
    }

    #[test]
    fn test_normalize_write_batch_canonicalizes_view_and_large_string_binary_types() {
        use arrow_array::{
            Array, BinaryArray, BinaryViewArray, LargeBinaryArray, LargeStringArray, RecordBatch,
        };
        use arrow_schema::{DataType, Field, Schema};
        use std::sync::Arc;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8View, false),
            Field::new("large_string", DataType::LargeUtf8, false),
            Field::new("binary_view", DataType::BinaryView, false),
            Field::new("large_binary", DataType::LargeBinary, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::StringViewArray::from(vec!["key"])),
                Arc::new(LargeStringArray::from(vec!["text"])),
                Arc::new(BinaryViewArray::from(vec![b"view".as_slice()])),
                Arc::new(LargeBinaryArray::from(vec![b"large".as_slice()])),
            ],
        )
        .unwrap();

        let normalized = normalize_write_batch(&batch, 9).unwrap();
        assert_eq!(normalized.schema().field(0).data_type(), &DataType::Utf8);
        assert_eq!(normalized.schema().field(1).data_type(), &DataType::Utf8);
        assert_eq!(normalized.schema().field(2).data_type(), &DataType::Binary);
        assert_eq!(normalized.schema().field(3).data_type(), &DataType::Binary);
        assert_eq!(
            normalized
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
                .value(0),
            "key"
        );
        assert_eq!(
            normalized
                .column(2)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .unwrap()
                .value(0),
            b"view"
        );
    }

    /// CPU-bound tasks run on the runtime's workers, not the awaiting thread,
    /// and results keep input order with errors in place.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_run_write_tasks_runs_on_workers_in_input_order() {
        let caller = std::thread::current().id();
        let tasks: Vec<futures::future::BoxFuture<'static, Result<std::thread::ThreadId>>> = (0
            ..8u64)
            .map(|i| {
                let task: futures::future::BoxFuture<'static, _> = Box::pin(async move {
                    // Later tasks finish first, so completion order differs from input order.
                    let spin = std::time::Duration::from_millis(5 * (8 - i));
                    let start = std::time::Instant::now();
                    while start.elapsed() < spin {
                        std::hint::spin_loop();
                    }
                    if i == 3 {
                        Err(CoreError::Write("task 3".to_string()))
                    } else {
                        Ok(std::thread::current().id())
                    }
                });
                task
            })
            .collect();

        let results = run_write_tasks(tasks, 4).await;

        assert_eq!(results.len(), 8);
        let mut threads = std::collections::HashSet::new();
        for (i, result) in results.into_iter().enumerate() {
            match result {
                Err(CoreError::Write(msg)) if i == 3 => assert_eq!(msg, "task 3"),
                Ok(thread) if i != 3 => {
                    assert_ne!(thread, caller, "task {i} ran on the awaiting thread");
                    threads.insert(thread);
                }
                other => panic!("unexpected result for task {i}: {other:?}"),
            }
        }
        assert!(
            threads.len() > 1,
            "tasks ran on {} thread(s)",
            threads.len()
        );
    }

    /// A panicking task surfaces as a write error; its siblings still complete.
    #[tokio::test]
    async fn test_run_write_tasks_maps_panic_to_write_error() {
        let tasks: Vec<futures::future::BoxFuture<'static, Result<usize>>> = vec![
            Box::pin(async { Ok(0) }),
            Box::pin(async { panic!("boom") }),
            Box::pin(async { Ok(2) }),
        ];

        let results = run_write_tasks(tasks, 2).await;

        assert!(matches!(results[0], Ok(0)));
        assert!(
            matches!(&results[1], Err(CoreError::Write(msg)) if msg.contains("panicked")),
            "{:?}",
            results[1]
        );
        assert!(matches!(results[2], Ok(2)));
    }

    /// Dropping the write future aborts the tasks it spawned.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_run_write_tasks_aborts_spawned_tasks_on_drop() {
        use futures::FutureExt;
        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();
        let task: futures::future::BoxFuture<'static, Result<()>> = Box::pin(async move {
            let _tx = tx;
            std::future::pending::<()>().await;
            Ok(())
        });

        assert!(run_write_tasks(vec![task], 1).now_or_never().is_none());

        for _ in 0..500 {
            if matches!(
                rx.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Closed)
            ) {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        panic!("spawned write task kept running after the write was dropped");
    }
}
