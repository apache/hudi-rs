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
//! Commits of files staged with the write handles, for a caller that owns the
//! instant: start, commit, recommit after a restart, and roll back. See
//! `docs/writer-spec.md`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};

use super::append::{generate_instant_time, is_layout_two, timeline_dir};
use super::markers;
use super::rollback::{PendingInstant, timeline_listing};
use super::{
    MetadataTableUpdates, WriteResult, WriteStatus, commit_metadata_bytes_with_extra,
    complete_updated_write, ensure_partition_metadata, inflight_commit_metadata_bytes,
    stats_by_partition, table_version, update_metadata_table, write_task_parallelism,
};
use crate::Result;
use crate::error::CoreError;
use crate::file_group::FileGroup;
use crate::file_group::base_file::BaseFile;
use crate::file_group::builder::replaced_file_groups_from_replace_commit;
use crate::metadata::commit::{HoodieCommitMetadata, HoodieWriteStat};
use crate::storage::Storage;
use crate::storage::file_metadata::FileMetadata;
use crate::table::Table;
use crate::timeline::instant::{Action, Instant, State};

use super::WriteOperationType;

/// Options for [`Table::commit`](crate::table::Table::commit) and
/// [`Table::recommit`](crate::table::Table::recommit).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CommitOptions {
    /// Entries for the commit metadata's `extraMetadata`, such as an engine's
    /// checkpoint. The commit's `schema` entry is always the schema passed to
    /// the commit, as Java's `CommitUtils#buildMetadata` sets it last.
    pub extra_metadata: HashMap<String, String>,
}

impl CommitOptions {
    /// Options with no extra metadata.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add one `extraMetadata` entry.
    pub fn with_extra_metadata(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_metadata.insert(key.into(), value.into());
        self
    }
}

/// Refused before any side effect: the commit derives no record keys or
/// column ranges, so a table whose metadata table indexes them would go stale.
fn ensure_supported(table: &Table) -> Result<()> {
    if table_version(table) < 8 || table.is_mor() {
        return Err(CoreError::Unsupported(
            "staged commits support COPY_ON_WRITE tables at version 8 or 9".into(),
        ));
    }
    if table.is_metadata_table_enabled() {
        let indexes = [
            (crate::index::is_record_index_enabled(table), "record_index"),
            (
                super::metadata::is_column_stats_enabled(table),
                "column_stats",
            ),
            (
                super::metadata::is_partition_stats_enabled(table),
                "partition_stats",
            ),
        ];
        if let Some((_, name)) = indexes.iter().find(|(enabled, _)| *enabled) {
            return Err(CoreError::Unsupported(format!(
                "staged commits do not update the metadata table's '{name}' partition"
            )));
        }
    }
    Ok(())
}

/// Java `BaseHoodieWriteClient#startCommit` without its eager rollback: the
/// caller may keep earlier instants open and complete them later.
pub(crate) async fn start_commit(table: &Table, operation: WriteOperationType) -> Result<String> {
    ensure_supported(table)?;
    if operation.is_replace() {
        return Err(CoreError::Unsupported(format!(
            "staged commits do not support the {} operation",
            operation.as_ref()
        )));
    }
    let storage = table.file_system_view.storage.clone();
    let lock = super::lock::lock_provider_for(table);
    let _locked = lock.lock().await?;
    let instant = generate_instant_time().await;
    let timeline = timeline_dir(table);
    let requested = format!("{timeline}/{instant}.{}.requested", Action::Commit.as_ref());
    let inflight = format!("{timeline}/{instant}.inflight");
    storage.put_file_if_absent(&requested, Vec::new()).await?;
    // The commit reads the operation back from here, so a recommit after a
    // restart needs only the instant.
    let inflight_bytes = inflight_commit_metadata_bytes(operation.as_ref(), is_layout_two(table))?;
    if let Err(error) = storage.put_file_if_absent(&inflight, inflight_bytes).await {
        // A requested-only instant is not listed as pending, yet holds back
        // archival until a write verb rolls it back.
        let _ = storage.delete_file(&inflight).await;
        let _ = storage.delete_file(&requested).await;
        return Err(error.into());
    }
    Ok(instant)
}

/// The state of a commit instant on the active timeline.
enum CommitState {
    Inflight,
    /// Completed, with its completion time on timeline layout 2.
    Completed(Option<String>),
    Other,
}

async fn timeline_files(table: &Table) -> Result<Vec<FileMetadata>> {
    let storage = &table.file_system_view.storage;
    Ok(storage.list_files(Some(&timeline_dir(table))).await?)
}

fn is_inflight_commit(pending: &PendingInstant) -> bool {
    pending.action == Action::Commit.as_ref()
        && pending
            .fencing_files
            .iter()
            .any(|name| name.ends_with(".inflight"))
}

fn commit_state(files: &[FileMetadata], instant: &str) -> CommitState {
    for file in files {
        if let Ok(parsed) = file.name.parse::<Instant>()
            && parsed.requested_time == instant
            && parsed.action == Action::Commit
            && parsed.state == State::Completed
        {
            return CommitState::Completed(parsed.completion_time);
        }
    }
    if timeline_listing(files)
        .pending
        .iter()
        .any(|pending| pending.timestamp == instant && is_inflight_commit(pending))
    {
        CommitState::Inflight
    } else {
        CommitState::Other
    }
}

fn ensure_inflight(state: &CommitState, instant: &str) -> Result<()> {
    match state {
        CommitState::Inflight => Ok(()),
        CommitState::Completed(_) => Err(CoreError::Write(format!(
            "cannot commit {instant}: it is already completed"
        ))),
        CommitState::Other => Err(CoreError::Write(format!(
            "cannot commit {instant}: it is not an inflight commit"
        ))),
    }
}

/// Refuse to commit `instant` when a pending rollback targets it: a rollback
/// that failed partway may have deleted its files already, so the instant can
/// never commit.
async fn ensure_not_rolling_back(
    table: &Table,
    files: &[FileMetadata],
    instant: &str,
) -> Result<()> {
    if super::rollback::pending_rollback_targets(table, timeline_listing(files))
        .await?
        .contains(instant)
    {
        return Err(CoreError::Write(format!(
            "cannot commit {instant}: a pending rollback targets it; complete it with rollback"
        )));
    }
    Ok(())
}

/// The schema to commit `instant` with: `schema`, with every column the
/// table's latest schema declares nullable kept nullable, as `append` widens
/// its batches, since older files may hold nulls there. Refused when the
/// table's files cannot be read as `schema`: readers read every file as the
/// latest committed schema, so each of its columns must still be in `schema`,
/// with the same type, an Avro promotion, or a struct or list whose children
/// are, and a new column must be nullable. When that commit was requested
/// after `instant`, readers read this instant's files as its schema too, so
/// every column of `schema` must also be one of its columns, and read as it.
/// This is stricter than Java's default `HoodieTable#validateSchema`, which
/// refuses only a dropped column; with `hoodie.avro.schema.validate` it also
/// checks types.
async fn evolved_schema(
    table: &Table,
    timeline: &[FileMetadata],
    instant: &str,
    schema: &arrow_schema::Schema,
) -> Result<arrow_schema::Schema> {
    let Some((latest, table_schema)) = latest_committed_schema(table, timeline).await? else {
        return Ok(schema.clone());
    };
    let table_schema = super::append::strip_meta_fields_from_schema(&table_schema);
    // Compared as the commit records it, so representation details the Avro
    // schema does not keep (child field names, string encodings) do not count.
    let recorded = crate::schema::resolver::avro_json_to_arrow_schema(
        &super::append::arrow_schema_to_avro_json(&super::append::strip_meta_fields_from_schema(
            schema,
        ))?,
    )?;
    let refuse = |reason: String| {
        CoreError::Schema(format!(
            "cannot commit {instant}: the table's files cannot be read as its schema: {reason}"
        ))
    };
    for field in table_schema.fields() {
        let Some(index) = crate::schema::batch_evolution::index_of_ci(&recorded, field.name())?
        else {
            return Err(refuse(format!("it drops column '{}'", field.name())));
        };
        let to = recorded.field(index).data_type();
        if !evolves_to(field.data_type(), to) {
            return Err(refuse(format!(
                "column '{}' changes from {} to {to}",
                field.name(),
                field.data_type()
            )));
        }
    }
    for field in recorded.fields() {
        if !field.is_nullable()
            && crate::schema::batch_evolution::index_of_ci(&table_schema, field.name())?.is_none()
        {
            return Err(refuse(format!(
                "new column '{}' is not nullable",
                field.name()
            )));
        }
    }
    // Readers resolve the schema of the commit requested last, so when that
    // commit was requested after `instant`, this instant's files are read as
    // its schema, which `schema` then may not evolve or make nullable.
    if latest.requested_time.as_str() > instant {
        for field in recorded.fields() {
            let same = crate::schema::batch_evolution::index_of_ci(&table_schema, field.name())?
                .is_some_and(|index| {
                    let table_field = table_schema.field(index);
                    evolves_to(field.data_type(), table_field.data_type())
                        && !nullable_where_required(field, table_field)
                });
            if !same {
                return Err(CoreError::Schema(format!(
                    "cannot commit {instant}: commit {} was requested after it, so readers \
                     read its files as that commit's schema, which does not read column '{}' \
                     as written",
                    latest.requested_time,
                    field.name()
                )));
            }
        }
    }
    let fields: Vec<arrow_schema::FieldRef> = schema
        .fields()
        .iter()
        .map(|field| {
            match crate::schema::batch_evolution::index_of_ci(&table_schema, field.name()) {
                Ok(Some(index)) => Arc::new(widened(field, table_schema.field(index))),
                _ => field.clone(),
            }
        })
        .collect();
    Ok(arrow_schema::Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ))
}

/// Whether `field`, its struct children or its list items of the same name
/// may hold a null where `table` declares the value required: a reader that
/// reads `field`'s values as `table` fails on such a null.
fn nullable_where_required(field: &arrow_schema::Field, table: &arrow_schema::Field) -> bool {
    use arrow_schema::DataType::*;
    if field.is_nullable() && !table.is_nullable() {
        return true;
    }
    match (field.data_type(), table.data_type()) {
        (Struct(children), Struct(table_children)) => children.iter().any(|child| {
            table_children
                .iter()
                .find(|t| t.name() == child.name())
                .is_some_and(|t| nullable_where_required(child, t))
        }),
        (List(item), List(table_item)) => nullable_where_required(item, table_item),
        _ => false,
    }
}

/// `field`, nullable wherever `table` is, through struct children and list
/// items of the same name.
fn widened(field: &arrow_schema::Field, table: &arrow_schema::Field) -> arrow_schema::Field {
    use arrow_schema::DataType::*;
    let data_type = match (field.data_type(), table.data_type()) {
        (Struct(children), Struct(table_children)) => Struct(
            children
                .iter()
                .map(
                    |child| match table_children.iter().find(|t| t.name() == child.name()) {
                        Some(table_child) => Arc::new(widened(child, table_child)),
                        None => child.clone(),
                    },
                )
                .collect(),
        ),
        (List(item), List(table_item)) => List(Arc::new(widened(item, table_item))),
        (data_type, _) => data_type.clone(),
    };
    field
        .clone()
        .with_data_type(data_type)
        .with_nullable(field.is_nullable() || table.is_nullable())
}

/// Whether a value of type `from` reads as `to`: the same type, an Avro
/// promotion (the allowlist readers convert by), or a struct or list whose
/// children do. A struct may add nullable children, matched by exact name as
/// readers match them, and drop none.
fn evolves_to(from: &arrow_schema::DataType, to: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType::*;
    match (from, to) {
        (Struct(from), Struct(to)) => {
            from.iter().all(|f| {
                to.iter()
                    .find(|t| t.name() == f.name())
                    .is_some_and(|t| evolves_to(f.data_type(), t.data_type()))
            }) && to
                .iter()
                .all(|t| t.is_nullable() || from.iter().any(|f| f.name() == t.name()))
        }
        (List(from), List(to)) => evolves_to(from.data_type(), to.data_type()),
        _ => from == to || crate::schema::batch_evolution::is_promotion(from, to),
    }
}

/// The latest completed commit in `timeline` that records a schema, with
/// that schema, as Java's `TableSchemaResolver` walks back to it, or `None`
/// when none does.
async fn latest_committed_schema(
    table: &Table,
    timeline: &[FileMetadata],
) -> Result<Option<(Instant, arrow_schema::Schema)>> {
    let mut completed: Vec<Instant> = timeline
        .iter()
        .filter_map(|file| file.name.parse::<Instant>().ok())
        .filter(|instant| {
            instant.state == State::Completed
                && matches!(
                    instant.action,
                    Action::Commit | Action::DeltaCommit | Action::ReplaceCommit
                )
        })
        .collect();
    completed.sort();
    for instant in completed.iter().rev() {
        let metadata = table.timeline.get_instant_metadata(instant).await?;
        match crate::schema::resolver::resolve_avro_schema_from_commit_metadata(&metadata) {
            Ok(schema) => {
                let schema = crate::schema::resolver::avro_json_to_arrow_schema(
                    &crate::schema::resolver::sanitize_avro_schema_str(&schema),
                )?;
                return Ok(Some((instant.clone(), schema)));
            }
            Err(CoreError::SchemaNotFound(_)) => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(None)
}

/// Inflight commit instants, oldest first.
pub(crate) async fn pending_commits(table: &Table) -> Result<Vec<String>> {
    Ok(timeline_listing(&timeline_files(table).await?)
        .pending
        .into_iter()
        .filter(is_inflight_commit)
        .map(|pending| pending.timestamp)
        .collect())
}

/// Java `BaseHoodieWriteClient#commitStats` for an inflight instant, or, with
/// `recommit`, Flink's `StreamWriteOperatorCoordinator#recommitInstant`, which
/// leaves a completed instant as it is.
pub(crate) async fn commit(
    table: &mut Table,
    instant: &str,
    statuses: Vec<WriteStatus>,
    schema: &arrow_schema::Schema,
    options: &CommitOptions,
    recommit: bool,
) -> Result<WriteResult> {
    ensure_supported(table)?;
    let storage = table.file_system_view.storage.clone();
    let stats = merge_statuses(instant, &statuses)?;
    let paths: Vec<&str> = stats
        .iter()
        .filter_map(|stat| stat.path.as_deref())
        .collect();
    let parallelism = write_task_parallelism(table);
    let bytes;
    let evolved;
    let metadata_commit_fenced = {
        let lock = super::lock::lock_provider_for(table);
        let locked = lock.lock().await?;
        let files = timeline_files(table).await?;
        match commit_state(&files, instant) {
            CommitState::Completed(completion) if recommit => {
                drop(locked);
                markers::delete_marker_dir(storage.as_ref(), instant).await;
                return Ok(write_result(instant, completion, &stats));
            }
            state => ensure_inflight(&state, instant)?,
        }
        ensure_not_rolling_back(table, &files, instant).await?;
        evolved = evolved_schema(table, &files, instant, schema).await?;
        let operation = started_operation(table, instant).await?;
        bytes = commit_metadata_bytes_with_extra(
            table,
            operation.as_ref(),
            stats_by_partition(stats.clone()),
            None,
            &evolved,
            &options.extra_metadata,
        )?;
        if recommit {
            ensure_files_exist(storage.as_ref(), &paths, parallelism).await?;
        }
        let fenced = rollback_and_fence_metadata_commit(table, instant).await?;
        drop(locked);
        fenced
    };
    reconcile_against_markers(storage.as_ref(), instant, &paths, parallelism).await?;
    let partitions: BTreeSet<&str> = stats
        .iter()
        .filter_map(|stat| stat.partition_path.as_deref())
        .collect();
    for partition in partitions {
        ensure_partition_metadata(storage.as_ref(), partition, instant).await?;
    }
    let files = stats
        .iter()
        .zip(&paths)
        .map(|(stat, path)| {
            let file_name = path.rsplit_once('/').map_or(*path, |(_, name)| name);
            (
                stat.partition_path.clone().unwrap_or_default(),
                file_name.to_string(),
                stat.file_size_in_bytes.unwrap_or_default(),
                false,
            )
        })
        .collect();
    let result = write_result(instant, None, &stats);
    // Not the listing a write starts with: archival lists the timeline itself.
    table.completed_writes_before_listing = None;
    let updates = MetadataTableUpdates {
        files,
        metadata_commit_fenced,
        ..Default::default()
    };
    let updated = update_metadata_table(table, instant, schema, updates).await?;
    // No paths to delete on failure: the caller may have acked the files, and
    // completes the instant again with `recommit`.
    let completed = complete_updated_write(
        table,
        instant,
        Action::Commit,
        bytes,
        updated,
        &[],
        Some(StagedCommit {
            stats: &stats,
            schema: &evolved,
        }),
    )
    .await?;
    Ok(WriteResult {
        completion_time: completed.completion_time,
        ..result
    })
}

/// The operation [`start_commit`] recorded in the inflight file of `instant`.
/// An empty or unreadable file, as some writers leave, records none.
async fn started_operation(table: &Table, instant: &str) -> Result<WriteOperationType> {
    let path = format!("{}/{instant}.inflight", timeline_dir(table));
    let bytes = table.file_system_view.storage.get_file_data(&path).await?;
    let metadata = if is_layout_two(table) {
        HoodieCommitMetadata::from_avro_bytes(&bytes).ok()
    } else {
        HoodieCommitMetadata::from_json_bytes(&bytes).ok()
    };
    match metadata.and_then(|metadata| metadata.operation_type) {
        Some(operation) if operation != "UNKNOWN" => operation.parse(),
        _ => Err(CoreError::Write(format!(
            "cannot commit {instant}: its inflight file records no write operation"
        ))),
    }
}

/// Java `BaseHoodieWriteClient#rollback` for a pending write instant: deletes
/// the files its markers name and its metadata table writes, then completes a
/// rollback instant. A rollback that a crash left pending on `instant` is
/// resumed. Under the table lock, so a commit of the same instant on this
/// process cannot interleave; the lock is in-process, so the writer that
/// started the instant must have stopped.
pub(crate) async fn rollback(table: &Table, instant: &str) -> Result<bool> {
    let lock = super::lock::lock_provider_for(table);
    let _locked = lock.lock().await?;
    let files = timeline_files(table).await?;
    if let CommitState::Completed(_) = commit_state(&files, instant) {
        return Err(CoreError::Write(format!(
            "cannot roll back {instant}: it is already completed"
        )));
    }
    super::rollback::rollback_pending_write(table, &files, instant).await
}

/// Java `HoodieBackedTableMetadataWriter` on a retried commit: whatever an
/// earlier attempt left on the metadata table for `instant`, fenced or
/// completed, is rolled back, then the instant's deltacommit is fenced anew.
/// Runs under the table lock, with `instant` inflight. Returns whether it
/// fenced one.
async fn rollback_and_fence_metadata_commit(table: &Table, instant: &str) -> Result<bool> {
    if !table.is_metadata_table_enabled() {
        return Ok(false);
    }
    let storage = table.file_system_view.storage.as_ref();
    if super::metadata::has_metadata_commit(storage, instant).await? {
        super::rollback::rollback_orphan_mdt_writes(storage, instant).await?;
    }
    super::metadata::fence_metadata_commit(storage, instant).await?;
    Ok(true)
}

/// Checks run under the table lock before a staged commit completes: the
/// instant is still inflight, no pending rollback targets it (one may have
/// been stored since the commit first checked), and every file group it
/// writes is still at the base file it was merged from and not retired by a
/// completed replacecommit, a narrower check than Java's OCC conflict
/// resolution. A partition with no merge is checked through
/// `committed_file_ids`. The schema is checked again against the table's
/// latest, which a commit that completed meanwhile may have changed. On a
/// refusal of an instant that has not completed, what this commit wrote to
/// the metadata table is rolled back.
pub(crate) async fn ensure_committable(
    table: &Table,
    instant: &str,
    staged: StagedCommit<'_>,
) -> Result<()> {
    let storage = table.file_system_view.storage.as_ref();
    let files = timeline_files(table).await?;
    let state = commit_state(&files, instant);
    let checked = match ensure_inflight(&state, instant) {
        Ok(()) => match ensure_not_rolling_back(table, &files, instant).await {
            Ok(()) => match ensure_no_conflict(table, &files, instant, staged.stats).await {
                Ok(()) => ensure_schema_unchanged(table, &files, instant, staged.schema).await,
                error => error,
            },
            error => error,
        },
        error => error,
    };
    if checked.is_err()
        && !matches!(state, CommitState::Completed(_))
        && table.is_metadata_table_enabled()
    {
        super::rollback::rollback_orphan_mdt_writes(storage, instant).await?;
    }
    checked
}

/// What a staged commit completes, checked under the table lock first.
#[derive(Clone, Copy)]
pub(crate) struct StagedCommit<'a> {
    pub(crate) stats: &'a [HoodieWriteStat],
    /// The schema the commit records, from [`evolved_schema`].
    pub(crate) schema: &'a arrow_schema::Schema,
}

/// Refused when `schema`, checked against the table's latest schema when the
/// commit started, no longer holds against it: a commit that completed since
/// then, such as one adding another column, changed it.
async fn ensure_schema_unchanged(
    table: &Table,
    timeline: &[FileMetadata],
    instant: &str,
    schema: &arrow_schema::Schema,
) -> Result<()> {
    if evolved_schema(table, timeline, instant, schema).await? != *schema {
        return Err(CoreError::Schema(format!(
            "cannot commit {instant}: a commit that completed since it started changed the \
             table's schema"
        )));
    }
    Ok(())
}

async fn ensure_no_conflict(
    table: &Table,
    timeline: &[FileMetadata],
    instant: &str,
    stats: &[HoodieWriteStat],
) -> Result<()> {
    let storage = table.file_system_view.storage.as_ref();
    let listed: BTreeSet<&str> = stats
        .iter()
        .filter(|stat| stat.prev_base_file.is_some())
        .map(partition_of)
        .collect();
    let mut created: BTreeMap<&str, HashSet<&str>> = BTreeMap::new();
    for stat in stats.iter().filter(|s| !listed.contains(partition_of(s))) {
        created
            .entry(partition_of(stat))
            .or_default()
            .insert(stat.file_id.as_deref().unwrap_or_default());
    }
    let (latest, existing, replaced) = futures::try_join!(
        latest_completed_base_files(storage, timeline, stats, &listed),
        committed_file_ids(table, timeline, &created),
        replaced_file_groups(table, timeline)
    )?;
    for stat in stats {
        let partition = partition_of(stat);
        let file_id = stat.file_id.as_deref().unwrap_or_default();
        if replaced.contains(&FileGroup::new(file_id.to_string(), partition.to_string())) {
            return Err(CoreError::Write(format!(
                "cannot commit {instant}: it conflicts with a later commit: a replacecommit \
                 retired file group '{file_id}' in partition '{partition}'"
            )));
        }
        if !listed.contains(partition) {
            if let Some(other) = existing.get(&(partition, file_id)) {
                return Err(CoreError::Write(format!(
                    "cannot commit {instant}: it conflicts with commit {other}, which also \
                     wrote file group '{file_id}' in partition '{partition}' that this commit \
                     creates"
                )));
            }
            continue;
        }
        let latest = latest.get(&(partition, file_id));
        if latest != stat.prev_base_file.as_ref() {
            return Err(CoreError::Write(format!(
                "cannot commit {instant}: it conflicts with a later commit to file group \
                 '{file_id}' in partition '{partition}', whose latest base file is {latest:?}, \
                 not {:?}",
                stat.prev_base_file
            )));
        }
    }
    Ok(())
}

fn partition_of(stat: &HoodieWriteStat) -> &str {
    stat.partition_path.as_deref().unwrap_or_default()
}

/// The file IDs of committed base files in the partitions where the last
/// staged commit only created file groups, with the latest instant that wrote
/// each, as of a timeline listing: `seen` holds its instants in any state and
/// `known` its completed ones. Shared by a table handle's clones.
#[derive(Debug, Default)]
pub(crate) struct CommittedFileIds {
    seen: HashSet<String>,
    known: HashSet<String>,
    partitions: HashMap<String, HashMap<String, String>>,
}

/// Which of the file groups `created` names already have a committed base
/// file, with the latest instant that wrote it. A partition is listed once
/// per table handle; later calls read only the commits completed since. Any
/// other completed action, or any instant leaving the timeline, can remove
/// files or take an unread commit out of reach, so the next call lists again.
async fn committed_file_ids<'a>(
    table: &Table,
    timeline: &[FileMetadata],
    created: &BTreeMap<&'a str, HashSet<&'a str>>,
) -> Result<HashMap<(&'a str, &'a str), String>> {
    if created.is_empty() {
        return Ok(HashMap::new());
    }
    let shared = &table.committed_file_ids;
    let taken = shared.lock().unwrap_or_else(|p| p.into_inner()).take();
    let mut cache = taken.unwrap_or_default();
    let stamp = |name: &str| -> Option<String> {
        let digits: String = name.chars().take_while(char::is_ascii_digit).collect();
        (!digits.is_empty()).then_some(digits)
    };
    let seen: HashSet<String> = timeline.iter().filter_map(|f| stamp(&f.name)).collect();
    let completed: HashSet<String> = timeline
        .iter()
        .filter(|f| !f.name.ends_with(".requested") && !f.name.ends_with(".inflight"))
        .filter_map(|f| stamp(&f.name))
        .collect();
    let commits: Vec<Instant> = timeline
        .iter()
        .filter_map(|file| file.name.parse::<Instant>().ok())
        .filter(|i| {
            i.state == State::Completed
                && matches!(i.action, Action::Commit | Action::ReplaceCommit)
        })
        .collect();
    let new: Vec<&Instant> = commits
        .iter()
        .filter(|i| !cache.known.contains(&i.requested_time))
        .collect();
    if cache.seen.iter().any(|earlier| !seen.contains(earlier))
        || completed.iter().any(|stamp| {
            !cache.known.contains(stamp) && !commits.iter().any(|i| &i.requested_time == stamp)
        })
    {
        cache.partitions.clear();
    }
    if !cache.partitions.is_empty() && !new.is_empty() {
        let reads: Vec<_> = new
            .iter()
            .map(|other| async move {
                let metadata = table.timeline.get_instant_metadata(other).await?;
                let metadata = HoodieCommitMetadata::from_json_map(&metadata)?;
                Ok::<_, CoreError>((other.requested_time.clone(), metadata))
            })
            .collect();
        let read: Result<Vec<_>> = futures::stream::iter(reads)
            .buffer_unordered(write_task_parallelism(table))
            .try_collect()
            .await;
        match read {
            Ok(metadata) => {
                for (other, metadata) in metadata {
                    for (partition, stat) in metadata.iter_write_stats() {
                        if let (Some(ids), Some(file_id)) =
                            (cache.partitions.get_mut(partition), &stat.file_id)
                        {
                            keep_latest(ids, file_id.clone(), &other);
                        }
                    }
                }
            }
            Err(_) => cache.partitions.clear(),
        }
    }
    cache.known = completed;
    cache.seen = seen;
    let storage = table.file_system_view.storage.as_ref();
    let committed = super::metadata::CommittedInstants::from_files(timeline);
    for &partition in created.keys() {
        if cache.partitions.contains_key(partition) {
            continue;
        }
        let mut ids = HashMap::new();
        for file in storage.list_files(Some(partition)).await? {
            if let Ok(base) = file.name.parse::<BaseFile>()
                && !file.name.starts_with('.')
                && committed.is_committed(&base.commit_time)
            {
                keep_latest(&mut ids, base.file_id, &base.commit_time);
            }
        }
        cache.partitions.insert(partition.to_string(), ids);
    }
    cache
        .partitions
        .retain(|partition, _| created.contains_key(partition.as_str()));
    let mut existing = HashMap::new();
    for (&partition, file_ids) in created {
        let ids = &cache.partitions[partition];
        for &file_id in file_ids {
            if let Some(other) = ids.get(file_id) {
                existing.insert((partition, file_id), other.clone());
            }
        }
    }
    *shared.lock().unwrap_or_else(|p| p.into_inner()) = Some(cache);
    Ok(existing)
}

fn keep_latest(ids: &mut HashMap<String, String>, file_id: String, instant: &str) {
    let latest = ids.entry(file_id).or_default();
    if latest.as_str() < instant {
        *latest = instant.to_string();
    }
}

/// File groups the completed replacecommits in `timeline` retired.
async fn replaced_file_groups(
    table: &Table,
    timeline: &[FileMetadata],
) -> Result<HashSet<FileGroup>> {
    let replacecommits: Vec<Instant> = timeline
        .iter()
        .filter_map(|file| file.name.parse::<Instant>().ok())
        .filter(|parsed| parsed.action == Action::ReplaceCommit && parsed.state == State::Completed)
        .collect();
    let reads: Vec<_> = replacecommits
        .iter()
        .map(|instant| table.timeline.get_instant_metadata(instant))
        .collect();
    let metadata: Vec<_> = futures::stream::iter(reads)
        .buffer_unordered(write_task_parallelism(table))
        .try_collect()
        .await?;
    let mut replaced = HashSet::new();
    for metadata in metadata {
        replaced.extend(replaced_file_groups_from_replace_commit(&metadata)?);
    }
    Ok(replaced)
}

/// The latest base file of each file group `stats` writes in a `listed`
/// partition, among those of completed instants, from a fresh listing.
async fn latest_completed_base_files<'a>(
    storage: &Storage,
    timeline: &[FileMetadata],
    stats: &'a [HoodieWriteStat],
    listed: &BTreeSet<&str>,
) -> Result<HashMap<(&'a str, &'a str), String>> {
    let committed = super::metadata::CommittedInstants::from_files(timeline);
    let mut groups: BTreeMap<&str, HashSet<&str>> = BTreeMap::new();
    for stat in stats
        .iter()
        .filter(|stat| listed.contains(partition_of(stat)))
    {
        groups
            .entry(partition_of(stat))
            .or_default()
            .insert(stat.file_id.as_deref().unwrap_or_default());
    }
    let mut latest: HashMap<(&str, &str), BaseFile> = HashMap::new();
    for (partition, file_ids) in groups {
        for file in storage.list_files(Some(partition)).await? {
            if file.name.starts_with('.') {
                continue;
            }
            let Ok(base) = file.name.parse::<BaseFile>() else {
                continue;
            };
            let Some(&file_id) = file_ids.get(base.file_id.as_str()) else {
                continue;
            };
            let group = (partition, file_id);
            if committed.is_committed(&base.commit_time)
                && latest
                    .get(&group)
                    .is_none_or(|current| current.commit_time < base.commit_time)
            {
                latest.insert(group, base);
            }
        }
    }
    Ok(latest
        .into_iter()
        .map(|(group, base)| (group, base.file_name()))
        .collect())
}

/// One stat per file group, merging a group's statuses in flush order as
/// Flink's `WriteStatMerger` does: the last flush's file and `prev_commit`,
/// the first flush's `prev_base_file`, and summed counts. The file size stays
/// the last file's, which the metadata table's `files` partition records. A
/// repeated status is dropped. Refused before any side effect: a status of
/// another instant, two different statuses of one file, statuses of a group
/// that do not chain, and a merge from a base file that is not older than
/// `instant`.
fn merge_statuses(instant: &str, statuses: &[WriteStatus]) -> Result<Vec<HoodieWriteStat>> {
    let mut merged: Vec<HoodieWriteStat> = Vec::with_capacity(statuses.len());
    let mut groups: HashMap<(Option<String>, String), usize> = HashMap::new();
    let mut seen: HashMap<&str, &HoodieWriteStat> = HashMap::new();
    for status in statuses {
        let path = status
            .stat()
            .path
            .as_deref()
            .ok_or_else(|| CoreError::Write("a write status has no path".into()))?;
        match seen.insert(path, status.stat()) {
            Some(earlier) if earlier == status.stat() => continue,
            Some(_) => {
                return Err(CoreError::Write(format!(
                    "cannot commit {instant}: two different write statuses name {path}"
                )));
            }
            None => {}
        }
        let stat = status.stat().clone();
        let path = stat.path.as_deref().unwrap_or_default();
        if base_file_instant(path).as_deref() != Some(instant) {
            return Err(CoreError::Write(format!(
                "cannot commit {instant}: the write status of {path} is of another instant"
            )));
        }
        let file_id = stat.file_id.clone().ok_or_else(|| {
            CoreError::Write(format!("the write status of {path} has no file id"))
        })?;
        match groups.entry((stat.partition_path.clone(), file_id)) {
            std::collections::hash_map::Entry::Occupied(group) => {
                let earlier = &mut merged[*group.get()];
                *earlier = merge_stat(earlier, stat)?;
            }
            std::collections::hash_map::Entry::Vacant(group) => {
                group.insert(merged.len());
                merged.push(stat);
            }
        }
    }
    for stat in &merged {
        let Some(prev) = stat.prev_base_file.as_deref() else {
            continue;
        };
        let path = stat.path.as_deref().unwrap_or_default();
        match base_file_instant(prev) {
            Some(base) if base.as_str() < instant => {}
            Some(base) if base.as_str() > instant => {
                return Err(CoreError::Write(format!(
                    "cannot commit {instant}: it conflicts with a later commit: {path} was \
                     merged from {prev}, which {base} wrote"
                )));
            }
            _ => {
                return Err(CoreError::Write(format!(
                    "cannot commit {instant}: {path} was merged from {prev}, which is not a \
                     base file of an earlier instant; pass every flush's status in flush order"
                )));
            }
        }
    }
    Ok(merged)
}

/// The instant a base file path or name carries.
fn base_file_instant(path: &str) -> Option<String> {
    let name = path.rsplit_once('/').map_or(path, |(_, name)| name);
    name.parse::<BaseFile>().ok().map(|base| base.commit_time)
}

/// [`merge_statuses`] for one more status of a group: it must be merged from
/// the file the earlier statuses end with.
fn merge_stat(earlier: &HoodieWriteStat, later: HoodieWriteStat) -> Result<HoodieWriteStat> {
    let earlier_path = earlier.path.as_deref().unwrap_or_default();
    let earlier_name = earlier_path
        .rsplit_once('/')
        .map_or(earlier_path, |(_, name)| name);
    if later.prev_base_file.as_deref() != Some(earlier_name) {
        return Err(CoreError::Write(format!(
            "write statuses of one file group must be in flush order: {} was merged from \
             {:?}, not from {earlier_path}",
            later.path.as_deref().unwrap_or_default(),
            later.prev_base_file
        )));
    }
    let sum = |a: Option<i64>, b: Option<i64>| match (a, b) {
        (None, None) => None,
        (a, b) => Some(a.unwrap_or_default() + b.unwrap_or_default()),
    };
    Ok(HoodieWriteStat {
        prev_base_file: earlier.prev_base_file.clone(),
        num_writes: sum(earlier.num_writes, later.num_writes),
        num_deletes: sum(earlier.num_deletes, later.num_deletes),
        num_update_writes: sum(earlier.num_update_writes, later.num_update_writes),
        num_inserts: sum(earlier.num_inserts, later.num_inserts),
        total_write_bytes: sum(earlier.total_write_bytes, later.total_write_bytes),
        total_write_errors: sum(earlier.total_write_errors, later.total_write_errors),
        ..later
    })
}

async fn ensure_files_exist(storage: &Storage, paths: &[&str], parallelism: usize) -> Result<()> {
    futures::stream::iter(paths.iter().map(Ok))
        .try_for_each_concurrent(parallelism, |path| async move {
            if storage.exists(path).await? {
                Ok(())
            } else {
                Err(CoreError::Write(format!(
                    "cannot recommit: staged file {path} does not exist"
                )))
            }
        })
        .await
}

/// Java `HoodieTable#reconcileAgainstMarkers`: delete created or merged files
/// the commit does not include, such as those of a failed or superseded flush.
async fn reconcile_against_markers(
    storage: &Storage,
    instant: &str,
    paths: &[&str],
    parallelism: usize,
) -> Result<()> {
    let valid: HashSet<&str> = paths.iter().copied().collect();
    let invalid: Vec<String> = markers::read_markers(storage, instant)
        .await?
        .iter()
        .filter_map(|marker| markers::parse_marker_name(marker))
        .filter(|(path, io_type)| {
            matches!(io_type.as_str(), "CREATE" | "MERGE") && !valid.contains(path.as_str())
        })
        .map(|(path, _)| path)
        .collect();
    futures::stream::iter(invalid)
        .map(|path| async move { storage.delete_file(&path).await })
        .buffer_unordered(parallelism)
        .try_collect::<Vec<()>>()
        .await?;
    Ok(())
}

fn write_result(
    instant: &str,
    completion_time: Option<String>,
    stats: &[HoodieWriteStat],
) -> WriteResult {
    let sum = |count: fn(&HoodieWriteStat) -> Option<i64>| {
        stats
            .iter()
            .map(|stat| usize::try_from(count(stat).unwrap_or_default()).unwrap_or_default())
            .sum()
    };
    WriteResult {
        requested_time: Some(instant.to_string()),
        completion_time,
        num_writes: sum(|stat| stat.num_writes),
        num_updates: sum(|stat| stat.num_update_writes),
        num_inserts: sum(|stat| stat.num_inserts),
        num_deletes: sum(|stat| stat.num_deletes),
    }
}

#[cfg(test)]
mod tests;
