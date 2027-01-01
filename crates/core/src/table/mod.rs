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
//! The [`Table`] API for reading and writing a Hudi table.
//!
//! Open an existing table with [`Table::new`] or [`builder::TableBuilder`], or create one with
//! [`Table::create`]. Reads take [`ReadOptions`]; [`Table::read`] and [`Table::read_stream`] return
//! records, while [`Table::get_file_slices`] and [`Table::create_file_group_reader_with_options`]
//! let a query engine plan and distribute the scan itself. A write ([`Table::append`],
//! [`Table::upsert`], [`Table::delete`], [`Table::update`], [`Table::overwrite`]) that changes
//! data creates one commit and refreshes the handle so later reads see it. On a merge-on-read
//! table, [`Table::compact`] folds log files into new base files.
//!
//! See the crate-level docs for examples.

pub mod builder;
pub mod file_pruner;
pub(crate) mod fs_view;
pub mod history;
mod listing;
pub mod partition;
pub(crate) mod validation;

pub use crate::config::read_options::{QueryType, ReadOptions};
pub use crate::config::table::READABLE_TABLE_VERSIONS;
pub use crate::index::{HoodieKey, SimpleIndex};
pub use crate::write::TableCreateBuilder;
pub use crate::write::{AppendOptions, CompactionResult, Savepoint, UpsertOptions, WriteResult};
pub use builder::read_table_version;
pub use history::HistoryEntry;
pub use validation::is_table_version_readable;

use crate::Result;
use crate::config::ConfigParser;
use crate::config::HudiConfigs;
use crate::config::internal::HudiInternalConfig;
use crate::config::read::{HudiReadConfig, TimelineHolesResolutionPolicy};
use crate::config::table::HudiTableConfig::PartitionFields;
use crate::config::table::{BaseFileFormatValue, HudiTableConfig, TableTypeValue};
use crate::error::CoreError;
use crate::expr::filter::{Filter, validate_fields_against_schemas};
use crate::expr::variant::VariantScan;
use crate::file_group::base_file::BaseFile;
use crate::file_group::base_file::parquet::ParquetBaseFileReader;
use crate::file_group::file_slice::FileSlice;
use crate::file_group::reader::FileGroupReader;
use crate::file_group::reader_v2::reader_context::{CONFIG_MERGE_TYPE, CompletionGateInputs};
use crate::keygen::is_timestamp_based_keygen;
use crate::keygen::record_key::configured_record_key_fields;
use crate::metadata::METADATA_TABLE_PARTITION_FIELD;
use crate::metadata::commit::HoodieCommitMetadata;
use crate::metadata::meta_field::MetaField;
use crate::metadata::table::records::FilesPartitionRecord;
use crate::schema::prepend_meta_fields;
use crate::schema::resolver::{
    resolve_avro_schema, resolve_avro_schema_with_meta_fields, resolve_data_schema,
    resolve_data_schema_from_create_schema, resolve_schema,
};
use crate::statistics::BaseFileColumnStats;
use crate::statistics::estimator::FileStatsEstimator;
use crate::storage::Storage;
use crate::storage::file_metadata::FileMetadata;
use crate::table::builder::TableBuilder;
use crate::table::file_pruner::FilePruner;
use crate::table::fs_view::FileSystemView;
use crate::table::partition::{PartitionPruner, is_table_partitioned, project_partition_schema};
use crate::timeline::instant::{Instant, instant_time_sort_key, previous_instant_time};
use crate::timeline::selector::lower_bound;
use crate::timeline::util::format_timestamp;
use crate::timeline::view::TimelineView;
use crate::timeline::{EARLIEST_START_TIMESTAMP, Timeline};
use crate::util::arrow::project_batch_by_names;
use crate::util::boxed;
use crate::util::concurrency::{TIMELINE_READ_CONCURRENCY, bounded_in_order};
use crate::write::{CommitOptions, StartCommitOptions, WriteOperationType, WriteStatus};
use arrow::record_batch::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use std::borrow::{Borrow, Cow};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::OnceCell;
use url::Url;

/// A handle to a Hudi table, with the read and write APIs.
///
/// Clones share configs and caches. Write methods take `&mut self` and refresh
/// that handle's timeline; reopen or rebuild other handles to see the new commit.
#[derive(Debug)]
pub struct Table {
    /// Resolved Hudi configs: user options, `hoodie.properties`, and `hudi-defaults.conf`.
    pub hudi_configs: Arc<HudiConfigs>,
    /// Options for the storage backend, such as cloud credentials.
    pub storage_options: Arc<HashMap<String, String>>,
    /// The storage every other `Storage` of this table derives from, so they
    /// share one object store with its credentials and connection pool.
    pub(crate) storage: Arc<Storage>,
    /// The table's timeline of commits.
    pub timeline: Timeline,
    /// Listing of the table's file groups and file slices.
    pub file_system_view: FileSystemView,
    /// Cached metadata table instance, lazily initialized on first use.
    /// Shared across clones via `Arc`; [`Table::clear_read_caches`] gives this
    /// handle a fresh cell, so a handle that writes reopens the metadata table
    /// and sees its own delta commits while clones keep the one that matches
    /// their timeline.
    cached_metadata_table: Arc<OnceCell<Table>>,
    /// Cached file stats estimator. Materialized on first successful call to
    /// [`Table::get_or_init_estimator`]. Failed or inapplicable attempts do not
    /// populate the cache, allowing later calls with newer timestamps to retry.
    cached_estimator: Arc<OnceCell<FileStatsEstimator>>,
    /// The first column change in the schema-on-read history that a read
    /// refuses, checked once per handle; see [`Table::ensure_readable_schema_history`].
    cached_schema_history_check: Arc<OnceCell<Option<String>>>,
    /// What the last whole-table plan read from the metadata table, for the
    /// next plan of the same snapshot. Shared across clones and dropped by
    /// [`Table::clear_read_caches`], like the metadata-table handle.
    cached_metadata_snapshot: Arc<std::sync::Mutex<Option<Arc<MetadataSnapshot>>>>,
    /// What a write in progress has read of the metadata table, and `None`
    /// while no write is in progress; see
    /// [`Table::metadata_partition_files_for_write`].
    cached_metadata_partition_files: Arc<std::sync::Mutex<Option<WriteReads>>>,
    /// [`crate::write::lock::completed_write_count`] as read before the
    /// timeline listing of the write under way, or `None` outside a write.
    pub(crate) completed_writes_before_listing: Option<u64>,
    /// The [`WriteScope`] of the write verb running on this handle, if any.
    write_scope: std::sync::Weak<()>,
    /// What staged commits on this handle have learned of committed file IDs.
    pub(crate) committed_file_ids:
        Arc<std::sync::Mutex<Option<crate::write::transaction::CommittedFileIds>>>,
    /// The heartbeats of the instants this handle writes, shared by its clones.
    pub(crate) heartbeats: Arc<crate::write::heartbeat::HeartbeatClient>,
}

/// One listing of a metadata table partition, taken at most once: its files,
/// or `None` when the partition does not exist.
type PartitionFilesCell = Arc<OnceCell<Option<Arc<Vec<FileMetadata>>>>>;

/// The index definitions path and the file's contents, if it exists, read at
/// most once.
type IndexDefinitionsCell = Arc<OnceCell<Option<(String, Option<bytes::Bytes>)>>>;

/// The reads a write in progress has taken: metadata partition listings, by
/// partition, and the index definitions.
#[derive(Debug, Default)]
struct WriteReads {
    partition_files: HashMap<String, PartitionFilesCell>,
    index_definitions: IndexDefinitionsCell,
    /// The scope of the write verb these belong to; once it is dropped, as
    /// when the verb's future is dropped before it ends, they serve nothing.
    scope: Option<std::sync::Weak<()>>,
}

/// Held by a write verb for as long as it runs. A verb's future that is
/// dropped before the verb ends never reaches [`Table::end_write`]; dropping
/// this with it ends the write all the same, so what the write read is not
/// served to the handle's later reads, and the heartbeats it started stop.
struct WriteScope {
    alive: Arc<()>,
    heartbeats: Arc<crate::write::heartbeat::HeartbeatClient>,
}

impl Drop for WriteScope {
    fn drop(&mut self) {
        self.heartbeats
            .abandon_started_in(&Arc::downgrade(&self.alive));
    }
}

/// The metadata table as a plan of the whole table read it: the handle, the
/// instants whose log blocks it may read, and the `files` partition records.
///
/// Its reads are fenced by the data snapshot, so they hold for every plan of
/// that snapshot.
#[derive(Debug)]
pub(crate) struct MetadataSnapshot {
    /// The data timeline listing the reads were fenced by.
    listed: Arc<crate::timeline::ListedInstants>,
    table: Table,
    valid_instants: HashSet<String>,
    files: HashMap<String, FilesPartitionRecord>,
}

/// What a plan reads through the metadata table: the snapshot, and the
/// `column_stats` read beside it when the plan prunes with them.
type MetadataRead = (
    Arc<MetadataSnapshot>,
    Option<Result<crate::write::metadata::ColumnStatsSource>>,
);

/// Listings of the metadata table partitions a plan reads, taken while the
/// metadata table opens.
#[derive(Debug, Default)]
struct MetadataPartitionListings {
    files: Option<Vec<FileMetadata>>,
    column_stats: Option<Vec<FileMetadata>>,
}

impl Clone for Table {
    fn clone(&self) -> Self {
        Self {
            hudi_configs: self.hudi_configs.clone(),
            storage_options: self.storage_options.clone(),
            storage: self.storage.clone(),
            timeline: self.timeline.clone(),
            file_system_view: self.file_system_view.clone(),
            cached_metadata_table: self.cached_metadata_table.clone(),
            cached_estimator: self.cached_estimator.clone(),
            cached_schema_history_check: self.cached_schema_history_check.clone(),
            cached_metadata_snapshot: self.cached_metadata_snapshot.clone(),
            cached_metadata_partition_files: self.cached_metadata_partition_files.clone(),
            completed_writes_before_listing: self.completed_writes_before_listing,
            write_scope: self.write_scope.clone(),
            committed_file_ids: self.committed_file_ids.clone(),
            heartbeats: self.heartbeats.clone(),
        }
    }
}

/// One tick below `instant_time`, as an instant string of the same shape.
///
/// Turns an exclusive start bound into one that admits `instant_time` itself.
///
/// Stepped in the *time* domain, not as an integer. An instant time is a
/// `yyyyMMddHHmmss[SSS]` string, so integer arithmetic borrows across its field
/// boundaries: `20250713010500000 - 1` is `20250713010499999`, whose `ss` field
/// is 99. That value sorts correctly, so every range comparison looked right,
/// and it is not a time, so `Instant::parse_datetime` rejected it — an
/// incremental read whose earliest admitted commit landed on a whole second
/// died with "Invalid epoch millis". The bound is read back by several
/// consumers and at least one of them parses it, so it has to be both.
///
/// A value that is not a date — the epoch-millis timestamps a metadata table
/// uses, the bootstrap sentinels — has no fields to borrow across and keeps the
/// integer decrement. Zero and unparseable values are returned unchanged, which
/// keeps the bound no narrower than it was.
fn instant_time_minus_one(instant_time: &str) -> String {
    if let Some(previous) = previous_instant_time(instant_time) {
        return previous;
    }
    match instant_time.parse::<u64>() {
        Ok(0) | Err(_) => instant_time.to_string(),
        Ok(n) => format!("{:0width$}", n - 1, width = instant_time.len()),
    }
}

/// The values that the `=` and `IN` filters on `column` ask for: those in every
/// such filter. `None` when there is none, or when `column` is not a string: an
/// index stores a value as text, which another type's filter value need not
/// match.
fn values_asked_for(filters: &[Filter], schema: &Schema, column: &str) -> Option<HashSet<String>> {
    use crate::expr::ExprOperator;

    let is_string = schema.field_with_name(column).is_ok_and(|field| {
        matches!(
            field.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        )
    });
    if !is_string {
        return None;
    }
    filters
        .iter()
        .filter(|filter| {
            filter.field == column && matches!(filter.operator, ExprOperator::Eq | ExprOperator::In)
        })
        .map(|filter| filter.values.iter().cloned().collect::<HashSet<String>>())
        .reduce(|a, b| a.intersection(&b).cloned().collect())
}

/// Whether planning may narrow file groups with the record-level index.
#[derive(Clone, Copy, PartialEq, Eq)]
enum KeyLookup {
    /// A snapshot of the latest commit, which the index reflects. With
    /// `secondary`, the read also asked for the secondary indexes
    /// ([`HudiReadConfig::UseSecondaryIndex`]).
    UseIndex { secondary: bool },
    /// An incremental window, or a snapshot that leaves out a commit that
    /// completed after it. The index reflects every completed commit, so it can
    /// drop a file group such a read must read. Key-equality incremental reads
    /// on indexed tables therefore plan every touched file group; this is a
    /// deliberate correctness-over-speed trade.
    Skip,
}

/// Whether a plan fills in each file's uncompressed size and row count, which
/// it estimates from the footer of one sampled base file.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FileStats {
    Estimate,
    /// For a write's plan, which reads neither.
    Skip,
}

/// The `files` partition records `files` reads, with what `stats` reads
/// alongside them. A plan whose filters keep no file looks nothing up, so
/// `stats` is then dropped rather than awaited.
async fn files_with_stats<R, T>(
    files: impl std::future::Future<Output = Result<HashMap<String, R>>>,
    stats: impl std::future::Future<Output = Result<Option<T>>>,
) -> Result<(HashMap<String, R>, Option<T>)> {
    futures::pin_mut!(files, stats);
    match futures::future::select(files, stats).await {
        futures::future::Either::Left((files, stats)) => {
            let files = files?;
            let stats = if files.is_empty() { None } else { stats.await? };
            Ok((files, stats))
        }
        futures::future::Either::Right((stats, files)) => {
            let stats = stats?;
            Ok((files.await?, stats))
        }
    }
}

impl Table {
    /// Get or initialize the cached metadata table instance.
    ///
    /// Returns `Ok(&Table)` if metadata table is successfully created or was already cached.
    /// The instance is created once and reused until [`Self::clear_read_caches`].
    pub(crate) async fn get_or_init_metadata_table(&self) -> Result<&Table> {
        self.cached_metadata_table
            .get_or_try_init(|| async {
                log::debug!("Initializing cached metadata table instance");
                self.new_metadata_table().await
            })
            .await
    }

    /// The metadata table handle, when this handle has opened it since
    /// [`Self::clear_read_caches`], with its timeline as listed then.
    pub(crate) fn opened_metadata_table(&self) -> Option<&Table> {
        self.cached_metadata_table.get()
    }

    /// The metadata table with its timeline as it is in storage now: the cached
    /// instance, with its timeline reloaded unless this call opens it.
    pub(crate) async fn metadata_table_now(&self) -> Result<Table> {
        let reload = self.cached_metadata_table.initialized();
        let mut mdt = self.get_or_init_metadata_table().await?.clone();
        if reload {
            mdt.timeline.reload_completed_commits().await?;
        }
        Ok(mdt)
    }

    /// Whether a read with `options` uses the metadata table: not with
    /// `hoodie.metadata.enable=false`, in the options or, when they do not set
    /// it, on the table. Writes do not ask this: they keep the metadata table up
    /// to date whatever the config says.
    fn reads_metadata_table(&self, options: &ReadOptions) -> Result<bool> {
        let config = HudiTableConfig::MetadataTableEnabled;
        let enabled = if options.hudi_options.contains_key(config.as_ref()) {
            config.parse_value(&options.hudi_options)?.into()
        } else {
            self.hudi_configs.get(config).map_or(true, bool::from)
        };
        Ok(enabled && self.is_metadata_table_enabled())
    }

    /// The table a read with `options` plans on: this handle, or a copy of it
    /// without its metadata table when the read does not use that, so the read
    /// lists storage and uses no index or stats kept there.
    fn for_read(&self, options: &ReadOptions) -> Result<Cow<'_, Self>> {
        if self.reads_metadata_table(options)? || !self.is_metadata_table_enabled() {
            return Ok(Cow::Borrowed(self));
        }
        let mut configs = self.hudi_configs.as_options();
        configs.remove(HudiTableConfig::MetadataTableEnabled.as_ref());
        configs.remove(HudiTableConfig::MetadataTablePartitions.as_ref());
        let mut table = self.clone();
        table.hudi_configs = Arc::new(HudiConfigs::new(configs));
        table.cached_metadata_snapshot = Default::default();
        Ok(Cow::Owned(table))
    }

    /// The metadata table a plan lists through, or `None` when the plan lists
    /// storage.
    async fn open_metadata_table_for_plan(&self) -> Option<Table> {
        if !self.is_metadata_table_enabled() {
            return None;
        }
        // A write opens the metadata table as it begins, beside the listing
        // of the data timeline it plans from, and again if that listing shows
        // a commit the metadata table did not. A table has one writer, so
        // nothing but this write's own commit changes either after that.
        let opened = match self.opened_metadata_table() {
            Some(mdt) if self.write_in_progress() => Ok(mdt.clone()),
            _ => self.metadata_table_now().await,
        };
        match opened {
            Ok(mdt) => Some(mdt),
            Err(e) => {
                log::warn!("Failed to create metadata table, falling back to storage listing: {e}");
                None
            }
        }
    }

    /// The snapshot an earlier whole-table plan read, when this handle's
    /// timeline is still the listing it was read for.
    pub(crate) fn cached_metadata_snapshot(&self) -> Option<Arc<MetadataSnapshot>> {
        let cached = self
            .cached_metadata_snapshot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cached
            .as_ref()
            .filter(|s| Arc::ptr_eq(&s.listed, &self.timeline.listed))
            .cloned()
    }

    /// Read what a plan lists through `mdt`, or `None` when the metadata table
    /// cannot be read as of this snapshot. A read of the whole table is kept
    /// for the plans after it.
    ///
    /// The `column_stats` a pruning plan looks its files up in are read with the
    /// files and returned beside the snapshot, not in it: they serve one lookup.
    async fn read_metadata_snapshot(
        &self,
        mdt: Table,
        listings: MetadataPartitionListings,
        partition_pruner: &PartitionPruner,
        file_pruner: &FilePruner,
        whole_table: bool,
    ) -> Result<Option<MetadataRead>> {
        // Checked here rather than inside the view: it needs the data table's
        // timeline as well as the metadata table's, and only this scope holds
        // both.
        if let Some(reason) = self.metadata_table_past_snapshot(&mdt).await? {
            log::warn!("{reason}; listing storage for this plan");
            return Ok(None);
        }
        let valid_instants = self.valid_instant_timestamps(&mdt).await?;
        let MetadataPartitionListings {
            files: files_listing,
            column_stats: column_stats_listing,
        } = listings;
        // The stats are read while the files are: the lookup keys need the
        // files, the reads do not. A failed read is the pruning's to report.
        let column_stats = async {
            let format = self.file_system_view.configured_base_file_format()?;
            let mdt_pruner = file_pruner.without_float_filters();
            if !self
                .file_system_view
                .prunes_with_mdt_column_stats(mdt_pruner.referenced_columns(), format.as_ref())
            {
                return Ok::<_, CoreError>(None);
            }
            Ok(Some(
                crate::write::metadata::ColumnStatsSource::read(
                    self.file_system_view.storage.clone(),
                    self.hudi_configs.clone(),
                    &valid_instants,
                    Some(&mdt.timeline),
                    self.hudi_configs
                        .get_or_default(crate::config::plan::HudiPlanConfig::ListingParallelism)
                        .into(),
                    column_stats_listing,
                )
                .await,
            ))
        };
        let (files, column_stats) = files_with_stats(
            mdt.fetch_files_partition_records_listed(
                partition_pruner,
                &valid_instants,
                files_listing,
            ),
            column_stats,
        )
        .await?;
        let snapshot = Arc::new(MetadataSnapshot {
            listed: self.timeline.listed.clone(),
            table: mdt,
            valid_instants,
            files,
        });
        if whole_table {
            let replaced = self
                .cached_metadata_snapshot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .replace(snapshot.clone());
            // Dropped once the lock is released: the last reference to a
            // snapshot frees its whole `files` map.
            drop(replaced);
        }
        Ok(Some((snapshot, column_stats)))
    }

    /// List the metadata table partitions a plan reads, which needs no read of
    /// the metadata table, so it runs while the metadata table opens: `files`,
    /// and `column_stats` for a plan that may prune with it. A failed listing
    /// is left for the read to take again, as is a `files` listing that finds
    /// the partition empty.
    async fn list_metadata_partitions_for_plan(
        &self,
        filters: &[Filter],
        base_file_only: bool,
    ) -> MetadataPartitionListings {
        use crate::metadata::table::records::{FilesPartitionRecord, MetadataPartitionType};

        // Without declared partitions the metadata table does not open, so the
        // plan lists storage and a listing taken here goes unused.
        if !self.is_metadata_table_enabled() || self.get_metadata_table_partitions().is_empty() {
            return MetadataPartitionListings::default();
        }
        let storage = &self.file_system_view.storage;
        let list = |partition: &str| {
            let dir = format!(".hoodie/metadata/{partition}");
            let partition = partition.to_string();
            async move {
                // A write lists each partition once, as it begins.
                if self.write_in_progress() {
                    return self
                        .metadata_partition_files_for_write(&partition)
                        .await
                        .ok()
                        .flatten()
                        .map(|files| files.as_ref().clone());
                }
                storage.list_files(Some(&dir)).await.ok()
            }
        };
        // The read's file pruner also drops float filters and filters the table
        // schema cannot bind, and the schema is not read yet, so this may list
        // for a plan that then does not prune.
        let may_prune = base_file_only
            && self
                .file_system_view
                .configured_base_file_format()
                .is_ok_and(|format| {
                    let partition_fields = self.partition_field_names().unwrap_or_default();
                    self.file_system_view.prunes_with_mdt_column_stats(
                        filters
                            .iter()
                            .map(|f| f.field.as_str())
                            .filter(|field| !partition_fields.iter().any(|p| p == field)),
                        format.as_ref(),
                    )
                });
        let (files, column_stats) =
            futures::join!(list(FilesPartitionRecord::PARTITION_NAME), async {
                if may_prune {
                    list(MetadataPartitionType::ColumnStats.partition_name()).await
                } else {
                    None
                }
            });
        MetadataPartitionListings {
            files,
            column_stats,
        }
    }

    /// Drop the metadata-table handle and the file-stats sample, after the
    /// timeline has been reloaded around a write.
    pub(crate) fn clear_read_caches(&mut self) {
        self.cached_metadata_table = Arc::new(OnceCell::new());
        self.cached_estimator = Arc::new(OnceCell::new());
        self.cached_schema_history_check = Arc::new(OnceCell::new());
        self.cached_metadata_snapshot = Arc::default();
        self.cached_metadata_partition_files = Arc::default();
    }

    /// [`Self::clear_read_caches`] for a write that is starting: from here to
    /// the clearing that ends the write, a metadata partition is listed once.
    fn clear_read_caches_for_write(&mut self) {
        self.clear_read_caches();
        let scope = self.current_write_scope();
        self.cached_metadata_partition_files = Arc::new(std::sync::Mutex::new(Some(WriteReads {
            scope,
            ..WriteReads::default()
        })));
    }

    /// Start a write verb's scope; see [`WriteScope`].
    fn begin_write_scope(&mut self) -> WriteScope {
        let alive = Arc::new(());
        self.write_scope = Arc::downgrade(&alive);
        WriteScope {
            alive,
            heartbeats: self.heartbeats.clone(),
        }
    }

    /// The scope of the write verb running on this handle, if any.
    pub(crate) fn current_write_scope(&self) -> Option<std::sync::Weak<()>> {
        (self.write_scope.strong_count() > 0).then(|| self.write_scope.clone())
    }

    /// Run `f` on the reads of the write in progress, or return `None` when
    /// no write is in progress, including one whose verb was dropped.
    fn with_write_reads<R>(&self, f: impl FnOnce(&mut WriteReads) -> R) -> Option<R> {
        let mut reads = self
            .cached_metadata_partition_files
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let reads = reads.as_mut()?;
        if reads
            .scope
            .as_ref()
            .is_some_and(|scope| scope.strong_count() == 0)
        {
            return None;
        }
        Some(f(reads))
    }

    /// Whether a write on this handle has started and not ended, and so
    /// keeps what it lists.
    pub(crate) fn write_in_progress(&self) -> bool {
        self.with_write_reads(|_| ()).is_some()
    }

    /// End the write [`Self::reload_timeline_for_write`] started, however it
    /// went: one that failed, or found nothing to do, completed no instant
    /// and so never dropped what it listed, nor stopped the heartbeat of the
    /// instant it started, which the next write then rolls back at once.
    async fn end_write<T>(&mut self, result: Result<T>) -> Result<T> {
        self.cached_metadata_partition_files = Arc::default();
        self.heartbeats.stop_started_in(&self.write_scope).await;
        result
    }

    /// The files of the metadata table partition `partition`, or `None` when
    /// it does not exist, from one listing per write.
    ///
    /// A write checks, reads and routes into the same partition several
    /// times, and between those only the write itself adds files to it, none
    /// of which it reads back. [`Self::reload_timeline_for_write`] starts
    /// keeping the listings before the write takes any, and the write drops
    /// them when it completes. With no write in progress every call lists.
    pub(crate) async fn metadata_partition_files_for_write(
        &self,
        partition: &str,
    ) -> Result<Option<Arc<Vec<FileMetadata>>>> {
        let list = || async {
            let dir = format!(".hoodie/metadata/{partition}");
            let listed = crate::write::metadata::list_mdt_partition(
                self.file_system_view.storage.as_ref(),
                &dir,
            )
            .await?;
            Ok::<_, CoreError>(listed.map(Arc::new))
        };
        let cell = self.with_write_reads(|reads| {
            reads
                .partition_files
                .entry(partition.to_string())
                .or_default()
                .clone()
        });
        match cell {
            Some(cell) => Ok(cell.get_or_try_init(list).await?.clone()),
            None => list().await,
        }
    }

    /// The table's index definitions path and the file's contents, if it
    /// exists, from one read per write; with no write in progress every call
    /// reads. A write may store new definitions, which it does not read back.
    pub(crate) async fn index_definitions_for_write(
        &self,
    ) -> Result<Option<(String, Option<bytes::Bytes>)>> {
        let cell = self.with_write_reads(|reads| reads.index_definitions.clone());
        let read = || crate::write::metadata::read_index_definitions(self);
        match cell {
            Some(cell) => Ok(cell.get_or_try_init(read).await?.clone()),
            None => read().await,
        }
    }

    /// Open the metadata table and take the listings of the metadata
    /// partitions every write reads besides the record index, which the
    /// layout check lists: `files` for the plan, and `column_stats` for the
    /// commit when the table keeps column stats.
    async fn list_metadata_partitions_for_write(&self) {
        use crate::metadata::table::records::{FilesPartitionRecord, MetadataPartitionType};
        if !self.is_metadata_table_enabled() || self.get_metadata_table_partitions().is_empty() {
            return;
        }
        let _ = futures::join!(
            self.get_or_init_metadata_table(),
            self.metadata_partition_files_for_write(FilesPartitionRecord::PARTITION_NAME),
            async {
                if crate::write::metadata::is_column_stats_enabled(self) {
                    let partition = MetadataPartitionType::ColumnStats.partition_name();
                    let _ = self.metadata_partition_files_for_write(partition).await;
                }
            }
        );
    }

    /// Refuse to plan file slices when the schema-on-read history renames a
    /// column or reuses a dropped column's name: base files keep the old
    /// names, and reading them by name returns NULLs or another column's values.
    pub(crate) async fn ensure_readable_schema_history(&self) -> Result<()> {
        let found = self
            .cached_schema_history_check
            .get_or_try_init(|| {
                crate::schema::history::find_unsupported_schema_evolution(
                    &self.timeline.storage,
                    &self.timeline.completed_commits,
                )
            })
            .await?;
        match found {
            Some(change) => Err(CoreError::Unsupported(format!(
                "Table at '{}' is not supported: {change} with schema-on-read \
                 evolution, which hudi-rs does not support yet.",
                self.base_url()
            ))),
            None => Ok(()),
        }
    }

    /// Reload the active timeline and drop the read caches before a write plans.
    pub(crate) async fn reload_timeline_for_write(&mut self) -> Result<()> {
        // Read before anything the write keeps is listed.
        self.completed_writes_before_listing = Some(
            crate::write::lock::completed_write_count(self)
                .load(std::sync::atomic::Ordering::SeqCst),
        );
        // What a read cached, or a failed write left, does not serve this
        // write; what the checks below open and list does.
        self.clear_read_caches_for_write();
        // Eager rollback of crashed writes (Java rollbackFailedWrites) before
        // any new instant is minted. One listing of the timeline serves the
        // search for them and, when there is none, the reload.
        let timeline = self.timeline.clone();
        let this = self.clone();
        let listed = self
            .validate_for_write(async move {
                // The metadata partitions the plan and the commit read are
                // listed beside the timeline. A failed listing is left for
                // its reader to take again and report.
                let (listed, ..) = futures::join!(
                    timeline.list_active_timeline(),
                    this.list_metadata_partitions_for_write()
                );
                listed
            })
            .await?;
        let rolled_back =
            crate::write::rollback::rollback_failed_writes(self, &listed.files).await?;
        if rolled_back {
            // The rollback removed what the failed write left in the metadata
            // table.
            self.clear_read_caches_for_write();
        }
        self.timeline
            .reload_completed_commits_from((!rolled_back).then_some(listed))
            .await?;
        self.reopen_metadata_table_if_behind();
        Ok(())
    }

    /// Drop what a starting write opened and listed of the metadata table
    /// when a commit may have completed between those listings and the data
    /// timeline listing after them, such as a compaction's beside the write.
    /// The plan then opens and lists the metadata table again.
    ///
    /// Another write of this process that completed since the write began
    /// moved the completed write count; it may have requested its instant
    /// before the latest one listed, so no timestamp shows it. A commit from
    /// elsewhere shows as a completed data commit newer than any metadata
    /// delta commit the metadata table showed.
    fn reopen_metadata_table_if_behind(&mut self) {
        let completed_since = self.completed_writes_before_listing.is_some_and(|before| {
            crate::write::lock::completed_write_count(self)
                .load(std::sync::atomic::Ordering::SeqCst)
                != before
        });
        if completed_since {
            self.clear_read_caches_for_write();
            return;
        }
        let Some(mdt) = self.opened_metadata_table() else {
            return;
        };
        let latest_metadata = mdt
            .timeline
            .completed_commits
            .iter()
            .filter(|instant| instant.action == crate::timeline::instant::Action::DeltaCommit)
            .map(|instant| instant.requested_time.as_str())
            .max();
        let latest_data = self
            .timeline
            .completed_commits
            .iter()
            .map(|instant| instant.requested_time.as_str())
            .max();
        if latest_data > latest_metadata {
            self.clear_read_caches_for_write();
        }
    }

    /// Reload the completed commits for a staged commit, rolling back
    /// nothing: the caller may keep other instants open.
    pub(crate) async fn reload_timeline_for_staged_commit(&mut self) -> Result<()> {
        self.clear_read_caches_for_write();
        self.timeline.reload_completed_commits().await
    }

    /// [`Self::reload_timeline_for_write`] for a compaction, which rolls back
    /// only a compaction a crash left pending. A compaction may run alongside
    /// a write of this process, whose pending instant is live rather than
    /// crashed; the write's own eager rollback skips compactions the same way.
    pub(crate) async fn reload_timeline_for_compaction(&mut self) -> Result<()> {
        self.clear_read_caches();
        self.validate_for_write(async { Ok(()) }).await?;
        self.completed_writes_before_listing = None;
        crate::write::rollback::rollback_pending_compactions(self).await?;
        self.timeline.reload_completed_commits().await?;
        self.clear_read_caches_for_write();
        Ok(())
    }

    /// Refuse a write this writer cannot make. `beside` runs while the
    /// metadata table's layout is read, and its output is returned when the
    /// table passes; a refusal is reported ahead of its error.
    async fn validate_for_write<T>(
        &mut self,
        beside: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        crate::write::ensure_parquet_base_file_format(self)?;
        self.validate_for_write_any_format(beside).await
    }

    /// [`Self::validate_for_write`] for a write that adds no base file, such
    /// as a rollback, which a table of any base file format takes.
    async fn validate_for_write_any_format<T>(
        &mut self,
        beside: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        self.validate_configs_for_write()?;
        let (layout, beside) = futures::join!(
            crate::write::metadata::ensure_supported_metadata_layout(self),
            beside
        );
        layout?;
        let beside = beside?;
        // Boxed so the file slice listing's future does not deepen every write
        // future's layout past the compiler's query depth limit.
        Box::pin(self.refuse_write_to_bootstrap_skeletons()).await?;
        Ok(beside)
    }

    /// The checks of [`Self::validate_for_write`] that read only the table's configs.
    pub(crate) fn validate_configs_for_write(&self) -> Result<()> {
        crate::write::lock::ensure_supported_concurrency(&self.hudi_configs)?;
        crate::write::heartbeat::HeartbeatSettings::from_configs(&self.hudi_configs)?;
        crate::write::ensure_writable_table_version(self)?;
        crate::keygen::ensure_complex_keygen_validated(&self.hudi_configs)?;
        crate::index::record_index_lookup_concurrency(&self.hudi_configs)?;
        crate::index::warn_non_global_index_type(&self.hudi_configs);
        crate::write::archival::validated_keep_range(&self.hudi_configs)?;
        crate::write::metadata::metadata_hfile_codec_for(self)?;
        crate::file_group::reader_v2::delete_context::DeleteContext::get_custom_delete_marker(
            self.hudi_configs.raw_options(),
        )?;
        Ok(())
    }

    /// Refuse a write to a table that still holds a METADATA_ONLY bootstrap skeleton.
    ///
    /// Rewriting a skeleton's file group would carry its NULL data columns into a real
    /// base file, and the write's own listings do not refuse, so this runs before any
    /// instant is fenced. Only a table with `hoodie.bootstrap.base.path` set can hold
    /// a skeleton, so no other table pays for the listing.
    async fn refuse_write_to_bootstrap_skeletons(&mut self) -> Result<()> {
        if self.hudi_configs.get_raw(BOOTSTRAP_BASE_PATH).is_none() {
            return Ok(());
        }
        self.timeline.reload_completed_commits().await?;
        // What a starting write has listed of the metadata table stays.
        let listed = self.cached_metadata_partition_files.clone();
        self.clear_read_caches();
        self.cached_metadata_partition_files = listed;
        let Some(latest) = self
            .timeline
            .get_latest_commit_time_as_option()
            .map(str::to_string)
        else {
            return Ok(());
        };
        let file_slices = self
            .get_file_slices_inner(
                &self.timeline,
                KeyLookup::UseIndex { secondary: false },
                &latest,
                &[],
                false,
                FileStats::Skip,
                &[],
            )
            .await?;
        refuse_bootstrap_skeletons(&self.hudi_configs, &file_slices)
    }

    /// Get or initialize the cached `FileStatsEstimator` for this **data table**.
    ///
    /// This is the single point where eligibility for footer-based stats
    /// estimation is validated. Returns `None` when:
    /// - The base file format is not Parquet (e.g., HFile metadata tables).
    /// - No sample base-file path can be derived from commit metadata at or
    ///   before `sample_at_timestamp`.
    /// - The parquet footer read fails for the sample path.
    ///
    /// The cache is only materialized on successful initialization. This avoids
    /// pinning a "no sample yet" state from an early timestamp.
    ///
    /// Not intended for use on metadata tables. MDTs use HFile, which already
    /// short-circuits via the format check below; this is documented for the
    /// reader, not enforced via a separate flag.
    pub(crate) async fn get_or_init_estimator(
        &self,
        sample_at_timestamp: &str,
    ) -> Option<&FileStatsEstimator> {
        if let Some(estimator) = self.cached_estimator.get() {
            return Some(estimator);
        }

        let configured_base_file_format =
            self.file_system_view.configured_base_file_format().ok()?;
        if configured_base_file_format
            .as_ref()
            .is_some_and(|format| !matches!(format, BaseFileFormatValue::Parquet))
        {
            return None;
        }

        let (path, recorded_size) = self
            .sample_base_file_path_at_or_before(sample_at_timestamp)
            .await?;
        if !BaseFileFormatValue::Parquet.matches_extension(&path) {
            return None;
        }

        self.cached_estimator
            .get_or_try_init(|| async {
                let (parquet_meta, file_size) =
                    ParquetBaseFileReader::new(self.file_system_view.storage.clone())
                        .fetch_metadata_with_size_fallback(&path, recorded_size)
                        .await?;
                Ok::<_, CoreError>(FileStatsEstimator::from_metadata(&parquet_meta, file_size))
            })
            .await
            .map(Some)
            .unwrap_or_else(|e| {
                log::warn!(
                    "Failed to initialize file stats estimator from sample base file '{path}' \
                     (as-of timestamp: '{sample_at_timestamp}'): {e}"
                );
                None
            })
    }

    /// Sample one base file path active at or before the given timestamp, with
    /// the size its commit recorded for it when that commit wrote the file
    /// (see [`HoodieCommitMetadata::base_file_size`]).
    ///
    /// Walks completed commits ≤ `timestamp` in reverse (latest-first) and
    /// returns the first recorded base-file path. This handles MOR tables
    /// whose latest commit may be a delta commit with only log files —
    /// in that case we fall back to earlier commits that wrote base files.
    ///
    /// Format-agnostic by design: callers that require a specific format
    /// must validate before invoking. Returns `None` if no commit in range
    /// has a recorded base-file path.
    pub(crate) async fn sample_base_file_path_at_or_before(
        &self,
        timestamp: &str,
    ) -> Option<(String, Option<u64>)> {
        let commits = self
            .timeline
            .get_completed_instants_at_or_before(timestamp)
            .ok()?;
        for commit in commits.iter().rev() {
            let Ok(metadata) = self.timeline.get_instant_metadata(commit).await else {
                continue;
            };
            let Ok(parsed) = HoodieCommitMetadata::from_json_map(&metadata) else {
                continue;
            };
            // Pick a stable sample path so estimator-derived stats are reproducible.
            // `partition_to_write_stats` is a HashMap, so raw iteration order is
            // non-deterministic across process runs.
            if let Some(path) = parsed.iter_base_file_paths().min() {
                let size = parsed.base_file_size(&path);
                return Some((path, size));
            }
        }
        None
    }

    /// Opens the table at `base_uri`, a local path or an object store URI (`s3://`, `az://`,
    /// `gs://`, `file://`).
    ///
    /// Equivalent to `TableBuilder::from_base_uri(base_uri).build()`; see
    /// [`builder::TableBuilder`] for how options are resolved.
    pub async fn new(base_uri: &str) -> Result<Self> {
        TableBuilder::from_base_uri(base_uri).build().await
    }

    /// Opens the table at `base_uri` with extra options.
    ///
    /// Keys starting with `hoodie.` are Hudi configs; all others are storage options, such as
    /// `aws_region`.
    pub async fn new_with_options<I, K, V>(base_uri: &str, options: I) -> Result<Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        TableBuilder::from_base_uri(base_uri)
            .with_options(options)
            .build()
            .await
    }

    /// Start creating a new Hudi table at `base_uri` (does not open until [`TableCreateBuilder::create`]).
    ///
    /// # Example
    /// ```
    /// # #[tokio::main]
    /// # async fn main() -> hudi_core::error::Result<()> {
    /// # let dir = tempfile::tempdir()?;
    /// # let base_uri = dir.path().to_str().unwrap();
    /// use hudi_core::table::Table;
    /// let table = Table::create(base_uri)
    ///     .with_table_name("trips")
    ///     .with_record_key_fields(["id"])
    ///     .create()
    ///     .await?;
    /// assert_eq!(table.table_name(), "trips");
    /// # Ok(())
    /// # }
    /// ```
    pub fn create(base_uri: impl Into<String>) -> TableCreateBuilder {
        TableCreateBuilder::new(base_uri)
    }

    /// Upsert complete records by their configured record key.
    ///
    /// If a key occurs more than once in an input batch, the row with the
    /// highest ordering (precombine) value is retained when ordering fields
    /// are configured; otherwise the final occurrence is retained.
    pub async fn upsert(
        &mut self,
        batches: impl IntoIterator<Item = RecordBatch>,
    ) -> Result<WriteResult> {
        self.upsert_with(batches, UpsertOptions::default()).await
    }

    /// Upsert records with optional partial updates or Variant shredding.
    ///
    /// Variant input uses the logical unshredded Arrow type. Shredding applies
    /// to v9 base files and Parquet log blocks written by this upsert.
    pub async fn upsert_with(
        &mut self,
        batches: impl IntoIterator<Item = RecordBatch>,
        options: UpsertOptions,
    ) -> Result<WriteResult> {
        let batches: Vec<RecordBatch> = batches.into_iter().collect();
        let _scope = self.begin_write_scope();
        let result = boxed(crate::write::upsert_batches(self, &batches, options)).await;
        self.end_write(result).await
    }

    /// Replaces all data in the table with `batches` (`INSERT_OVERWRITE_TABLE`), as one
    /// replacecommit.
    ///
    /// # Errors
    ///
    /// Fails, among other cases, when `batches` is empty or does not match the table schema.
    ///
    /// Returns [`CoreError::Unsupported`] while the table still holds a METADATA_ONLY bootstrap
    /// skeleton.
    pub async fn overwrite(
        &mut self,
        batches: impl IntoIterator<Item = RecordBatch>,
    ) -> Result<WriteResult> {
        let batches: Vec<RecordBatch> = batches.into_iter().collect();
        let _scope = self.begin_write_scope();
        let result = boxed(crate::write::overwrite_batches(self, &batches)).await;
        self.end_write(result).await
    }

    /// Replaces only the partitions present in `batches` (`INSERT_OVERWRITE`), leaving the others
    /// untouched, as one replacecommit.
    ///
    /// # Errors
    ///
    /// Fails, among other cases, with [`CoreError::Unsupported`] on an unpartitioned table, and
    /// when `batches` is empty or does not match the table schema.
    ///
    /// Returns [`CoreError::Unsupported`] while the table still holds a METADATA_ONLY bootstrap
    /// skeleton.
    pub async fn dynamic_partition_overwrite(
        &mut self,
        batches: impl IntoIterator<Item = RecordBatch>,
    ) -> Result<WriteResult> {
        let batches: Vec<RecordBatch> = batches.into_iter().collect();
        let _scope = self.begin_write_scope();
        let result = boxed(crate::write::dynamic_partition_overwrite_batches(
            self, &batches,
        ))
        .await;
        self.end_write(result).await
    }

    /// Delete rows matching a single binary filter such as `id = 'a'` or `value = 2`.
    ///
    /// Equality / `IN` predicates on the configured record key field or
    /// `_hoodie_record_key` are routed through [`Self::delete_keys`] (RLI when enabled).
    /// For composite keys, quote each complete key in an `IN` or `NOT IN` list on
    /// `_hoodie_record_key`, e.g. `_hoodie_record_key IN ('id:1,sku:a', 'id:2,sku:b')`.
    /// Other predicates scan the snapshot and rewrite (COW) or write delete logs (MOR).
    /// A filter that matches no rows succeeds without creating a commit and reports zero deletes.
    ///
    /// # Errors
    ///
    /// Fails with [`CoreError::Write`] on a filter that is not one comparison: its field must be
    /// one token, and its value one literal, a quoted string or a token without spaces or
    /// symbols. So `AND` and `OR` are refused outside a quoted value.
    ///
    /// On a merge-on-read table, fails with [`CoreError::Unsupported`] when the filter is not
    /// routed through [`Self::delete_keys`] and `hoodie.read.file.group.reader.version` is `1`.
    pub async fn delete(&mut self, filter: &str) -> Result<WriteResult> {
        let filter = parse_write_filter(filter)?;
        ensure_record_key_list_parsable(&self.hudi_configs, &filter)?;
        let _scope = self.begin_write_scope();
        let result = boxed(crate::write::delete_filter(self, filter)).await;
        self.end_write(result).await
    }

    /// Delete records identified by record key.
    ///
    /// Uses the table index (RLI when enabled, otherwise SimpleIndex) to locate
    /// affected file groups. Unknown keys, and an empty input, succeed without creating a
    /// commit and report zero deletes.
    ///
    /// The index is the source of truth for where a key lives. When the record
    /// index is enabled a single-writer table keeps it in step with the data: every
    /// write updates it in the same commit as the data it names, so a key resolves
    /// to the file group that holds it. SimpleIndex stores no index to keep in step;
    /// it re-scans the latest file slices at lookup, so it is current by construction.
    /// `num_deletes` is counted against the located file group — one tombstone per
    /// key on merge-on-read, the rewritten rows on copy-on-write — so it equals the
    /// rows a later scan removes while the location is accurate. It is a contract
    /// with a trustworthy index, not a guarantee of the rows a later scan will
    /// return.
    pub async fn delete_keys(
        &mut self,
        keys: impl IntoIterator<Item = crate::index::HoodieKey>,
    ) -> Result<WriteResult> {
        let keys: Vec<crate::index::HoodieKey> = keys.into_iter().collect();
        let _scope = self.begin_write_scope();
        let result = boxed(crate::write::delete_keys(self, &keys)).await;
        self.end_write(result).await
    }

    /// Delete the records whose keys are in `batches`.
    ///
    /// Each row's record key fields render its record key the way an upsert of that row would
    /// store it, so a batch of the table's own rows, or of just their key columns, names them
    /// without building key strings first. When the rows also carry every partition field, each
    /// key is deleted only in its row's partition; without partition fields, in any partition, as
    /// a bare key does for [`Self::delete_keys`]. Other columns are ignored.
    ///
    /// # Errors
    ///
    /// Fails when a record key field is missing, when a row's record key is null or empty (for a
    /// composite key, when every component is; a single null or empty component is kept as an
    /// upsert keeps it), when only some partition fields are present, and with
    /// [`CoreError::Unsupported`] on a table without configured record key fields. Unknown keys,
    /// and `batches` that hold no rows, succeed without creating a commit and report zero deletes.
    pub async fn delete_records(
        &mut self,
        batches: impl IntoIterator<Item = RecordBatch>,
    ) -> Result<WriteResult> {
        let batches: Vec<RecordBatch> = batches.into_iter().collect();
        let _scope = self.begin_write_scope();
        let result = boxed(crate::write::delete_records(self, &batches)).await;
        self.end_write(result).await
    }

    /// Compact a merge-on-read table (experimental): every file group whose
    /// latest file slice carries log files gets a new base file holding its
    /// merged rows, under one compaction instant that completes as a `commit`.
    /// A file group a pending clustering plans is left out.
    ///
    /// Rows keep their `_hoodie_commit_time`, so incremental reads see no new
    /// rows from a compaction. Returns a result whose `requested_time` is
    /// `None` when no file group had log files, in which case nothing is
    /// written.
    ///
    /// Compaction also runs on its own after a delta commit when
    /// `hoodie.compact.inline` is `true` and the completed delta commits since
    /// the latest compaction reach `hoodie.compact.inline.max.delta.commits`
    /// (default 5).
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::Unsupported`] on a copy-on-write table, which has no log files to
    /// compact, while the table still holds a METADATA_ONLY bootstrap skeleton, and when
    /// `hoodie.read.file.group.reader.version` is `1`, which would persist wrong rows.
    pub async fn compact(&mut self) -> Result<CompactionResult> {
        let _scope = self.begin_write_scope();
        let result = boxed(crate::write::compact_table(self)).await;
        self.end_write(result).await
    }

    /// Wait for a background compaction started by a write of this process
    /// under `hoodie.datasource.compaction.async.enable`, and return its
    /// outcome; `None` when none was started since the last call. Dropping
    /// the process before this returns leaves the compaction pending for the
    /// next one to roll back.
    pub async fn await_compaction(&mut self) -> Result<Option<CompactionResult>> {
        boxed(async move {
            let result = crate::write::await_async_compaction(self).await?;
            if result.is_some() {
                self.timeline.reload_completed_commits().await?;
                self.clear_read_caches();
            }
            Ok(result)
        })
        .await
    }

    /// The completed savepoints on the timeline this handle listed, oldest
    /// commit first, whichever engine wrote them.
    pub async fn savepoints(&self) -> Result<Vec<Savepoint>> {
        boxed(crate::write::savepoint::list_savepoints(self)).await
    }

    /// UPDATE: set columns from a single-row batch on rows matching `filter`.
    ///
    /// `updates` must contain exactly one row. Every non-meta data column present in
    /// `updates` is written onto matching target rows; other columns are preserved.
    /// Predicates may target any column and follow the same quoting rules as [`Self::delete`].
    /// Zero matches succeed without a commit.
    ///
    /// # Errors
    ///
    /// Fails with [`CoreError::Write`] on a filter that [`Self::delete`] refuses, and with
    /// [`CoreError::Unsupported`] on a merge-on-read table when
    /// `hoodie.read.file.group.reader.version` is `1`.
    pub async fn update(&mut self, filter: &str, updates: RecordBatch) -> Result<WriteResult> {
        let filter = parse_write_filter(filter)?;
        ensure_record_key_list_parsable(&self.hudi_configs, &filter)?;
        let _scope = self.begin_write_scope();
        let result = boxed(crate::write::update_filter(self, filter, updates)).await;
        self.end_write(result).await
    }

    /// A copy of the resolved Hudi configs as key-value pairs.
    pub fn hudi_options(&self) -> HashMap<String, String> {
        self.hudi_configs.as_options()
    }

    /// A copy of the storage options as key-value pairs.
    pub fn storage_options(&self) -> HashMap<String, String> {
        self.storage_options.as_ref().clone()
    }

    /// Registers the table's object stores with a DataFusion runtime, so DataFusion can read the
    /// table's files.
    #[cfg(feature = "datafusion")]
    pub fn register_storage(
        &self,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    ) {
        self.timeline
            .storage
            .register_object_store(runtime_env.clone());
        self.file_system_view
            .storage
            .register_object_store(runtime_env.clone());
    }

    /// The table's base path as a URL.
    ///
    /// # Panics
    ///
    /// Panics if `hoodie.base.path` is missing or not a valid URI, which a table opened through
    /// [`builder::TableBuilder`] always has.
    pub fn base_url(&self) -> Url {
        let err_msg = format!("{:?} is missing or invalid.", HudiTableConfig::BasePath);
        self.hudi_configs
            .get(HudiTableConfig::BasePath)
            .expect(&err_msg)
            .to_url()
            .expect(&err_msg)
    }

    /// The table name (`hoodie.table.name`). Opening a table requires it, even with config
    /// validation skipped.
    pub fn table_name(&self) -> String {
        let err_msg = format!("{:?} is missing or invalid.", HudiTableConfig::TableName);
        self.hudi_configs
            .get(HudiTableConfig::TableName)
            .expect(&err_msg)
            .into()
    }

    /// The table type: `COPY_ON_WRITE` or `MERGE_ON_READ`. Opening a table requires a valid one,
    /// even with config validation skipped.
    pub fn table_type(&self) -> String {
        let err_msg = format!("{:?} is missing or invalid.", HudiTableConfig::TableType);
        self.hudi_configs
            .get(HudiTableConfig::TableType)
            .expect(&err_msg)
            .into()
    }

    /// Whether this is a merge-on-read table.
    ///
    /// # Panics
    ///
    /// Panics under the same condition as [`Self::table_type`].
    pub fn is_mor(&self) -> bool {
        self.table_type() == TableTypeValue::MergeOnRead.as_ref()
    }

    /// Whether a read with `options` may skip file groups with secondary indexes.
    fn uses_secondary_index(&self, options: &ReadOptions) -> crate::Result<bool> {
        let config = HudiReadConfig::UseSecondaryIndex;
        if options.hudi_options.contains_key(config.as_ref()) {
            return Ok(config.parse_value(&options.hudi_options)?.into());
        }
        Ok(self.hudi_configs.get_or_default(config).into())
    }

    /// Resolve the timeline holes resolution policy for an incremental read.
    /// Per-read `options.hudi_options` override table-level configs; invalid
    /// values fail rather than falling back to the default.
    fn timeline_holes_resolution_policy(
        &self,
        options: &ReadOptions,
    ) -> Result<TimelineHolesResolutionPolicy> {
        let config = HudiReadConfig::TimelineHolesResolutionPolicy;
        if let Some(raw) = options.hudi_options.get(config.as_ref()) {
            return Ok(raw.parse::<TimelineHolesResolutionPolicy>()?);
        }
        let value: String = self
            .hudi_configs
            .try_get(config)?
            .map(String::from)
            .unwrap_or_else(|| {
                TimelineHolesResolutionPolicy::default()
                    .as_ref()
                    .to_string()
            });
        Ok(value.parse::<TimelineHolesResolutionPolicy>()?)
    }

    fn is_base_file_only(&self, options: &ReadOptions) -> crate::Result<bool> {
        Ok(!self.is_mor() || options.is_read_optimized()?)
    }

    /// The timezone of the timeline's instant times (`hoodie.table.timeline.timezone`): `utc` or
    /// `local`, and `local` when the config is unset, as in Java. [`Table::create`] records
    /// `local` unless that config is passed with [`TableCreateBuilder::with_option`].
    pub fn timezone(&self) -> String {
        self.hudi_configs
            .get_or_default(HudiTableConfig::TimelineTimezone)
            .into()
    }

    /// Get the latest Avro schema string of the table, without Hudi meta fields (`_hoodie_*`).
    ///
    /// The implementation looks for the schema in the following order:
    /// 1. Timeline commit metadata.
    /// 2. `hoodie.properties` file's [HudiTableConfig::CreateSchema].
    pub async fn get_schema_in_avro_str(&self) -> Result<String> {
        boxed(self.get_schema_in_avro_str_inner(false)).await
    }

    /// Get the latest Avro schema string of the table, with Hudi meta fields (`_hoodie_*`)
    /// prepended.
    pub async fn get_schema_in_avro_str_with_meta_fields(&self) -> Result<String> {
        boxed(self.get_schema_in_avro_str_inner(true)).await
    }

    async fn get_schema_in_avro_str_inner(&self, includes_meta_fields: bool) -> Result<String> {
        if includes_meta_fields {
            resolve_avro_schema_with_meta_fields(self).await
        } else {
            resolve_avro_schema(self).await
        }
    }

    /// Get the latest [arrow_schema::Schema] of the table, without Hudi meta fields
    /// (`_hoodie_*`).
    ///
    /// The implementation looks for the schema in the following order:
    /// 1. Timeline commit metadata.
    /// 2. Base file schema.
    /// 3. `hoodie.properties` file's [HudiTableConfig::CreateSchema].
    pub async fn get_schema(&self) -> Result<Schema> {
        boxed(self.get_schema_inner(false)).await
    }

    /// Get the latest [arrow_schema::Schema] of the table, with Hudi meta fields (`_hoodie_*`)
    /// prepended.
    pub async fn get_schema_with_meta_fields(&self) -> Result<Schema> {
        boxed(self.get_schema_inner(true)).await
    }

    /// The schema of the batches [`Self::read`] and [`Self::read_stream`] return for
    /// `options`, known before any row is read.
    ///
    /// It is the table's current schema, or for a snapshot read as of a timestamp or
    /// version the schema of the last commit that read includes, with the `_hoodie_*`
    /// meta fields in front when the table populates them, narrowed to
    /// `options.projection` in its order. A read
    /// that matches no rows returns no batches, so this is where its caller finds the
    /// columns. A table with no completed commit and no create schema has no columns
    /// yet, and its read schema is empty whatever the projection, as its read returns
    /// no batches.
    ///
    /// This holds for file group reader version 2, the default. With
    /// `hoodie.read.file.group.reader.version=1` a read can return a base file's own
    /// columns instead.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::Schema`] when `options.projection` names a column the
    /// table's schema does not have, as the read itself does.
    pub async fn get_read_schema(&self, options: &ReadOptions) -> Result<Schema> {
        let time_travel = options.query_type()? == QueryType::Snapshot
            && (options.as_of_timestamp().is_some() || options.as_of_version.is_some());
        let schema_instants = if time_travel {
            self.schema_instants(&boxed(self.prepare_reader_options(options)).await?)?
        } else {
            Vec::new()
        };
        let schema = match boxed(self.data_schema_for_read_at(&schema_instants)).await {
            Ok(schema) => schema,
            Err(CoreError::SchemaNotFound(_))
                if self.timeline.get_latest_commit_time_as_option().is_none() =>
            {
                return Ok(Schema::empty());
            }
            Err(e) => return Err(e),
        };
        let empty = RecordBatch::new_empty(Arc::new(schema));
        let projected = project_batch_by_names(empty, options.projection.as_deref())?;
        Ok(Arc::unwrap_or_clone(projected.schema()))
    }

    /// The schema a file slice's records actually carry.
    ///
    /// Meta fields are only in the data when the table populates them; handing
    /// a reader a schema that names columns the files do not have fails the
    /// evolution step rather than helping it.
    pub(crate) async fn data_schema_for_read(&self) -> Result<Schema> {
        let populates_meta_fields: bool = self
            .hudi_configs
            .get_or_default(HudiTableConfig::PopulatesMetaFields)
            .into();
        self.get_schema_inner(populates_meta_fields).await
    }

    /// The commits a time-travel read takes its schema from: those `prepared`
    /// includes, oldest first. The last one that has a schema gives it, see
    /// [`Self::data_schema_at`].
    ///
    /// Empty means the table's current schema: for a read that is not a time-travel
    /// snapshot, one that includes the latest commit, and one from before the active
    /// timeline, whose commits are archived.
    fn schema_instants(&self, prepared: &ReadOptions) -> Result<Vec<Instant>> {
        if prepared.query_type()? != QueryType::Snapshot || prepared.as_of_timestamp().is_none() {
            return Ok(Vec::new());
        }
        let Some(timestamp) = prepared.end_timestamp() else {
            return Ok(Vec::new());
        };
        let instants = match prepared
            .hudi_options
            .get(HudiInternalConfig::AsOfVersion.as_ref())
        {
            Some(version) => self
                .timeline_as_of_version(version)?
                .1
                .get_completed_instants_at_or_before(timestamp)?,
            None => self
                .timeline
                .get_completed_instants_at_or_before(timestamp)?,
        };
        if instants.last() == self.timeline.completed_commits.last() {
            return Ok(Vec::new());
        }
        Ok(instants)
    }

    /// The table's data schema as of the last of `instants`, or its current one
    /// when there are none, without Hudi meta fields.
    ///
    /// A commit can record no schema and have no data file to take it from, as
    /// one that only drops partitions. The commits before it are then tried,
    /// latest first, then the create schema, then the current schema. A commit
    /// whose metadata cannot be read is an error.
    async fn data_schema_at(&self, instants: &[Instant]) -> Result<Schema> {
        if instants.is_empty() {
            return self.get_schema().await;
        }
        for instant in instants.iter().rev() {
            if let Some(schema) = self.timeline.get_schema_at(instant).await? {
                return Ok(schema.as_ref().clone());
            }
        }
        match resolve_data_schema_from_create_schema(self) {
            Err(CoreError::SchemaNotFound(_)) => self.get_schema().await,
            resolved => resolved,
        }
    }

    /// [`Self::data_schema_for_read`] as of the last of `instants`, or the current one
    /// when there are none.
    async fn data_schema_for_read_at(&self, instants: &[Instant]) -> Result<Schema> {
        if instants.is_empty() {
            return self.data_schema_for_read().await;
        }
        let schema = self.data_schema_at(instants).await?;
        let populates_meta_fields: bool = self
            .hudi_configs
            .get_or_default(HudiTableConfig::PopulatesMetaFields)
            .into();
        if populates_meta_fields {
            prepend_meta_fields(Arc::new(schema))
        } else {
            Ok(schema)
        }
    }

    async fn get_schema_inner(&self, includes_meta_fields: bool) -> Result<Schema> {
        if includes_meta_fields {
            resolve_schema(self).await
        } else {
            resolve_data_schema(self).await
        }
    }

    /// Get the latest partition [arrow_schema::Schema] of the table.
    ///
    /// For metadata tables, returns a schema with a single `partition` field
    /// typed as [arrow_schema::DataType::Utf8], since metadata tables use a single partition
    /// column to identify partitions like "files", "column_stats", etc.
    ///
    /// For regular tables, returns the partition fields with their actual data types
    /// derived from the table schema.
    pub async fn get_partition_schema(&self) -> Result<Schema> {
        if let Some(schema) = self.partition_path_schema()? {
            return Ok(schema);
        }

        let schema = self.get_schema().await?;
        project_partition_schema(&schema, &self.partition_field_names()?)
    }

    fn partition_path_schema(&self) -> Result<Option<Schema>> {
        Ok(self
            .partition_path_field()?
            .map(|field| Schema::new(vec![Field::new(field, DataType::Utf8, false)])))
    }

    /// The single string field a table partitions by when its partition path
    /// is not a projection of data columns.
    fn partition_path_field(&self) -> Result<Option<&'static str>> {
        if self.is_metadata_table() {
            return Ok(Some(METADATA_TABLE_PARTITION_FIELD));
        }

        // Timestamp-based keygen: the source field is transformed into partition path
        // strings, so use a single _hoodie_partition_path field.
        if is_timestamp_based_keygen(&self.hudi_configs)? {
            return Ok(Some(MetaField::PartitionPath.as_ref()));
        }

        Ok(None)
    }

    /// The names of the [`Self::get_partition_schema`] fields, which need no
    /// read of the table schema.
    fn partition_field_names(&self) -> Result<Vec<String>> {
        Ok(match self.partition_path_field()? {
            Some(field) => vec![field.to_string()],
            None => self.hudi_configs.get_or_default(PartitionFields).into(),
        })
    }

    /// Get the [Timeline] of the table.
    pub fn get_timeline(&self) -> &Timeline {
        &self.timeline
    }

    /// The completed commits on the active timeline, newest version first, at
    /// most `limit` of them, each with totals from its commit metadata.
    ///
    /// Every commit, deltacommit and replacecommit is listed, compactions and
    /// clustering included, as Java's `show_commits` procedure lists the
    /// commits timeline (`BaseTimelineV2.getCommitsTimeline`). Each is a
    /// version a snapshot can be read as of
    /// ([`ReadOptions::with_as_of_version`]), version 0 being the first commit;
    /// see [`Self::commits_in_version_order`] for how they are numbered. A
    /// table with archived commits has no count of the commits before its
    /// active timeline, so its entries carry no version.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::CommitMetadata`] when a commit's metadata cannot be parsed.
    pub async fn get_history(&self, limit: Option<usize>) -> Result<Vec<HistoryEntry>> {
        boxed(self.get_history_inner(limit)).await
    }

    async fn get_history_inner(&self, limit: Option<usize>) -> Result<Vec<HistoryEntry>> {
        let archived = self.timeline.has_archived_instants().await?;
        let (commits, numbered) = self.commits_in_version_order();
        let numbered = if archived { 0 } else { numbered };
        let newest: Vec<(usize, &Instant)> = commits
            .into_iter()
            .enumerate()
            .rev()
            .take(limit.unwrap_or(usize::MAX))
            .collect();
        bounded_in_order(
            &newest,
            TIMELINE_READ_CONCURRENCY,
            |(version, instant)| async move {
                let metadata = self.timeline.get_instant_metadata(instant).await?;
                let metadata = HoodieCommitMetadata::from_json_map(&metadata)?;
                Ok(HistoryEntry::new(
                    (*version < numbered).then_some(*version),
                    instant,
                    &metadata,
                ))
            },
        )
        .await
    }

    /// The completed commits on the active timeline in version order, and how
    /// many of them, from the first, carry a version.
    ///
    /// Timeline layout 2 numbers commits by completion time, so a commit that
    /// completes after a later-requested one, such as an async compaction,
    /// takes the next version and no earlier version moves. Layout 1 records no
    /// completion times, so it numbers commits by requested time, and only
    /// those requested before the earliest pending instant: once that instant
    /// completes it sorts below every commit requested after it.
    fn commits_in_version_order(&self) -> (Vec<&Instant>, usize) {
        let mut commits: Vec<&Instant> = self.timeline.completed_commits.iter().collect();
        if self.timeline.is_layout_two() {
            commits.sort_by_key(|&commit| {
                let completed = commit.completion_time.as_deref();
                (
                    completed.unwrap_or(&commit.requested_time),
                    commit.requested_time.as_str(),
                )
            });
            let count = commits.len();
            return (commits, count);
        }
        let numbered = match self.timeline.earliest_pending_instant() {
            Some(pending) => commits.partition_point(|c| c.requested_time.as_str() < pending),
            None => commits.len(),
        };
        (commits, numbered)
    }

    /// The version `value`, the [`HudiInternalConfig::AsOfVersion`] option,
    /// names, and the timeline with only the commits up to it, numbered as
    /// [`Self::commits_in_version_order`] numbers them, counted as completed.
    ///
    /// Only [`Self::resolve_as_of_version`] sets the option, after checking
    /// that the version exists, and [`Self::prepare_reader_options`] drops a
    /// caller's, so the error marks a broken invariant, not a caller's mistake.
    fn timeline_as_of_version(&self, value: &str) -> Result<(usize, Timeline)> {
        let (commits, _) = self.commits_in_version_order();
        let version = value
            .parse::<usize>()
            .ok()
            .filter(|version| *version < commits.len())
            .ok_or_else(|| {
                CoreError::InvalidValue(format!(
                    "{}={value} names no version of this table",
                    HudiInternalConfig::AsOfVersion.as_ref()
                ))
            })?;
        let kept: HashSet<&str> = commits[..=version]
            .iter()
            .map(|commit| commit.requested_time.as_str())
            .collect();
        let completed = self
            .timeline
            .completed_commits
            .iter()
            .filter(|commit| kept.contains(commit.requested_time.as_str()))
            .cloned()
            .collect();
        Ok((version, self.timeline.with_completed_commits(completed)))
    }

    /// Get the [FileSlice]s the read targets, dispatching on `options.query_type`.
    ///
    /// - [`QueryType::Snapshot`]: returns slices visible at `options.as_of_timestamp`,
    ///   defaulting to the latest commit. `options.filters` drive both partition
    ///   pruning and file-level stats pruning (when min/max stats are available).
    /// - [`QueryType::Incremental`]: returns slices changed in
    ///   (`options.start_timestamp`, `options.end_timestamp`], defaulting to earliest
    ///   and latest respectively. `options.filters` drive partition pruning only;
    ///   data-column filters do not prune files at planning time.
    ///
    /// Slices are returned in (partition path, file id) order. Returns an empty
    /// vector when the table has no commits.
    ///
    /// To bucket the result for parallel reads, use
    /// [`crate::util::collection::split_into_chunks`] or your engine's preferred
    /// partitioning policy.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::Unsupported`] when the read reaches a file slice whose base file is
    /// still a METADATA_ONLY bootstrap skeleton.
    /// Returns [`CoreError::MetadataTable`] when this is a metadata table opened as a table;
    /// read its partitions with [`Self::read_metadata_table_partition_arrow`] on the data table.
    pub async fn get_file_slices(&self, options: &ReadOptions) -> Result<Vec<FileSlice>> {
        let table = self.for_read(options)?;
        let file_slices = boxed(table.plan_file_slices_with(options, FileStats::Estimate)).await?;
        refuse_bootstrap_skeletons(&self.hudi_configs, &file_slices)?;
        Ok(file_slices)
    }

    /// [`Self::get_file_slices`] without the bootstrap skeleton refusal, for write
    /// planning: a write refuses a bootstrapped table before it fences an instant.
    /// It leaves out the file size and row count estimates, which no write
    /// reads, and with them the read of the sampled footer.
    pub(crate) async fn plan_file_slices(&self, options: &ReadOptions) -> Result<Vec<FileSlice>> {
        self.plan_file_slices_with(options, FileStats::Skip).await
    }

    async fn plan_file_slices_with(
        &self,
        options: &ReadOptions,
        file_stats: FileStats,
    ) -> Result<Vec<FileSlice>> {
        let prepared = self.prepare_reader_options(options).await?;
        let base_file_only = self.is_base_file_only(&prepared)?;
        match prepared.query_type()? {
            QueryType::Snapshot => {
                let Some(timestamp) = prepared.end_timestamp() else {
                    return Ok(Vec::new());
                };
                self.get_snapshot_file_slices(&prepared, timestamp, base_file_only, file_stats)
                    .await
            }
            QueryType::Incremental => {
                let (Some(start), Some(end)) =
                    (prepared.start_timestamp(), prepared.end_timestamp())
                else {
                    return Ok(Vec::new());
                };
                self.get_file_slices_between_inner(
                    start,
                    end,
                    Self::incremental_window_end(&prepared)?,
                    &prepared.filters,
                    base_file_only,
                )
                .await
            }
        }
    }

    /// Stream file slices targeted by a read, in unspecified order.
    ///
    /// Storage-backed snapshot reads find all partitions before the first slice, as
    /// [`Self::get_file_slices`] does, then limit concurrent partition listings.
    /// Dropping the stream drops outstanding partition futures.
    /// Metadata-backed reads and reads as of a version use the same materialized plan
    /// as [`Self::get_file_slices`], to preserve index semantics and the version's
    /// commits. Incremental reads retain the touched file IDs.
    ///
    /// # Example
    /// ```ignore
    /// use futures::TryStreamExt;
    /// use hudi::table::ReadOptions;
    ///
    /// let mut slices = table.get_file_slices_stream(&ReadOptions::new()).await?;
    /// while let Some(slice) = slices.try_next().await? {
    ///     schedule(slice);
    /// }
    /// ```
    pub async fn get_file_slices_stream(
        &self,
        options: &ReadOptions,
    ) -> Result<futures::stream::BoxStream<'static, Result<FileSlice>>> {
        let table = self.for_read(options)?;
        boxed(table.get_file_slices_stream_inner(options)).await
    }

    async fn get_file_slices_stream_inner(
        &self,
        options: &ReadOptions,
    ) -> Result<futures::stream::BoxStream<'static, Result<FileSlice>>> {
        use futures::{StreamExt, TryStreamExt, stream};

        if self.is_metadata_table_enabled() || options.as_of_version.is_some() {
            return Ok(
                stream::iter(self.get_file_slices(options).await?.into_iter().map(Ok)).boxed(),
            );
        }
        let prepared = self.prepare_reader_options(options).await?;
        let base_file_only = self.is_base_file_only(&prepared)?;
        let Some(timestamp) = prepared.end_timestamp() else {
            return Ok(stream::empty().boxed());
        };
        let incremental = prepared.query_type()? == QueryType::Incremental;
        if incremental && prepared.start_timestamp().is_none() {
            return Ok(stream::empty().boxed());
        }
        if !incremental && prepared.as_of_timestamp().is_some() {
            self.timeline
                .validate_timestamp_as_of(timestamp, None)
                .await?;
        }
        self.ensure_readable_schema_history().await?;
        let estimator = self.get_or_init_estimator(timestamp).await;
        let (timeline_view, touched) = if incremental {
            let timeline = self
                .timeline
                .as_of_completion_time(Self::incremental_window_end(&prepared)?)?;
            let groups = timeline
                .get_file_groups_between(prepared.start_timestamp(), Some(timestamp), estimator)
                .await?;
            let mut touched: HashMap<String, HashSet<String>> = HashMap::new();
            for group in groups {
                touched
                    .entry(group.partition_path)
                    .or_default()
                    .insert(group.file_id);
            }
            (timeline.create_view_as_of(timestamp).await?, Some(touched))
        } else {
            (self.timeline.create_view_as_of(timestamp).await?, None)
        };
        let filters = &prepared.filters;
        let schema_instants = self.schema_instants(&prepared)?;
        let data_schema = self.data_schema_at(&schema_instants).await?;
        let partition_schema = match self.partition_path_schema()? {
            Some(schema) => schema,
            None => project_partition_schema(&data_schema, &self.partition_field_names()?)?,
        };
        let table_schema = prepend_meta_fields(Arc::new(data_schema))?;
        validate_fields_against_schemas(filters, [&table_schema, &partition_schema])?;

        let partition_pruner =
            PartitionPruner::new(filters, &partition_schema, self.hudi_configs.as_ref())?;
        // Base-file footer stats cannot exclude records introduced by MOR logs.
        let file_pruner = if base_file_only {
            FilePruner::new(filters, &table_schema, &partition_schema)?
        } else {
            FilePruner::empty()
        };
        let slices = self
            .file_system_view
            .get_file_slices_stream(
                partition_pruner,
                file_pruner,
                table_schema,
                Arc::new(timeline_view),
                estimator.cloned(),
                base_file_only,
            )
            .await?;
        let configs = self.hudi_configs.clone();
        Ok(slices
            .try_filter(move |slice| {
                futures::future::ready(
                    (!base_file_only || slice.base_file.is_some())
                        && touched.as_ref().is_none_or(|groups| {
                            groups
                                .get(&slice.partition_path)
                                .is_some_and(|ids| ids.contains(slice.file_id()))
                        }),
                )
            })
            .and_then(move |mut slice| {
                if base_file_only {
                    slice.log_files.clear();
                }
                futures::future::ready(
                    refuse_bootstrap_skeletons(&configs, std::slice::from_ref(&slice))
                        .map(|()| slice),
                )
            })
            .boxed())
    }

    /// The file slices a snapshot read at `timestamp` plans, after refusing an
    /// explicit `as_of_timestamp` the cleaner has cleaned (see
    /// [`Timeline::validate_timestamp_as_of`]). A read with no `as_of_timestamp`
    /// targets the latest commit, which a clean always retains, so it skips
    /// reading the clean metadata.
    ///
    /// A read as of a version plans on exactly the commits up to it in version
    /// order, which on layout 2 can leave out a commit requested before
    /// `timestamp`. Such a read needs the file slices from before that commit,
    /// which a clean retaining from after it may have deleted, and the
    /// record-level index already reflects it, so the clean bound moves down to
    /// it and the index is not used.
    async fn get_snapshot_file_slices(
        &self,
        prepared: &ReadOptions,
        timestamp: &str,
        base_file_only: bool,
        file_stats: FileStats,
    ) -> Result<Vec<FileSlice>> {
        let (version, planning) = match prepared
            .hudi_options
            .get(HudiInternalConfig::AsOfVersion.as_ref())
        {
            Some(value) => {
                let (version, planning) = self.timeline_as_of_version(value)?;
                (Some(version), Some(planning))
            }
            None => (None, None),
        };
        let left_out = planning
            .as_ref()
            .and_then(|planning| self.timeline.earliest_commit_left_out_of(planning));
        if prepared.as_of_timestamp().is_some() {
            // The cleaner keeps each file group's newest slice from before its
            // earliest commit to retain, so a read missing only `commit` needs
            // that commit to be no earlier than the one retained.
            let bound = match left_out {
                Some(commit) if commit < timestamp => commit,
                _ => timestamp,
            };
            self.timeline
                .validate_timestamp_as_of(bound, left_out)
                .await
                .map_err(|e| match (e, version) {
                    (CoreError::InvalidValue(message), Some(version)) => {
                        let left_out = match left_out {
                            Some(commit) if bound != timestamp => format!(
                                " It leaves out commit {commit}, which was requested before \
                                 it and completed no earlier than it, so it needs the file \
                                 slices from before that commit."
                            ),
                            _ => String::new(),
                        };
                        CoreError::InvalidValue(format!(
                            "Cannot read as of version {version}.{left_out} {message}"
                        ))
                    }
                    (e, _) => e,
                })?;
        }
        let key_lookup = match left_out {
            Some(_) => KeyLookup::Skip,
            None => KeyLookup::UseIndex {
                secondary: self.uses_secondary_index(prepared)?,
            },
        };
        let schema_instants = self.schema_instants(prepared)?;
        self.get_file_slices_inner(
            planning.as_ref().unwrap_or(&self.timeline),
            key_lookup,
            timestamp,
            &prepared.filters,
            base_file_only,
            file_stats,
            &schema_instants,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn get_file_slices_inner(
        &self,
        timeline: &Timeline,
        key_lookup: KeyLookup,
        timestamp: &str,
        filters: &[Filter],
        base_file_only: bool,
        file_stats: FileStats,
        schema_instants: &[Instant],
    ) -> Result<Vec<FileSlice>> {
        // The schema history check lists storage on its own, so it runs while
        // the plan reads. Its refusal names the real reason a plan of such a
        // table can fail, so it is reported ahead of the plan's own error, and
        // as soon as it is known: it drops the plan still in flight.
        let ((), file_slices) = futures::try_join!(self.ensure_readable_schema_history(), async {
            Ok(Box::pin(self.get_file_slices_in_view(
                timestamp,
                timeline.create_view_as_of(timestamp),
                filters,
                base_file_only,
                key_lookup,
                file_stats,
                schema_instants,
            ))
            .await)
        })?;
        file_slices
    }

    /// The file slices the timeline view as of `timestamp` sees, pruned by
    /// `filters`, and narrowed by the record-level index when `key_lookup`
    /// allows it.
    ///
    /// `timeline_view` resolves to that view. It is a future so that building
    /// the view overlaps the metadata table open and the schema reads.
    ///
    /// Callers box this future: inlined, a read's future nests deep enough that
    /// a caller awaiting it inside its own async code exceeds rustc's default
    /// recursion limit when computing the future's layout.
    #[allow(clippy::too_many_arguments)]
    async fn get_file_slices_in_view<V: Borrow<TimelineView>>(
        &self,
        timestamp: &str,
        timeline_view: impl Future<Output = Result<V>>,
        filters: &[Filter],
        base_file_only: bool,
        key_lookup: KeyLookup,
        file_stats: FileStats,
        schema_instants: &[Instant],
    ) -> Result<Vec<FileSlice>> {
        // A plan of the whole table that an earlier plan of this snapshot read
        // the metadata table for reuses what it read.
        let cached = self.cached_metadata_snapshot();
        // Whether the plan reuses `cached`, as far as is known before the schemas
        // resolve: no filter can prune partitions. The partition pruner binds
        // only the declared partition fields, and `_hoodie_partition_path` under
        // a timestamp-based key generator. It implies `whole_table` below, so a
        // plan that skips opening the metadata table here never needs it.
        let reuses_cached = cached.is_some()
            && (!is_table_partitioned(&self.hudi_configs).unwrap_or(true) || {
                let partition_fields: Vec<String> =
                    self.hudi_configs.get_or_default(PartitionFields).into();
                !filters.iter().any(|f| {
                    f.field == MetaField::PartitionPath.as_ref()
                        || partition_fields.contains(&f.field)
                })
            });
        let plan = async {
            // The metadata table opens on reads of its own, so it opens while the
            // timeline view and the schemas are read.
            let metadata_table = async {
                if reuses_cached {
                    return (None, MetadataPartitionListings::default());
                }
                futures::join!(
                    self.open_metadata_table_for_plan(),
                    self.list_metadata_partitions_for_plan(filters, base_file_only)
                )
            };
            let resolved = async {
                let schemas = async {
                    let path_schema = self.partition_path_schema()?;
                    // Both planning schemas come from one read of the commit metadata.
                    let data_schema = self.data_schema_at(schema_instants).await?;
                    let partition_schema = match path_schema {
                        Some(schema) => schema,
                        None => {
                            project_partition_schema(&data_schema, &self.partition_field_names()?)?
                        }
                    };
                    // Validate against the meta-inclusive schema so filters on Hudi
                    // meta fields (e.g. `_hoodie_record_key`) are accepted — those
                    // columns are present in returned batches and the row-level mask
                    // applies them. The pruners are tolerant of meta-field filters:
                    // PartitionPruner ignores non-partition columns, and FilePruner
                    // skips columns without stats.
                    let table_schema = prepend_meta_fields(Arc::new(data_schema))?;
                    Ok::<_, CoreError>((partition_schema, table_schema))
                };
                let (timeline_view, (partition_schema, table_schema)) =
                    futures::try_join!(timeline_view, schemas)?;
                validate_fields_against_schemas(filters, [&table_schema, &partition_schema])?;
                Ok::<_, CoreError>((timeline_view, partition_schema, table_schema))
            };
            // A failure here drops the metadata table open still in flight.
            let ((timeline_view, partition_schema, table_schema), (metadata_table, listings)) =
                futures::try_join!(resolved, async { Ok(metadata_table.await) })?;

            let partition_pruner =
                PartitionPruner::new(filters, &partition_schema, self.hudi_configs.as_ref())?;

            // File-level stats pruning using base file Parquet footers is only safe
            // when log files cannot introduce records that contradict the base file's
            // min/max stats — i.e., COW tables or MOR read-optimized mode.
            let file_pruner = if base_file_only {
                FilePruner::new(filters, &table_schema, &partition_schema)?
            } else {
                FilePruner::empty()
            };

            let whole_table =
                !partition_pruner.is_table_partitioned() || partition_pruner.is_empty();
            let metadata = match (cached, metadata_table) {
                (Some(snapshot), _) if whole_table => Some((snapshot, None)),
                (_, Some(mdt)) => {
                    self.read_metadata_snapshot(
                        mdt,
                        listings,
                        &partition_pruner,
                        &file_pruner,
                        whole_table,
                    )
                    .await?
                }
                (_, None) => None,
            };
            Ok::<_, CoreError>((
                timeline_view,
                table_schema,
                partition_pruner,
                file_pruner,
                metadata,
            ))
        };

        // Estimator-backed metadata enrichment is used by both MDT-backed loading
        // and fallback storage listing. Its footer read depends on nothing the
        // plan reads, so it runs alongside it.
        let ((timeline_view, table_schema, partition_pruner, file_pruner, metadata), estimator) =
            futures::try_join!(plan, async {
                Ok(match file_stats {
                    FileStats::Estimate => self.get_or_init_estimator(timestamp).await,
                    FileStats::Skip => None,
                })
            })?;
        let metadata_listing = metadata.as_ref().map(|(snapshot, column_stats)| {
            crate::table::fs_view::MetadataListing {
                table: &snapshot.table,
                valid_instants: &snapshot.valid_instants,
                files: &snapshot.files,
                column_stats: column_stats.as_ref(),
            }
        });

        let mut file_slices = self
            .file_system_view
            .get_file_slices(
                &partition_pruner,
                &file_pruner,
                &table_schema,
                timeline_view.borrow(),
                metadata_listing,
                estimator,
                base_file_only,
            )
            .await?;

        // The index describes merged rows, which a read-optimized read of a
        // merge-on-read table does not see.
        let read_optimized = base_file_only && self.is_mor();
        let located = if let KeyLookup::UseIndex { secondary } = key_lookup
            && !read_optimized
        {
            let valid_instants = metadata
                .as_ref()
                .map(|(snapshot, _)| &snapshot.valid_instants);
            match self
                .file_groups_for_record_keys(filters, timestamp, &table_schema, valid_instants)
                .await
            {
                Some(located) => Some((located, false)),
                None if secondary => self
                    .file_groups_for_indexed_values(
                        filters,
                        timestamp,
                        &table_schema,
                        valid_instants,
                        file_slices.len(),
                    )
                    .await
                    .map(|located| (located, true)),
                None => None,
            }
        } else {
            None
        };
        if let Some((mut located, by_value)) = located {
            // A secondary index covers every partition, the plan only the ones
            // that the filters leave.
            if by_value {
                located.retain(|(partition, _)| partition_pruner.should_include(partition));
            }
            let planned: HashSet<(&str, &str)> = file_slices
                .iter()
                .map(|fs| (fs.partition_path.as_str(), fs.file_id()))
                .collect();
            let missing: Vec<(&str, &str)> = located
                .iter()
                .map(|(partition, file_id)| (partition.as_str(), file_id.as_str()))
                .filter(|group| !planned.contains(group))
                .collect();
            // A file group that the index names and this plan lacks leaves the plan
            // as it is: another filter rules it out, or the index disagrees with
            // the snapshot. In the first case a repeated record key can still have
            // a row in a file group that the record index does not name.
            //
            // A read that asked for secondary indexes accepts missing such rows, so
            // there it is enough that the snapshot lists the file group, and only
            // statistics ruled it out.
            let agrees = missing.is_empty()
                || (by_value
                    && !file_pruner.is_empty()
                    && metadata.as_ref().is_some_and(|(snapshot, _)| {
                        self.file_system_view
                            .lists_file_groups(&snapshot.files, timeline_view.borrow(), &missing)
                            .unwrap_or(false)
                    }));
            if agrees {
                file_slices.retain(|fs| {
                    located.contains(&(fs.partition_path.clone(), fs.file_id().to_string()))
                });
            }
        }

        if base_file_only {
            // A log-only slice has no base file to read.
            file_slices.retain(|fs| fs.base_file.is_some());
            for fs in &mut file_slices {
                fs.log_files.clear();
            }
        }
        Ok(file_slices)
    }

    /// The table version when a read of the commit at `timestamp` may use the
    /// record index: the latest commit on table version 8 or later, whose
    /// metadata table this reader can list.
    fn record_index_version_for_read(&self, filters: &[Filter], timestamp: &str) -> Option<isize> {
        if filters.is_empty()
            || !self.is_metadata_table_enabled()
            || !crate::index::is_record_index_enabled(self)
            || self.timeline.get_latest_commit_time_as_option() != Some(timestamp)
        {
            return None;
        }
        let version: isize = self
            .hudi_configs
            .try_get(HudiTableConfig::TableVersion)
            .ok()
            .flatten()
            .map(Into::into)?;
        (version >= 8).then_some(version)
    }

    /// The file groups that hold the values `filters` ask for in columns with a
    /// secondary index, or `None` when the indexes cannot answer or would not
    /// narrow a plan of `planned_slices`.
    ///
    /// Only an equality or `IN` filter on a string column is a lookup: the index
    /// stores a value as text, which another type's filter value need not match.
    /// Otherwise as [`Self::file_groups_for_record_keys`]: anything the lookup
    /// cannot handle leaves the full scan in place, and the row-level mask still
    /// applies the filter.
    async fn file_groups_for_indexed_values(
        &self,
        filters: &[Filter],
        timestamp: &str,
        table_schema: &Schema,
        valid_instants: Option<&HashSet<String>>,
        planned_slices: usize,
    ) -> Option<HashSet<(String, String)>> {
        // Reading the only file slice costs no more than looking it up.
        if planned_slices <= 1 {
            return None;
        }
        self.record_index_version_for_read(filters, timestamp)?;
        if !filters
            .iter()
            .any(|filter| values_asked_for(filters, table_schema, &filter.field).is_some())
        {
            return None;
        }
        let located = async {
            let mut lookups = Vec::new();
            for index in crate::index::secondary_indexes(self).await? {
                if let Some(values) = values_asked_for(filters, table_schema, &index.column) {
                    lookups.push((index, values));
                }
            }
            crate::index::locate_file_groups_by_value(
                self,
                &lookups,
                planned_slices,
                timestamp,
                valid_instants,
            )
            .await
        };
        match located.await {
            Ok(located) => located,
            Err(e) => {
                log::warn!("secondary index lookup failed, reading every file slice: {e}");
                None
            }
        }
    }

    /// The file groups the record-level index names for the record keys
    /// `filters` ask for, or `None` when the index cannot answer.
    ///
    /// Only an equality or `IN` filter on the table's single string record key
    /// field (or on `_hoodie_record_key`) is a key lookup, and only for a read
    /// of the latest commit on table version 8 or later, whose metadata table
    /// this reader can list. Anything the lookup cannot handle, including an
    /// error, leaves the full scan in place; the row-level mask still applies
    /// the filter to whatever is read. `valid_instants` is the plan's
    /// metadata snapshot's, when it read the metadata table.
    async fn file_groups_for_record_keys(
        &self,
        filters: &[Filter],
        timestamp: &str,
        table_schema: &Schema,
        valid_instants: Option<&HashSet<String>>,
    ) -> Option<HashSet<(String, String)>> {
        use crate::expr::ExprOperator;
        use crate::keygen::{KeyGeneratorKind, key_generator_kind};

        let version = self.record_index_version_for_read(filters, timestamp)?;
        let key_fields: Vec<String> = self
            .hudi_configs
            .try_get(HudiTableConfig::RecordKeyFields)
            .ok()
            .flatten()
            .map(Into::into)?;
        let [key_field] = key_fields.as_slice() else {
            return None;
        };
        table_schema.field_with_name(key_field).ok()?;
        // A complex key generator stores a single-field key as `field:value`
        // from table version 9; below it the stored form depends on the writer
        // release, so the index cannot be asked.
        let prefixed = match key_generator_kind(&self.hudi_configs).ok()? {
            KeyGeneratorKind::Simple | KeyGeneratorKind::NonPartitioned => false,
            KeyGeneratorKind::Complex | KeyGeneratorKind::SparkSql if version >= 9 => true,
            _ => return None,
        };
        let by_field = values_asked_for(filters, table_schema, key_field).map(|values| {
            if prefixed {
                values
                    .into_iter()
                    .map(|value| format!("{key_field}:{value}"))
                    .collect()
            } else {
                values
            }
        });
        // A filter on a key of another type asks for a key that is not looked up.
        if by_field.is_none()
            && filters.iter().any(|filter| {
                filter.field == *key_field
                    && matches!(filter.operator, ExprOperator::Eq | ExprOperator::In)
            })
        {
            return None;
        }
        let by_meta_field = values_asked_for(filters, table_schema, MetaField::RecordKey.as_ref());
        let keys = match (by_field, by_meta_field) {
            (Some(a), Some(b)) => a.intersection(&b).cloned().collect(),
            (keys, None) | (None, keys) => keys?,
        };
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        match crate::index::locate_file_groups(self, &keys, timestamp, valid_instants).await {
            Ok(located) => located,
            Err(e) => {
                log::warn!("record index lookup failed, reading every file slice: {e}");
                None
            }
        }
    }

    /// `start_timestamp` and `end_timestamp` are the requested-time bounds
    /// [`Self::resolve_incremental_window`] derives; `window_end` is the window's
    /// end as the caller gave it.
    async fn get_file_slices_between_inner(
        &self,
        start_timestamp: &str,
        end_timestamp: &str,
        window_end: &str,
        filters: &[Filter],
        base_file_only: bool,
    ) -> Result<Vec<FileSlice>> {
        self.ensure_readable_schema_history().await?;
        // Seed the cached estimator from a sample base file at or before
        // end_timestamp so the file group builder can populate FileMetadata
        // (size, byte_size, num_records) on each base file.
        let estimator = self.get_or_init_estimator(end_timestamp).await;

        // The table as it stood when the window ended. A commit requested before
        // `end_timestamp` may complete after the window; the mask drops its
        // rows, so a slice built from its files loses the rows it rewrote, and
        // the file groups it replaces are still live.
        let timeline = self.timeline.as_of_completion_time(window_end)?;

        let file_groups = timeline
            .get_file_groups_between(Some(start_timestamp), Some(end_timestamp), estimator)
            .await?;

        // The commits in range say *which* file groups changed; they are not a
        // reliable source for the slices themselves. A delta commit that only
        // appends names no base file, and a commit that writes one does not know
        // about log files appended after it — so a slice assembled from range
        // metadata alone is missing either its base file or its newest logs.
        //
        // Read the slice that is live at the end of the range instead, exactly
        // as a snapshot read of `timeline` at `end_timestamp` would. The
        // commit-time mask then narrows its rows back to the window.
        let touched: HashSet<(&str, &str)> = file_groups
            .iter()
            .map(|file_group| {
                (
                    file_group.partition_path.as_str(),
                    file_group.file_id.as_str(),
                )
            })
            .collect();

        let timeline_view = timeline.create_view_as_of(end_timestamp).await?;
        let mut file_slices: Vec<FileSlice> = Box::pin(self.get_file_slices_in_view(
            end_timestamp,
            async { Ok(&timeline_view) },
            filters,
            base_file_only,
            KeyLookup::Skip,
            FileStats::Estimate,
            &[],
        ))
        .await?
        .into_iter()
        .filter(|slice| touched.contains(&(slice.partition_path.as_str(), slice.file_id())))
        .collect();

        if base_file_only {
            for fs in &mut file_slices {
                fs.log_files.clear();
            }
        }
        Ok(file_slices)
    }

    /// Create a [FileGroupReader] using the [Table]'s Hudi configs.
    ///
    /// `read_options.hudi_options` override table-level Hudi configs
    /// (last-writer-wins). `extra_storage_overrides` override table-level
    /// storage options (cloud credentials, endpoints, etc). On a table opened
    /// with [`TableBuilder::with_object_store`] they do not change where I/O
    /// goes: the reader still uses the injected store.
    ///
    /// When `read_options` is `Some`, timestamps are resolved into the
    /// `StartTimestamp` / `EndTimestamp` that [`FileGroupReader`] needs for
    /// log-scan bounds and commit-time filtering — the same normalization
    /// that [`Table::read`] performs internally.
    ///
    /// The returned reader also carries the table's data schema, current or as of
    /// the instant a time-travel snapshot reads, which is
    /// why this is async: resolving it reads the timeline. Without it a reader
    /// falls back to whatever schema the base file happens to carry, and a base
    /// file written before a column was widened or added would force newer
    /// records back into that older shape — wrong values, with no error. Only a
    /// caller with no timeline at all (the cxx bridge, which is handed paths) is
    /// left with that fallback; one handed the schema with its paths uses
    /// [`FileGroupReader::with_data_schema`]. A table with no completed commit
    /// and no create schema has no data schema yet; its reader carries none,
    /// and the table plans no file slice for it to read.
    ///
    /// Like a read, this refuses a table whose schema-on-read history renames
    /// a column or reuses a dropped column's name, and a metadata table opened
    /// as a table.
    pub async fn create_file_group_reader_with_options<S, K, V>(
        &self,
        read_options: Option<&ReadOptions>,
        extra_storage_overrides: S,
    ) -> Result<FileGroupReader>
    where
        S: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        self.refuse_metadata_table_read()?;
        let extra_storage_overrides: Vec<(String, String)> = extra_storage_overrides
            .into_iter()
            .map(|(k, v)| (k.as_ref().to_string(), v.into()))
            .collect();
        boxed(async move {
            self.ensure_readable_schema_history().await?;
            let (hudi_opts, schema_instants) = match read_options {
                Some(opts) => {
                    let prepared = self.prepare_reader_options(opts).await?;
                    let schema_instants = self.schema_instants(&prepared)?;
                    (prepared.hudi_options, schema_instants)
                }
                None => (HashMap::new(), Vec::new()),
            };
            let reader = self.build_file_group_reader(hudi_opts, extra_storage_overrides)?;
            self.finish_reader(reader, &schema_instants).await
        })
        .await
    }

    /// The reader a write takes current rows from.
    ///
    /// It always merges every log file. Settings on the table or handle that make
    /// a read skip log files or return them unmerged must not decide which rows a
    /// write keeps.
    pub(crate) async fn create_file_group_reader_for_write(&self) -> Result<FileGroupReader> {
        let options = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "false")
            .with_hudi_option(CONFIG_MERGE_TYPE, "payload_combine");
        self.create_file_group_reader_with_options(
            Some(&options),
            std::iter::empty::<(&str, String)>(),
        )
        .await
    }

    /// Carry this table's per-read state onto a freshly built reader.
    ///
    /// Every read path needs the same two steps, and a path performing only some
    /// of them fails silently rather than loudly: without the data schema an
    /// evolved table reads against the base file's, and without the gate inputs
    /// the log scan admits uncommitted blocks. Both return plausible rows. So the
    /// steps live here and each path calls this rather than repeating them.
    ///
    /// `schema_instants` is what [`Self::schema_instants`] gives for the read.
    async fn finish_reader(
        &self,
        mut reader: FileGroupReader,
        schema_instants: &[Instant],
    ) -> Result<FileGroupReader> {
        match self.data_schema_for_read_at(schema_instants).await {
            Ok(schema) => reader.set_data_schema(std::sync::Arc::new(schema)),
            // A table with no completed commit and no create schema has no
            // columns yet, and no file slice for the reader to read.
            Err(CoreError::SchemaNotFound(_))
                if self.timeline.get_latest_commit_time_as_option().is_none() => {}
            Err(e) => return Err(e),
        }
        // This table holds the timeline, so it can tell a committed instant from
        // one still inflight — the log-block scan cannot work that out from the
        // slice alone.
        if let Some(inputs) = self.completion_gate_inputs()? {
            reader.set_completion_gate_inputs(inputs);
        }
        Ok(reader)
    }

    /// Inputs for the log-block scan's completed/inflight gate, or `None` when
    /// this table does not need one.
    ///
    /// Mirrors Java `BaseHoodieLogRecordReader`, which runs the check only below
    /// table version 8 (`tableVersion.lesserThan(HoodieTableVersion.EIGHT)`).
    /// From version 8 the timeline records completion times, so a log file whose
    /// delta commit never completed is already dropped when the file slice is
    /// built, and asking again per block would be redundant. Below version 8
    /// there are no completion times to build a slice from, which leaves the
    /// block scan as the only place the question can be asked.
    ///
    /// So from version 8 the exclusion rests entirely on the log file's *name*
    /// carrying the delta commit that wrote it (`file_group::builder`). A table
    /// upgraded from version 6 would seem to break that, since a version-6
    /// writer names log files on the base instant — but the writer's upgrade
    /// closes it from the other side, two ways: it rolls back failed writes and
    /// compacts every log file into a new base file before bumping the version,
    /// and where the pending commit has completed commits after it, rollback is
    /// refused and the upgrade aborts rather than proceeding. Either way no
    /// version-6-named log file reaches a version-8 slice. Verified by running
    /// both paths on Spark 3.5.3 with Hudi 1.2.0-SNAPSHOT.
    fn completion_gate_inputs(&self) -> Result<Option<CompletionGateInputs>> {
        let table_version: isize = self
            .hudi_configs
            .try_get(HudiTableConfig::TableVersion)?
            .map(|v| v.into())
            .unwrap_or(6);
        Ok((table_version < 8).then(|| self.timeline.completion_gate_inputs()))
    }

    /// Build a reader for one of this table's own read paths, carrying the
    /// table's data schema for the read, see [`Self::schema_instants`].
    ///
    /// The three read paths all need the same two steps, and a path that
    /// performed only the first would read an evolved table with a stale schema —
    /// so they share this rather than repeating it.
    async fn reader_for_read_path(&self, prepared: &ReadOptions) -> Result<FileGroupReader> {
        let reader = self.build_file_group_reader(
            prepared.hudi_options.clone(),
            std::iter::empty::<(&str, &str)>(),
        )?;
        let schema_instants = self.schema_instants(prepared)?;
        self.finish_reader(reader, &schema_instants).await
    }

    async fn validate_variant_fields(
        &self,
        prepared: &ReadOptions,
        scan: &VariantScan,
    ) -> Result<()> {
        if scan.scalar.is_some() || !scan.predicates.is_empty() {
            let schema_instants = self.schema_instants(prepared)?;
            let schema = self.data_schema_at(&schema_instants).await?;
            if let Some((column, _)) = scan.projection() {
                schema
                    .field_with_name(column)?
                    .try_extension_type::<parquet::variant::VariantType>()?;
            }
            for predicate in &scan.predicates {
                predicate.validate_root(&schema)?;
            }
        }
        Ok(())
    }

    /// Convert caller-facing [`ReadOptions`] into the form that
    /// [`FileGroupReader`] expects: `AsOfTimestamp` resolved to
    /// `EndTimestamp` for snapshots; `StartTimestamp` / `EndTimestamp`
    /// defaults filled for incremental queries.
    async fn prepare_reader_options(&self, options: &ReadOptions) -> Result<ReadOptions> {
        self.refuse_metadata_table_read()?;
        if options
            .hudi_options
            .contains_key(crate::storage::reader::CONFIG_DFS_BUFFER_MAX_SIZE)
        {
            crate::storage::reader::stream_window_size(&HudiConfigs::new(&options.hudi_options))?;
        }
        let mut options = options.with_sanitized_timestamps();
        // Only `resolve_as_of_version` sets it.
        options
            .hudi_options
            .remove(HudiInternalConfig::AsOfVersion.as_ref());
        match options.query_type()? {
            QueryType::Snapshot => {
                let options = self.resolve_as_of_version(options).await?;
                if let Some(ts) = self.resolve_snapshot_timestamp(&options)? {
                    Ok(options.clone().with_end_timestamp(&ts))
                } else {
                    Ok(options)
                }
            }
            QueryType::Incremental => {
                let holes_policy = self.timeline_holes_resolution_policy(&options)?;
                // `_hoodie_commit_time` is the only record of which rows of a
                // rewritten file a commit changed. Java's `IncrementalRelationV1/V2`
                // and the MOR relations refuse it for the same reason.
                let Some((start, end)) = self.resolve_incremental_range(&options)? else {
                    crate::file_group::incremental::require_commit_metadata(&self.hudi_configs)?;
                    return Ok(options);
                };
                self.refuse_window_predating_active_timeline(&options, &start, &end)
                    .await?;
                self.resolve_incremental_window(options, &start, &end, holes_policy)
            }
        }
    }

    /// Turn an incremental window into the form the readers below need.
    ///
    /// Resolving this here rather than inside one read path is what keeps the
    /// direct read, `create_file_group_reader_with_options`, and the DataFusion
    /// scan on the same semantics — a caller assembling slices by hand used to get
    /// a different answer from `Table::read` for the same window.
    ///
    /// Three things come out of it:
    ///
    /// 1. The instant times the window admits, for the row-level mask. The window
    ///    may bound *completion* times while `_hoodie_commit_time` holds
    ///    *requested* times, so rows are matched by membership rather than by
    ///    comparing one against the other. See
    ///    [`HudiInternalConfig::IncrementalInstantTimes`].
    /// 2. Start/end bounds re-expressed over those commits' *requested* times.
    ///    Everything below the mask — which base file to open, which log blocks to
    ///    admit — is a requested-time decision, because that is what a file name
    ///    and a block header carry. The bounds prune base files and the exact
    ///    set filters log blocks before merging and rows after merging.
    /// 3. The window's end as given, for slice planning. See
    ///    [`HudiInternalConfig::IncrementalWindowEnd`].
    fn resolve_incremental_window(
        &self,
        options: ReadOptions,
        start: &str,
        end: &str,
        holes_policy: TimelineHolesResolutionPolicy,
    ) -> Result<ReadOptions> {
        // Timeline holes resolution applies only to timeline layout v1 (table
        // version 6), matching Spark's `IncrementalRelationV1`. Layout v2
        // (table version 8+) bounds completion times, so a commit that
        // finishes late falls into a later window without leaving a hole.
        let hollow_cutoff = if !self.timeline.is_layout_two() {
            if let Some(hollow_ts) = self.timeline.earliest_hollow_commit() {
                let key = HudiReadConfig::TimelineHolesResolutionPolicy.as_ref();
                match holes_policy {
                    TimelineHolesResolutionPolicy::Fail => {
                        return Err(CoreError::Timeline(format!(
                            "Found hollow commit '{hollow_ts}' before a completed commit. \
                             Set '{key}=BLOCK' to read completed commits before '{hollow_ts}'."
                        )));
                    }
                    TimelineHolesResolutionPolicy::Block => {
                        log::warn!(
                            "Found hollow commit '{hollow_ts}' with '{key}=BLOCK'; \
                             no data will be returned at or after '{hollow_ts}' until it completes."
                        );
                        Some(hollow_ts)
                    }
                }
            } else {
                None
            }
        } else {
            None
        };

        let mut admitted = self
            .timeline
            .get_completed_commits_in_range(Some(start), Some(end))?;
        if let Some(hollow_ts) = hollow_cutoff {
            let hollow_key = instant_time_sort_key(hollow_ts);
            admitted.retain(|instant| instant_time_sort_key(&instant.requested_time) < hollow_key);
        }

        let mut prepared = options
            .clone()
            .with_start_timestamp(start)
            .with_end_timestamp(end);
        crate::file_group::incremental::set_instants(
            &self.hudi_configs,
            &mut prepared.hudi_options,
            admitted
                .iter()
                .map(|instant| instant.requested_time.as_str()),
        )?;
        let window_end = match (hollow_cutoff, admitted.last()) {
            (Some(_), Some(last)) => last.requested_time.as_str(),
            _ => end,
        };
        prepared.hudi_options.insert(
            HudiInternalConfig::IncrementalWindowEnd
                .as_ref()
                .to_string(),
            window_end.to_string(),
        );
        if let (Some(first), Some(last)) = (admitted.first(), admitted.last()) {
            // The start bound is exclusive, so step below the earliest admitted
            // instant to keep it in range. `instant_time_minus_one` steps in the
            // time domain: the bound is read back by several consumers, and at
            // least one of them parses it as a date.
            prepared.hudi_options.insert(
                HudiReadConfig::StartTimestamp.as_ref().to_string(),
                instant_time_minus_one(&first.requested_time),
            );
            prepared.hudi_options.insert(
                HudiReadConfig::EndTimestamp.as_ref().to_string(),
                last.requested_time.clone(),
            );
        } else if hollow_cutoff.is_some() {
            // Blocked before the hollow commit with no completed commits left
            // in the window: clear bounds so slice planners return empty
            // instead of planning commits past the hole.
            prepared
                .hudi_options
                .remove(HudiReadConfig::StartTimestamp.as_ref());
            prepared
                .hudi_options
                .remove(HudiReadConfig::EndTimestamp.as_ref());
        }
        Ok(prepared)
    }

    /// The window end [`Self::resolve_incremental_window`] carries for slice
    /// planning.
    ///
    /// Errors on options that resolution did not produce. Their start and end
    /// timestamps are no substitute: once resolved they are requested times, and
    /// planning on them would translate the window twice.
    fn incremental_window_end(prepared: &ReadOptions) -> Result<&str> {
        let key = HudiInternalConfig::IncrementalWindowEnd.as_ref();
        prepared
            .hudi_options
            .get(key)
            .map(String::as_str)
            .ok_or_else(|| {
                CoreError::InvalidValue(format!(
                    "incremental read options carry no '{key}', so they were not resolved \
                     against the timeline"
                ))
            })
    }

    /// Build a [`FileGroupReader`] from already-resolved hudi options.
    fn build_file_group_reader<S, K, V>(
        &self,
        hudi_opts: HashMap<String, String>,
        extra_storage_overrides: S,
    ) -> Result<FileGroupReader>
    where
        S: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let mut storage_opts: HashMap<String, String> =
            HashMap::with_capacity(self.storage_options.len());
        for (k, v) in self.storage_options.iter() {
            storage_opts.insert(k.clone(), v.clone());
        }
        for (k, v) in extra_storage_overrides {
            storage_opts.insert(k.as_ref().to_string(), v.into());
        }
        FileGroupReader::new_with_overrides(
            Some(&self.storage),
            self.hudi_configs.clone(),
            hudi_opts,
            storage_opts,
        )
    }

    /// The scan's memory budget, when the table set one.
    ///
    /// Absent means `hoodie.read.file.slice.read.concurrency` stands on its own,
    /// which is the behaviour every existing table keeps.
    fn scan_max_memory_size(&self) -> Option<u64> {
        self.hudi_configs
            .try_get(HudiReadConfig::ScanMaxMemorySize)
            .ok()
            .flatten()
            .map(|v| -> usize { v.into() })
            .map(|v| v as u64)
    }

    /// How many file slices to read at once.
    ///
    /// `try_join_all` over every slice was unbounded, so a table with a thousand
    /// file groups issued a thousand concurrent reads and held a thousand merged
    /// batches at once — and under file group reader version 2 each of those also
    /// carries its own merge map and, on spill, its own RocksDB instance.
    ///
    /// The same budget derivation the DataFusion plan uses, so the two paths
    /// cannot budget a scan differently. Only the default ceiling differs: a
    /// `Table` read is the whole scan, with no caller dividing it into
    /// partitions, so it defaults to the available cores, while the DataFusion
    /// plan applies the config's own default per partition, where the partitions
    /// already spread the scan across cores. This is the **only** way to obtain a
    /// concurrency for a read: the raw `hoodie.read.file.slice.read.concurrency`
    /// lookup lives inside it rather than in a method of its own, so a read
    /// cannot reach the ceiling while bypassing the budget. A test can miss that
    /// bypass — one did — but a compile error cannot. One `Table` read is one partition's worth of
    /// work, so the budget is not divided further here — dividing twice would
    /// bound this path below what the caller asked for.
    ///
    /// Separated from the read so it can be asserted directly: it is a single
    /// call whose absence compiles perfectly, and the arithmetic behind it is
    /// tested elsewhere in isolation, which says nothing about whether anything
    /// calls it.
    fn bounded_read_concurrency(&self, file_slices: &[FileSlice]) -> usize {
        let cores = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
        self.bounded_read_concurrency_from_log_bytes(
            cores,
            file_slices.iter().map(FileSlice::log_size_bytes),
        )
    }

    /// [`Self::bounded_read_concurrency`] over a borrowed selection.
    ///
    /// The metadata read routes keys to a subset of a partition's slices, so it
    /// holds `&FileSlice` rather than owning them. The budget must see that
    /// subset, not the whole partition: routing a single key to one shard should
    /// admit on that shard's cost.
    ///
    /// Keeps the config's own default ceiling: these reads are polled on the
    /// caller's task, so a wider fan-out would open more readers without
    /// adding cores.
    pub(crate) fn bounded_read_concurrency_for(&self, file_slices: &[&FileSlice]) -> usize {
        let config_default = HudiReadConfig::FileSliceReadConcurrency
            .default_value()
            .map_or(1, usize::from);
        self.bounded_read_concurrency_from_log_bytes(
            config_default,
            file_slices.iter().map(|s| s.log_size_bytes()),
        )
    }

    /// The one place the ceiling and the budget meet.
    ///
    /// Both public forms funnel through this, over log sizes alone: the
    /// admission decision needs nothing else from a slice, so neither form has
    /// to own or copy one.
    fn bounded_read_concurrency_from_log_bytes(
        &self,
        default_ceiling: usize,
        slice_log_bytes: impl Iterator<Item = Option<u64>>,
    ) -> usize {
        let ceiling = self
            .hudi_configs
            .get(HudiReadConfig::FileSliceReadConcurrency)
            .map_or(default_ceiling, usize::from);
        let slice_log_bytes: Vec<Option<u64>> = slice_log_bytes.collect();
        crate::file_group::admission::slices_in_flight(
            self.scan_max_memory_size(),
            1,
            &slice_log_bytes,
            ceiling.max(1),
        )
    }

    /// Read `file_slices` with at most [`Self::bounded_read_concurrency`] in
    /// flight, or fewer when a scan memory budget admits fewer, in slice order.
    ///
    /// Each slice is read on its own runtime task: decoding is CPU-bound, and
    /// futures polled together on the caller's task share a single thread.
    /// Order is preserved (`buffered`, not `buffer_unordered`) because a caller
    /// that concatenates these batches should not see its row order shift with
    /// scheduling. Any single failure aborts the whole read: a partially-read
    /// table is not a useful answer.
    async fn read_file_slices_bounded(
        &self,
        fg_reader: &FileGroupReader,
        file_slices: &[FileSlice],
        fg_options: &ReadOptions,
    ) -> Result<Vec<RecordBatch>> {
        use futures::{StreamExt, TryStreamExt};
        let concurrency = self.bounded_read_concurrency(file_slices).max(1);
        // Collected rather than mapped lazily: a stream over a borrowing
        // iterator cannot be proven `Send`, and callers spawn this read.
        let reads: Vec<_> = file_slices
            .iter()
            .map(|file_slice| {
                let file_slice = file_slice.clone();
                let fg_reader = fg_reader.clone();
                let fg_options = fg_options.clone();
                crate::util::concurrency::spawn_aborting(async move {
                    fg_reader.read_file_slice(&file_slice, &fg_options).await
                })
            })
            .collect();
        futures::stream::iter(reads)
            .buffered(concurrency)
            .try_collect()
            .await
    }

    /// Refuse an incremental window that reaches below the active timeline.
    ///
    /// Archived instants are not read (see
    /// [`TimelineLoader::load_archived_instants`](crate::timeline::loader::TimelineLoader::load_archived_instants)),
    /// so a window whose start predates the archival boundary can only ever
    /// report the commits still in the active timeline. Java's
    /// `IncrementalQueryAnalyzer` reads the archived timeline for this case, and
    /// its Spark relations fall back to a full table scan. Until either is
    /// implemented, a read of a table with archived commits fails rather than
    /// return fewer commits than its window holds, which a downstream consumer
    /// cannot detect for itself. The error names the ways out: a snapshot read
    /// followed by incremental reads from the latest completion time, and on
    /// timeline layout 2 a window that starts at the boundary, which reads the
    /// active commits unless an archived instant completed inside it
    /// (see [`Self::refuse_window_an_archived_instant_completed_in`]).
    ///
    /// The boundary is the earliest active instant's requested time, and the
    /// completion times of archived commits are not read here, so a window that starts
    /// at or after the last archived commit's completion is refused too, although
    /// it misses nothing. So is any window starting before the active timeline of
    /// a table version 6 table whose archive holds only clean or rollback
    /// instants, which Java archives on their own schedule.
    async fn refuse_window_predating_active_timeline(
        &self,
        options: &ReadOptions,
        start: &str,
        end: &str,
    ) -> Result<()> {
        // An empty window misses nothing, wherever it lies. It is judged as the
        // selector bounds it: a start at or below the earliest instant time means
        // from the beginning, and layout 2 compares completion times as strings.
        if let Some(start) = lower_bound(Some(start)) {
            let empty = if self.timeline.is_layout_two() {
                start >= end
            } else {
                instant_time_sort_key(start) >= instant_time_sort_key(end)
            };
            if empty {
                return Ok(());
            }
        }
        let Some(boundary) = self.window_predates_active_timeline(start) else {
            return self
                .refuse_window_an_archived_instant_completed_in(start, end)
                .await;
        };
        // A start below the first active instant misses nothing on a table that
        // never archived: an unbounded window starts below every instant.
        if !self.timeline.has_archived_instants().await? {
            return Ok(());
        }
        let window = match options.start_timestamp() {
            Some(_) => format!("incremental read starts at '{start}', before"),
            None => "incremental read has no start, so it reaches before".to_string(),
        };
        // The start is exclusive. On layout 1 it bounds requested times, so a
        // window starting at the boundary would leave out the commit there.
        let active_only = if self.timeline.is_layout_two() {
            format!(
                "; to read only the active commits, start the window at '{boundary}', which is \
                 also refused if an archived instant completed inside that window"
            )
        } else {
            String::new()
        };
        Err(CoreError::Unsupported(format!(
            "{window} the active timeline begins at '{boundary}', and archived commits are not \
             read, so the window may be missing changes. To read the whole table, take a \
             snapshot read and continue incrementally from the table's latest completion \
             time{active_only}"
        )))
    }

    /// Refuse a window starting at or after the active timeline's boundary that
    /// an archived instant completed in. On layout 2 the window bounds completion
    /// times while the boundary is a requested time, and an instant requested
    /// before every active one can complete after some of them, as a delta
    /// commit can complete after a compaction requested later. The archive is
    /// read only on this path, and only on a layout 2 table that has one. Only
    /// an archived instant that can add rows counts: a compaction, log
    /// compaction, clean, rollback, savepoint, restore or indexing loses
    /// nothing for the window (see `lsm_tree::adds_rows`). As in Java, an
    /// instant that ran for over a day may be missed.
    async fn refuse_window_an_archived_instant_completed_in(
        &self,
        start: &str,
        end: &str,
    ) -> Result<()> {
        let Some((requested, completed)) = self
            .timeline
            .archived_instant_completed_in(start, end)
            .await?
        else {
            return Ok(());
        };
        Err(CoreError::Unsupported(format!(
            "incremental read from '{start}' to '{end}' covers the archived instant \
             '{requested}', which completed at '{completed}', and archived commits are not \
             read, so the window may be missing changes. To read the whole table, take a \
             snapshot read and continue incrementally from the table's latest completion time"
        )))
    }

    /// The earliest active instant when a window starting at `start` reaches
    /// below it, or `None` when the window is wholly inside the active timeline.
    fn window_predates_active_timeline(&self, start: &str) -> Option<&str> {
        let boundary = self.timeline.earliest_active_instant.as_deref()?;
        // Instant times are compared as strings, the way Hudi compares them. On
        // layout 1 the window bounds requested times, which the selector compares
        // with a seconds-only time read as its first millisecond.
        let predates = if self.timeline.is_layout_two() {
            start < boundary
        } else {
            instant_time_sort_key(start) < instant_time_sort_key(boundary)
        };
        predates.then_some(boundary)
    }

    /// Read records, dispatching on `options.query_type`.
    ///
    /// - [`QueryType::Snapshot`] reads at `options.as_of_timestamp` or the latest commit.
    /// - [`QueryType::Incremental`] reads the change range
    ///   (`options.start_timestamp`, `options.end_timestamp`].
    ///
    /// `options.filters` drive partition pruning, file-level stats pruning (snapshot
    /// only), and a row-level mask on every returned batch — see [`ReadOptions::filters`]
    /// for the full breakdown. `options.hudi_options` override table-level Hudi configs
    /// for this single read.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::Unsupported`] when the read reaches a file slice whose base file is
    /// still a METADATA_ONLY bootstrap skeleton, or when an incremental window reaches
    /// archived commits (see [`ReadOptions::with_start_timestamp`]).
    /// Returns [`CoreError::MetadataTable`] when this is a metadata table opened as a table;
    /// read its partitions with [`Self::read_metadata_table_partition_arrow`] on the data table.
    pub async fn read(&self, options: &ReadOptions) -> Result<Vec<RecordBatch>> {
        self.read_with_variant(options, VariantScan::default())
            .await
    }

    /// Read rows with typed Variant expressions and ordinary read options.
    pub async fn read_with_variant(
        &self,
        options: &ReadOptions,
        scan: VariantScan,
    ) -> Result<Vec<RecordBatch>> {
        boxed(async move {
            let table = self.for_read(options)?;
            let prepared = table.prepare_reader_options(options).await?;
            table.validate_variant_fields(&prepared, &scan).await?;
            match prepared.query_type()? {
                QueryType::Snapshot => table.read_snapshot_inner(&prepared, scan).await,
                QueryType::Incremental => table.read_incremental_inner(&prepared, scan).await,
            }
        })
        .await
    }

    async fn read_snapshot_inner(
        &self,
        prepared: &ReadOptions,
        scan: VariantScan,
    ) -> Result<Vec<RecordBatch>> {
        let Some(timestamp) = prepared.end_timestamp() else {
            return Ok(Vec::new());
        };
        let base_file_only = self.is_base_file_only(prepared)?;
        let file_slices = self
            .get_snapshot_file_slices(prepared, timestamp, base_file_only, FileStats::Estimate)
            .await?;
        refuse_bootstrap_skeletons(&self.hudi_configs, &file_slices)?;
        // The table's schema for this read, not the base file's: a base file
        // written before a column was widened or added would otherwise force the
        // newer records back into its own narrower shape.
        let fg_reader = self
            .reader_for_read_path(prepared)
            .await?
            .with_variant_scan(scan);
        let fg_options = self.options_for_file_group(prepared);
        self.read_file_slices_bounded(&fg_reader, &file_slices, &fg_options)
            .await
    }

    async fn read_incremental_inner(
        &self,
        prepared: &ReadOptions,
        scan: VariantScan,
    ) -> Result<Vec<RecordBatch>> {
        let (Some(start), Some(end)) = (prepared.start_timestamp(), prepared.end_timestamp())
        else {
            return Ok(Vec::new());
        };
        let base_file_only = self.is_base_file_only(prepared)?;
        let file_slices = self
            .get_file_slices_between_inner(
                start,
                end,
                Self::incremental_window_end(prepared)?,
                &prepared.filters,
                base_file_only,
            )
            .await?;
        refuse_bootstrap_skeletons(&self.hudi_configs, &file_slices)?;

        // The table's current schema, not the base file's: a base file written
        // before a column was widened or added would otherwise force the newer
        // records back into its own narrower shape.
        let fg_reader = self
            .reader_for_read_path(prepared)
            .await?
            .with_variant_scan(scan);
        let fg_options = self.options_for_file_group(prepared);

        self.read_file_slices_bounded(&fg_reader, &file_slices, &fg_options)
            .await
    }

    /// Build the [`ReadOptions`] passed to `FileGroupReader` for a per-slice read,
    /// stripping filters that target a partition column dropped from data files.
    ///
    /// `FileGroupReader` validates filter columns strictly against the read batch
    /// schema; when `hoodie.datasource.write.drop.partition.columns` is enabled,
    /// partition columns aren't in parquet, so a partition filter would surface as
    /// an error there. The partition pruner has already used those filters at
    /// table level, so dropping them here is safe and avoids the false-positive.
    fn options_for_file_group(&self, options: &ReadOptions) -> ReadOptions {
        let drops: bool = self
            .hudi_configs
            .get_or_default(HudiTableConfig::DropsPartitionFields)
            .into();
        if !drops || options.filters.is_empty() {
            return options.clone();
        }
        let partition_columns: Vec<String> = self
            .hudi_configs
            .get_or_default(HudiTableConfig::PartitionFields)
            .into();
        let mut applicable = options.clone();
        applicable.filters = options
            .filters
            .iter()
            .filter(|filter| !partition_columns.iter().any(|p| p == &filter.field))
            .cloned()
            .collect();
        applicable
    }

    /// Replace `options.as_of_version` with an `as_of_timestamp` that reads the
    /// table after that version's commit, numbering commits as
    /// [`Self::get_history`] does.
    ///
    /// The timestamp is the latest requested time among the versions up to
    /// it, which on layout 1 is the version's own, and
    /// [`HudiInternalConfig::AsOfVersion`] holds the version, so planning
    /// counts exactly the commits up to it as completed. On layout 2 a commit
    /// that completed after it, or in the same millisecond with a later
    /// requested time, is therefore left out even when it was requested
    /// before.
    async fn resolve_as_of_version(&self, mut options: ReadOptions) -> Result<ReadOptions> {
        let Some(version) = options.as_of_version.take() else {
            return Ok(options);
        };
        if options.as_of_timestamp().is_some() {
            return Err(CoreError::InvalidValue(format!(
                "as of version {version} and as of timestamp are both set; set one"
            )));
        }
        if self.timeline.has_archived_instants().await? {
            return Err(CoreError::Unsupported(format!(
                "cannot read as of version {version}: the table has archived commits, so \
                 versions cannot be counted from its first commit; read as of a timestamp"
            )));
        }
        let (commits, numbered) = self.commits_in_version_order();
        let instant = commits.get(version).ok_or_else(|| {
            CoreError::InvalidValue(format!(
                "version {version} does not exist: the table has {} versions",
                commits.len()
            ))
        })?;
        if version >= numbered {
            return Err(CoreError::Unsupported(format!(
                "cannot read as of version {version}: instant {} is still pending and takes \
                 a version at or below it when it completes; read as of a timestamp",
                self.timeline.earliest_pending_instant().unwrap_or_default()
            )));
        }
        let as_of = commits[..=version]
            .iter()
            .map(|commit| commit.requested_time.as_str())
            .max()
            .unwrap_or(&instant.requested_time)
            .to_string();
        options.hudi_options.insert(
            HudiInternalConfig::AsOfVersion.as_ref().to_string(),
            version.to_string(),
        );
        Ok(options.with_as_of_timestamp(as_of))
    }

    /// Resolve the snapshot timestamp from `options`: explicit `as_of_timestamp` if set,
    /// otherwise the table's latest commit. Returns `None` only when the table has no
    /// commits and no explicit timestamp was given.
    fn resolve_snapshot_timestamp(&self, options: &ReadOptions) -> Result<Option<String>> {
        if let Some(ts) = options.as_of_timestamp() {
            return Ok(Some(format_timestamp(ts, &self.timezone())?));
        }
        Ok(self
            .timeline
            .get_latest_commit_time_as_option()
            .map(|s| s.to_string()))
    }

    /// Resolve the incremental change range `(start, end]` from `options`. `start`
    /// defaults to [`EARLIEST_START_TIMESTAMP`]; `end` defaults to the latest commit.
    ///
    /// Returns `Ok(None)` only when no `end_timestamp` is provided AND the table has
    /// no commits. Invalid timestamp strings propagate as `Err`.
    fn resolve_incremental_range(&self, options: &ReadOptions) -> Result<Option<(String, String)>> {
        let timezone = self.timezone();
        // The default end is the latest COMPLETION time, because that is what an
        // incremental window bounds. Defaulting to the latest requested time
        // instead excluded the newest commit from "everything up to now": it
        // completed strictly after the instant it was requested at.
        let Some(end) = options
            .end_timestamp()
            .or_else(|| self.timeline.get_latest_completion_time_as_option())
        else {
            return Ok(None);
        };
        let end = format_timestamp(end, &timezone)?;
        let start = options
            .start_timestamp()
            .unwrap_or(EARLIEST_START_TIMESTAMP);
        let start = format_timestamp(start, &timezone)?;
        Ok(Some((start, end)))
    }

    // =========================================================================
    // Streaming Read APIs
    // =========================================================================

    /// Streaming read; dispatches on `options.query_type`.
    ///
    /// Snapshot streams batches as they are read from each file slice. Incremental
    /// streaming is not yet supported and returns an `Unsupported` error.
    ///
    /// For MOR file slices with log files, file group reader version 2 streams the
    /// merge; version 1 collects it and yields the slice as a single batch.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::Unsupported`] when the read reaches a file slice whose base file is
    /// still a METADATA_ONLY bootstrap skeleton.
    /// Returns [`CoreError::MetadataTable`] when this is a metadata table opened as a table;
    /// read its partitions with [`Self::read_metadata_table_partition_arrow`] on the data table.
    ///
    /// # Example
    /// ```no_run
    /// # #[tokio::main]
    /// # async fn main() -> hudi_core::error::Result<()> {
    /// # let table = hudi_core::table::Table::new("/tmp/hudi/trips").await?;
    /// use futures::StreamExt;
    /// use hudi_core::table::ReadOptions;
    ///
    /// let options = ReadOptions::new()
    ///     .with_filters([("city", "=", "san_francisco")])?
    ///     .with_batch_size(4096)?;
    /// let mut stream = table.read_stream(&options).await?;
    /// while let Some(result) = stream.next().await {
    ///     println!("Read {} rows", result?.num_rows());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn read_stream(
        &self,
        options: &ReadOptions,
    ) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>> {
        self.read_stream_with_variant(options, VariantScan::default())
            .await
    }

    /// Stream rows with typed Variant expressions and ordinary read options.
    pub async fn read_stream_with_variant(
        &self,
        options: &ReadOptions,
        scan: VariantScan,
    ) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>> {
        boxed(async move {
            let table = self.for_read(options)?;
            let prepared = table.prepare_reader_options(options).await?;
            table.validate_variant_fields(&prepared, &scan).await?;
            match prepared.query_type()? {
                QueryType::Snapshot => table.read_snapshot_stream_inner(&prepared, scan).await,
                QueryType::Incremental => Err(CoreError::Unsupported(
                    "Streaming for incremental queries is not yet supported".to_string(),
                )),
            }
        })
        .await
    }

    async fn read_snapshot_stream_inner(
        &self,
        prepared: &ReadOptions,
        scan: VariantScan,
    ) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>> {
        use futures::stream::{self, StreamExt};

        let Some(timestamp) = prepared.end_timestamp() else {
            return Ok(Box::pin(stream::empty()));
        };

        let base_file_only = self.is_base_file_only(prepared)?;
        let file_slices = self
            .get_snapshot_file_slices(prepared, timestamp, base_file_only, FileStats::Estimate)
            .await?;
        refuse_bootstrap_skeletons(&self.hudi_configs, &file_slices)?;

        if file_slices.is_empty() {
            return Ok(Box::pin(stream::empty()));
        }

        // The table's schema for this read, not the base file's: a base file
        // written before a column was widened or added would otherwise force the
        // newer records back into its own narrower shape.
        let fg_reader = self
            .reader_for_read_path(prepared)
            .await?
            .with_variant_scan(scan);

        // Extract per-batch options. Keep `filters` so they apply at row-level too —
        // the upstream pruning already used them at file/partition level; applying at
        // row-level closes the gap for non-partition column filters. Strip filters
        // on dropped partition columns so they don't trigger FGR validation errors.
        let mut fg_options = self.options_for_file_group(prepared);
        let batch_size = fg_options.batch_size()?;
        fg_options.hudi_options.clear();
        if let Some(rows) = batch_size {
            fg_options = fg_options.with_batch_size(rows)?;
        }

        let streams_iter = file_slices.into_iter().map(move |file_slice| {
            let fg_reader = fg_reader.clone();
            let options = fg_options.clone();
            async move {
                // Every await in a small slice's open can resolve without the
                // task ever suspending — a cached base file's reads complete on
                // the blocking pool before their first poll — so opening slice
                // after slice could run without the scheduler once seeing
                // another task. One yield per slice keeps the stream cooperative
                // on a single-worker runtime whatever the I/O timing.
                tokio::task::yield_now().await;
                fg_reader
                    .read_file_slice_stream(&file_slice, &options)
                    .await
            }
        });

        // Chain all file slice streams together, propagating errors to the caller.
        // Sequential, and deliberately so: `.then` awaits each slice's future
        // before starting the next, so exactly one slice is in flight however many
        // the table has.
        //
        // `hoodie.read.file.slice.read.concurrency` therefore does **not** apply
        // here, unlike [`Self::read`], which fans out through
        // `read_file_slices_bounded`. That is not an oversight: a streaming read
        // exists so the whole result is never resident, and fanning out N ways
        // would hold N slices' batches in flight at once — spending the memory the
        // caller chose this API to avoid. A caller who wants the slices read
        // concurrently wants `read`.
        //
        // The consequence worth stating: peak memory here does not grow with slice
        // count, so a scan memory budget has nothing to bound on this path.
        let combined_stream = stream::iter(streams_iter)
            .then(|fut| fut)
            .flat_map(|result| match result {
                Ok(file_stream) => file_stream.left_stream(),
                Err(e) => stream::once(async move { Err(e) }).right_stream(),
            });

        Ok(Box::pin(combined_stream))
    }

    /// Append record batches as one new INSERT commit, like Hudi's bulk insert:
    /// new file groups without an index lookup. All batches must share one
    /// schema matching the table's.
    ///
    /// Tables at version 8 and 9 take the native write path, for COW and MOR,
    /// partitioned or not. Older tables take a narrow path that only supports
    /// unpartitioned append-only tables with `hoodie.populate.meta.fields=false`
    /// and no metadata table, and writes one base file; see
    /// `write::append::append_version_6` for what that path leaves out.
    ///
    /// After a successful write the in-memory timeline and file-system view
    /// cache are refreshed so subsequent reads see the new data.
    pub async fn append(
        &mut self,
        batches: impl IntoIterator<Item = RecordBatch>,
    ) -> Result<WriteResult> {
        self.append_with(batches, AppendOptions::default()).await
    }

    /// Appends an INSERT commit with per-column Variant shredding options.
    pub async fn append_with(
        &mut self,
        batches: impl IntoIterator<Item = RecordBatch>,
        options: AppendOptions,
    ) -> Result<WriteResult> {
        let batches: Vec<RecordBatch> = batches.into_iter().collect();
        let _scope = self.begin_write_scope();
        let result = boxed(crate::write::append_batches(self, &batches, options)).await;
        self.end_write(result).await
    }

    /// Start a commit of `operation` for files staged with
    /// [`CreateHandle`](crate::write::CreateHandle),
    /// [`MergeHandle`](crate::write::MergeHandle) and
    /// [`AppendHandle`](crate::write::AppendHandle), and return its instant
    /// time (Java `BaseHoodieWriteClient#startCommit`). The operation is
    /// recorded on the inflight instant, where [`Self::commit`] reads it.
    ///
    /// Supports tables at version 8 or 9. The instant's action follows Java
    /// `CommitUtils#getCommitActionType`: insert, upsert, bulk insert and
    /// delete start a commit on a COW table and a deltacommit on a MOR
    /// table; insert overwrite and insert overwrite table start a
    /// replacecommit, whose requested file names the operation. A delete
    /// partition, which names its partitions, starts with
    /// [`Self::start_commit_with_options`]. A metadata table that indexes
    /// `record_index`, `column_stats` or `partition_stats` is refused on a
    /// MOR table and for a replacecommit. Earlier instants stay
    /// pending, so a caller may start the next commit before completing the
    /// last. Metadata table compaction is skipped while any instant is
    /// pending.
    ///
    /// The instant keeps a heartbeat at `.hoodie/.heartbeat/<instant>`,
    /// stored before its requested file and again every
    /// `hoodie.client.heartbeat.interval_in_ms`, until [`Self::commit`] or
    /// [`Self::rollback`] ends it. While the heartbeat is live, a write verb
    /// such as [`Self::append`], on this handle or any other, fails with
    /// [`CoreError::WriteConflict`] rather than roll the instant back, as does
    /// a Java writer under the LAZY failed-writes cleaning policy. A Java
    /// writer under the EAGER policy ignores heartbeats and rolls back every
    /// open instant. The heartbeat is refreshed by a task on the Tokio runtime
    /// this call runs on, so that runtime must keep running between calls: a
    /// current-thread runtime that is idle until the next call refreshes
    /// nothing, and once the heartbeat is older than the interval times
    /// `hoodie.client.heartbeat.tolerable.misses`, another writer rolls the
    /// instant back and its commit fails. Dropping the last clone of this
    /// `Table` stops the refresh and leaves the instant, its files and its
    /// heartbeat, which expires the same way.
    ///
    /// Like a write verb, it fails with [`CoreError::WriteConflict`] when
    /// another writer's pending instant has a live heartbeat, and when it
    /// finds another pending write once the instant's fencing files are
    /// stored, which it then removes. Unlike a verb, it rolls back no failed
    /// write, so a caller can start an instant before it recommits those it
    /// checkpointed: a pending write whose heartbeat is missing or expired,
    /// and the other open instants of this handle, do not count.
    ///
    /// # Example
    /// ```
    /// # use std::sync::Arc;
    /// # use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
    /// # use arrow_schema::{DataType, Field, Schema};
    /// use hudi_core::table::{ReadOptions, Table};
    /// use hudi_core::write::{CommitOptions, CreateHandle, WriteOperationType};
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// # let dir = tempfile::tempdir()?;
    /// # let base = dir.path().to_str().unwrap();
    /// let schema = Arc::new(Schema::new(vec![
    ///     Field::new("id", DataType::Utf8, false),
    ///     Field::new("value", DataType::Int64, false),
    /// ]));
    /// let mut table = Table::create(base)
    ///     .with_table_name("events")
    ///     .with_record_key_fields(["id"])
    ///     .with_record_index_enabled(false)
    ///     .with_column_stats_enabled(false)
    ///     .create()
    ///     .await?;
    ///
    /// let instant = table.start_commit(WriteOperationType::Insert).await?;
    /// let mut handle = CreateHandle::builder(table.base_url().as_str())
    ///     .with_resolved_options(table.hudi_options())
    ///     .with_data_schema(schema.clone())
    ///     .with_instant_time(&instant)
    ///     .with_partition_path("")
    ///     .with_file_id("group-0")
    ///     .with_write_token("0-1-0")
    ///     .with_task_partition_id(0)
    ///     .build()?;
    /// handle.create_marker().await?;
    /// let keys = Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef;
    /// let batch = RecordBatch::try_from_iter([
    ///     ("_hoodie_record_key", keys.clone()),
    ///     ("id", keys),
    ///     ("value", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
    /// ])?;
    /// handle.write(&batch).await?;
    /// // A caller that acks before the commit checkpoints this status.
    /// let status = handle.close().await?;
    /// table
    ///     .commit(&instant, vec![status], &schema, &CommitOptions::default())
    ///     .await?;
    ///
    /// let mut values = Vec::new();
    /// for batch in table.read(&ReadOptions::new()).await? {
    ///     let column = batch.column_by_name("value").unwrap();
    ///     let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
    ///     values.extend(column.values().iter().copied());
    /// }
    /// values.sort();
    /// assert_eq!(values, [1, 2]);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn start_commit(&mut self, operation: WriteOperationType) -> Result<String> {
        self.start_commit_with_options(operation, &StartCommitOptions::default())
            .await
    }

    /// [`Self::start_commit`] with `options`: the partition paths an insert
    /// overwrite or a partition delete replaces, recorded in the
    /// replacecommit's requested file so [`Self::commit`] and
    /// [`Self::recommit`] replace the same ones. Fails, before anything is
    /// stored, on partition paths for any other operation, a partition
    /// delete with none, and a partition path with an empty, `.` or `..`
    /// segment, an empty one on a partitioned table, or a non-empty one on an
    /// unpartitioned table.
    pub async fn start_commit_with_options(
        &mut self,
        operation: WriteOperationType,
        options: &StartCommitOptions,
    ) -> Result<String> {
        boxed(async move {
            self.validate_for_write(async { Ok(()) }).await?;
            crate::write::transaction::start_commit(self, operation, options).await
        })
        .await
    }

    /// Complete the inflight `instant` with the status of every flush it
    /// staged, in flush order, recording `schema`, the data schema the
    /// handles were built with, as the commit schema, and `options`'
    /// extra metadata (Java `BaseHoodieWriteClient#commit`).
    ///
    /// Statuses of one file group are merged as Flink's coordinator merges
    /// them, and marked files the merged statuses do not name are deleted
    /// first (Java `HoodieTable#reconcileAgainstMarkers`), then the instant's
    /// markers after. The operation is the one passed to
    /// [`Self::start_commit`]. Fails, leaving the instant inflight, unless it
    /// is inflight, its inflight file records an operation, and no pending
    /// rollback targets it; fails with [`CoreError::Schema`] if the table's
    /// files cannot be read as `schema`: a column of the latest recorded
    /// schema dropped, or changed to a type other than an Avro promotion, or a
    /// new column that is not nullable (Java's `HoodieTable#validateSchema`
    /// with `hoodie.avro.schema.validate`; by default Java refuses only the
    /// dropped column); and fails if a status belongs to another instant,
    /// if a file group's statuses do not chain in flush order, if two different statuses name
    /// one file, if a file group was merged from a base file other than its
    /// latest completed one or was retired by a replacecommit, if a new
    /// file group's ID already has a committed base or log file, or, with a
    /// record index, if a record key is inserted into two file groups. A
    /// repeated status counts once. A column the latest recorded schema declares
    /// nullable is recorded nullable, as older files may hold nulls there. A
    /// commit on a COW table updates the metadata table's `record_index`, `column_stats` and `partition_stats`
    /// partitions as the write verbs update them; a replacecommit, or any
    /// commit on a MOR table, fails before any side effect when the metadata
    /// table holds one of them.
    ///
    /// On a MOR table the statuses are those of create and append handles; a
    /// merged base file is refused, as is a log file on a COW table. Each log
    /// keeps its own delta write stat, and is checked only against
    /// replacecommits, since it attaches to the file slice its completion
    /// time falls in: narrower than Java's OCC, as under its NBCC.
    ///
    /// A replacecommit replaces, as Java does, the latest file groups of
    /// the partition paths [`Self::start_commit_with_options`] recorded, or
    /// without them of the partitions its statuses write (insert
    /// overwrite), of every partition the table lists (insert overwrite
    /// table), or of the partition paths (delete partition, which takes no
    /// statuses), listed when it commits. It fails if a status was merged
    /// from a base file or is a log, and if a commit that completed after the
    /// instant started wrote or replaced a file group it replaces. On a COW
    /// table, a file group such a commit, other than a replacecommit, created
    /// is not replaced and survives; on a MOR table it conflicts, so roll the
    /// instant back and start again. A replacecommit, or a commit that merges
    /// into a base file or appends a log, fails while any clustering is
    /// pending.
    ///
    /// A refusal caused by another writer is a
    /// [`CoreError::WriteConflict`](crate::error::CoreError::WriteConflict),
    /// whose reason says whether the instant is still the caller's:
    /// [`InstantLost`](crate::error::WriteConflictReason::InstantLost) when it
    /// is not inflight or a pending rollback targets it, so the caller does not
    /// recommit it, finishes a pending rollback with [`Self::rollback`], and
    /// writes again under a new instant (an instant the caller completed
    /// itself is done, and [`Self::recommit`] returns it), and
    /// [`ConflictingWrite`](crate::error::WriteConflictReason::ConflictingWrite)
    /// when a file group conflicts with another commit, so the caller rolls the
    /// instant back and writes again, or gives up.
    ///
    /// Call it once every handle of the instant has closed. A failure before
    /// the commit is stored keeps the staged files and the heartbeat;
    /// complete the instant with [`Self::recommit`]. To abandon an instant,
    /// use [`Self::rollback`]. Fails with [`CoreError::WriteConflict`] before
    /// any side effect when the heartbeat this handle keeps for the instant
    /// has expired, since another writer may be rolling it back, and when a
    /// write verb on this handle, or a clone of it, is still writing the
    /// instant. A handle that keeps no heartbeat starts it, as
    /// [`Self::recommit`] does. The heartbeat is deleted once the instant
    /// completes, or once the commit finds it completed, gone, or targeted by
    /// a pending rollback.
    pub async fn commit(
        &mut self,
        instant: &str,
        statuses: Vec<WriteStatus>,
        schema: &Schema,
        options: &CommitOptions,
    ) -> Result<WriteResult> {
        boxed(async move {
            self.validate_for_write(async { Ok(()) }).await?;
            let _scope = self.begin_write_scope();
            let result =
                crate::write::transaction::commit(self, instant, statuses, schema, options, false)
                    .await;
            self.end_write(result).await
        })
        .await
    }

    /// [`Self::commit`] after a restart, from the statuses the caller
    /// checkpointed for `instant`. An instant that already completed keeps
    /// its commit and has its markers deleted. Fails if a status's file does
    /// not exist.
    ///
    /// The instant's heartbeat is restarted on this handle before the
    /// timeline is read, as Flink's coordinator restarts it on recommit, so
    /// from then on other writers do not roll the instant back. A writer
    /// that found the heartbeat expired before the restart may already be
    /// rolling the instant back: the recommit fails if that rollback shows on
    /// the timeline when the recommit reads it, and otherwise races it. The
    /// table lock is in-process and the heartbeat is not read, so recommit an
    /// instant only once the writer that started it has stopped; check
    /// [`Self::has_live_heartbeat`] before taking over another writer's instant.
    /// Staged commits support one writer process per table: the heartbeat
    /// does not keep a process stalled past its expiry from completing an
    /// instant another process has recovered meanwhile. A handle that found
    /// the instant's heartbeat expired keeps refusing to commit it while it
    /// keeps that heartbeat, as another writer may be rolling it back;
    /// recommit it from another handle.
    pub async fn recommit(
        &mut self,
        instant: &str,
        statuses: Vec<WriteStatus>,
        schema: &Schema,
        options: &CommitOptions,
    ) -> Result<WriteResult> {
        boxed(async move {
            self.validate_for_write(async { Ok(()) }).await?;
            let _scope = self.begin_write_scope();
            let result =
                crate::write::transaction::commit(self, instant, statuses, schema, options, true)
                    .await;
            self.end_write(result).await
        })
        .await
    }

    /// Roll back the pending write `instant` (Java
    /// `BaseHoodieWriteClient#rollback`): delete the files its markers name
    /// and what it wrote to the metadata table, remove the instant, and
    /// complete a rollback instant. Returns `false`, as Java does, when no
    /// commit, deltacommit or replacecommit is pending at `instant`, so a
    /// repeated rollback is not an error. Unlike Java, a completed instant is
    /// not rolled back: that fails. The heartbeat this handle keeps for the
    /// instant is stopped, and the heartbeat is deleted. As in Java, the
    /// heartbeat is not read: the table lock is in-process, so the writer
    /// that started the instant must have stopped, as after a restart; check
    /// [`Self::has_live_heartbeat`] before taking over another writer's instant.
    /// Staged commits support one writer process per table, as for
    /// [`Self::recommit`]. An instant that a write verb on this handle, or a
    /// clone of it, is still writing fails with [`CoreError::WriteConflict`].
    pub async fn rollback(&mut self, instant: &str) -> Result<bool> {
        boxed(async move {
            self.validate_for_write_any_format(async { Ok(()) }).await?;
            let _scope = self.begin_write_scope();
            let result = crate::write::transaction::rollback(self, instant).await;
            // Even a failed rollback may have deleted metadata table files.
            self.clear_read_caches_for_write();
            // Best effort: the rollback is done, and a reload failure must not
            // read as one the caller should retry.
            if let Err(error) = self.timeline.reload_completed_commits_from(None).await {
                log::warn!("failed to reload the timeline after rolling back {instant}: {error}");
            }
            self.reopen_metadata_table_if_behind();
            self.end_write(result).await
        })
        .await
    }

    /// Every partition path of the table, as Java's
    /// `FSUtils#getAllPartitionPaths` lists them: from the metadata table
    /// when it is enabled, else from storage. An unpartitioned table has the
    /// one partition `""`.
    pub(crate) async fn all_partition_paths(&self) -> Result<Vec<String>> {
        if !is_table_partitioned(&self.hudi_configs)? {
            return Ok(vec![String::new()]);
        }
        if self.is_metadata_table_enabled() {
            return self.metadata_table_partition_paths().await;
        }
        listing::FileLister::new(
            self.hudi_configs.clone(),
            self.file_system_view.storage.clone(),
            PartitionPruner::empty(),
        )
        .list_relevant_partition_paths()
        .await
    }

    /// Inflight commit (deltacommit on a MOR table) and replacecommit
    /// instants, the actions [`Self::start_commit`] creates, oldest first.
    /// These include instants other writers left behind, so a caller
    /// recommits only the instants it checkpointed, and rolls back with
    /// [`Self::rollback`] only instants whose writers have stopped, which
    /// [`Self::has_live_heartbeat`] tells for a writer that keeps a heartbeat.
    pub async fn pending_commits(&self) -> Result<Vec<String>> {
        boxed(crate::write::transaction::pending_commits(self)).await
    }

    /// Whether the heartbeat of `instant` is live: stored, and last stored
    /// within the expiry, `hoodie.client.heartbeat.interval_in_ms` times
    /// `hoodie.client.heartbeat.tolerable.misses` as this handle reads them.
    /// This is Java `HoodieHeartbeatClient#isHeartbeatExpired` negated: a
    /// missing heartbeat is not live, and for an instant this handle keeps
    /// open its own record of the last refresh decides. Every writer of this
    /// crate keeps one; a Java writer keeps one only under the `LAZY` failed
    /// writes cleaning policy, so under `EAGER` its running instant reads as
    /// not live.
    ///
    /// Neither [`Self::recommit`] nor [`Self::rollback`] reads the heartbeat,
    /// so check this before taking over an instant another process may still
    /// be writing. A live heartbeat protects an instant from a cleanup
    /// rollback and an expired one lets a restarted writer recover it; neither
    /// makes concurrent writer processes safe, as staged commits support one
    /// writer process per table. The heartbeat names only the instant: a writer restarted
    /// after a crash finds its own instant live until it expires, and
    /// recommits the instants it checkpointed without asking. Fails with
    /// [`CoreError::InvalidValue`] if `instant` has anything but ASCII
    /// digits, or if the heartbeat settings are invalid, and with the
    /// storage error if the heartbeat cannot be read.
    pub async fn has_live_heartbeat(&self, instant: &str) -> Result<bool> {
        boxed(crate::write::transaction::has_live_heartbeat(self, instant)).await
    }

    /// When the heartbeat of `instant` was last stored, as the store's
    /// last-modified time reports it (Java
    /// `HoodieHeartbeatUtils#getLastHeartbeatTime`), or `None` when it has
    /// none. It is always read from the store, never from this handle's own
    /// record, so two reads compare on the store's clock: a later time means
    /// the heartbeat's writer refreshed it in between, whatever this host's
    /// clock says. Fails as [`Self::has_live_heartbeat`] does.
    pub async fn last_heartbeat_time(
        &self,
        instant: &str,
    ) -> Result<Option<chrono::DateTime<chrono::Utc>>> {
        boxed(crate::write::transaction::last_heartbeat_time(
            self, instant,
        ))
        .await
    }

    /// Compute estimated table-level statistics for scan planning.
    ///
    /// Returns `(estimated_num_rows, estimated_total_byte_size)` derived from
    /// the metadata table for snapshot queries. Returns `None` if the metadata
    /// table is not enabled, statistics cannot be computed, or the query type
    /// is incremental (commit metadata does not reliably carry base file sizes
    /// for all commit types).
    pub async fn compute_table_stats(&self, options: Option<&ReadOptions>) -> Option<(u64, u64)> {
        boxed(self.compute_table_stats_inner(options)).await
    }

    async fn compute_table_stats_inner(&self, options: Option<&ReadOptions>) -> Option<(u64, u64)> {
        if let Some(opts) = options {
            match opts.query_type() {
                Ok(QueryType::Incremental) => return None,
                Ok(QueryType::Snapshot) => {}
                Err(_) => return None,
            }
        }

        if !self
            .reads_metadata_table(options.unwrap_or(&ReadOptions::new()))
            .ok()?
        {
            return None;
        }

        let partition_schema = self.get_partition_schema().await.ok()?;
        let hudi_configs = self.hudi_configs.as_ref();
        let partition_pruner = PartitionPruner::new(&[], &partition_schema, hudi_configs).ok()?;
        let (mdt, valid) = self.metadata_table_as_of_snapshot().await.ok()?;
        let records = mdt
            .fetch_files_partition_records(&partition_pruner, &valid)
            .await
            .ok()?;

        let configured_base_file_format =
            self.file_system_view.configured_base_file_format().ok()?;
        if configured_base_file_format
            .as_ref()
            .is_some_and(|format| !matches!(format, BaseFileFormatValue::Parquet))
        {
            return None;
        }
        let base_file_sizes: Vec<u64> = records
            .values()
            .filter(|record| !record.is_all_partitions())
            .flat_map(|record| record.active_files_with_sizes())
            .filter(|(name, _)| BaseFileFormatValue::Parquet.matches_extension(name))
            .map(|(_, size)| size)
            .collect();

        if base_file_sizes.iter().sum::<u64>() == 0 {
            return None;
        }

        let latest_ts = self.timeline.get_latest_commit_time().ok()?;
        let estimator = self.get_or_init_estimator(&latest_ts).await?;
        let (estimated_total_byte_size, estimated_total_rows) = base_file_sizes
            .iter()
            .map(|&size| estimator.estimate(size))
            .fold((0_i64, 0_i64), |(bytes, rows), (b, r)| {
                (bytes.saturating_add(b), rows.saturating_add(r))
            });
        Some((
            estimated_total_rows.max(0) as u64,
            estimated_total_byte_size.max(0) as u64,
        ))
    }

    /// Returns whether the table is configured to provide Parquet base file column statistics.
    ///
    /// This checks the table's configuration. A statistics read can still find the
    /// metadata table has moved past the snapshot or has no record for a base file.
    ///
    /// # Errors
    /// Returns an error if the base file format is invalid and the table maintains
    /// the metadata table's `column_stats` partition.
    pub fn base_file_column_stats_configured(&self) -> Result<bool> {
        use crate::metadata::table::records::MetadataPartitionType;

        if !self.reads_metadata_table(&ReadOptions::new())?
            || !self
                .get_metadata_table_partitions()
                .iter()
                .any(|partition| partition == MetadataPartitionType::ColumnStats.partition_name())
        {
            return Ok(false);
        }
        Ok(matches!(
            self.file_system_view.configured_base_file_format()?,
            None | Some(BaseFileFormatValue::Parquet)
        ))
    }

    /// Column statistics of each file slice's base file, read from the metadata table's
    /// `column_stats` partition: one map per slice, in slice order, keyed by top-level
    /// column name.
    ///
    /// `None` when the table does not maintain the partition, its base files are not
    /// parquet, or the metadata table has moved past this snapshot (a compaction folded in
    /// later commits), which no later call undoes. A slice without a base file has an
    /// empty map, and so does a base file the partition holds no record for; a column the
    /// partition does not index is missing from the map.
    ///
    /// The statistics are approximate, never exact. Bounds hold for every value in the base
    /// file but may be loose, since a parquet writer can truncate string and binary bounds,
    /// which widens the range. Null counts are approximate, since a writer may count a
    /// column chunk that records no null count as having none. They cover base files only,
    /// so for a snapshot read of a slice with log files they are an estimate.
    ///
    /// # Errors
    ///
    /// Fails when the metadata table cannot be read.
    pub async fn base_file_column_stats(
        &self,
        file_slices: &[FileSlice],
    ) -> Result<Option<Vec<HashMap<String, BaseFileColumnStats>>>> {
        boxed(self.base_file_column_stats_inner(file_slices)).await
    }

    async fn base_file_column_stats_inner(
        &self,
        file_slices: &[FileSlice],
    ) -> Result<Option<Vec<HashMap<String, BaseFileColumnStats>>>> {
        if !self.base_file_column_stats_configured()? {
            return Ok(None);
        }

        let schema = self.get_schema_with_meta_fields().await?;
        // Narrowing the lookup to the indexed columns only saves work, so a
        // definition that cannot be read falls back to looking up every column.
        let lookup_columns =
            match crate::write::metadata::column_stats_lookup_columns(self, &schema).await {
                Ok(columns) => columns,
                Err(e) => {
                    log::warn!("Failed to read the column_stats index definition: {e}");
                    None
                }
            };
        let columns: Vec<(usize, &Arc<Field>)> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| {
                lookup_columns
                    .as_ref()
                    .is_none_or(|columns| columns.contains(field.name()))
            })
            .collect();
        // key -> (column index, slice indices) for every base file x indexed column. A
        // slice passed more than once has one slice index per occurrence.
        let mut wanted: HashMap<String, (String, String)> = HashMap::new();
        let mut positions: HashMap<String, (usize, Vec<usize>)> = HashMap::new();
        for (slice_idx, slice) in file_slices.iter().enumerate() {
            let Some(base_file) = slice.base_file.as_ref() else {
                continue;
            };
            let file_name = base_file.file_name();
            for &(column_idx, field) in &columns {
                let key = crate::metadata::table::hash::column_stats_index_key(
                    &slice.partition_path,
                    &file_name,
                    field.name(),
                );
                wanted.insert(key.clone(), (file_name.clone(), field.name().clone()));
                positions
                    .entry(key)
                    .or_insert_with(|| (column_idx, Vec::new()))
                    .1
                    .push(slice_idx);
            }
        }

        let mut stats = vec![HashMap::new(); file_slices.len()];
        if wanted.is_empty() {
            return Ok(Some(stats));
        }
        // A metadata table that moved past this snapshot never moves back, so
        // that means no statistics for the snapshot rather than a failure.
        let mdt = self.metadata_table_now().await?;
        if let Some(reason) = self.metadata_table_past_snapshot(&mdt).await? {
            log::warn!("{reason}; no column statistics for this snapshot");
            return Ok(None);
        }
        let valid_instants = self.valid_instant_timestamps(&mdt).await?;
        let records = crate::write::metadata::load_column_stats_records(
            self.file_system_view.storage.clone(),
            self.hudi_configs.clone(),
            &wanted,
            &valid_instants,
            Some(&mdt.timeline),
            self.hudi_configs
                .get_or_default(crate::config::plan::HudiPlanConfig::ListingParallelism)
                .into(),
        )
        .await?;

        for (key, record) in &records {
            let Some((column_idx, slice_indices)) = positions.get(key) else {
                continue;
            };
            if record.is_deleted {
                continue;
            }
            let (Ok(value_count), Ok(null_count), Ok(total_uncompressed_size)) = (
                u64::try_from(record.value_count),
                u64::try_from(record.null_count),
                u64::try_from(record.total_uncompressed_size),
            ) else {
                continue;
            };
            let field = schema.field(*column_idx);
            let to_array = |value: &Option<_>| {
                value.as_ref().and_then(|v| {
                    crate::metadata::table::column_stats::stat_value_to_array(v, field.data_type())
                })
            };
            let column_stats = BaseFileColumnStats {
                min_value: to_array(&record.min_value),
                max_value: to_array(&record.max_value),
                value_count,
                null_count,
                total_uncompressed_size,
            };
            for &slice_idx in slice_indices {
                stats[slice_idx].insert(field.name().clone(), column_stats.clone());
            }
        }
        Ok(Some(stats))
    }
}

/// The grammar [`Table::delete`] and [`Table::update`] accept, named in their errors.
const WRITE_FILTER_GRAMMAR: &str = "a single comparison `<field> <op> <value>`, where <op> is one \
     of =, !=, <, <=, >, >=, IN, NOT IN; AND/OR are not supported, so quote a value with \
     spaces or symbols in it and use IN for several values of one field";

fn parse_write_filter(filter: &str) -> Result<Filter> {
    let filter = filter.trim();
    let invalid = || {
        CoreError::Write(format!(
            "write filter must be {WRITE_FILTER_GRAMMAR}, got '{filter}'"
        ))
    };
    // `NOT IN` must be tried before `IN`, which it contains as a substring.
    const OPERATORS: [&str; 8] = ["!=", ">=", "<=", "=", ">", "<", " NOT IN ", " IN "];
    for operator in OPERATORS {
        let at = find_outside_quotes(filter, operator);
        if let Some((field, value)) = at.map(|i| (&filter[..i], &filter[i + operator.len()..])) {
            let field = field.trim();
            let raw = value.trim();
            if field.is_empty() || raw.is_empty() {
                break;
            }
            // A comparison before the operator leaves more than one token in the field:
            // `x > 1 AND id = 'a'` splits at `=` into the field `x > 1 AND id`.
            if field.contains(is_separator) {
                return Err(invalid());
            }
            let operator = operator.trim();
            if matches!(operator, "IN" | "NOT IN") {
                // Accept both `IN ('a', 'b')` and `IN a,b`.
                let inner = raw
                    .strip_prefix('(')
                    .and_then(|v| v.strip_suffix(')'))
                    .unwrap_or(raw);
                let mut values = Vec::new();
                for v in split_outside_quotes(inner, ',') {
                    // A trailing comma leaves an empty item; a quoted '' is a value.
                    if !v.trim().is_empty() {
                        values.push(literal(v.trim()).ok_or_else(invalid)?.to_string());
                    }
                }
                if values.is_empty() {
                    break;
                }
                use std::str::FromStr;
                let operator = crate::expr::ExprOperator::from_str(operator)?;
                return Filter::new(field.to_string(), operator, values);
            }
            // Anything after one literal means the input was more than one comparison
            // (`id = 'a' OR id = 'b'`, `id != a && x > 1`); erroring beats matching
            // rows the caller did not name.
            let value = literal(raw).ok_or_else(invalid)?;
            return Filter::try_from((field, operator, value));
        }
    }
    Err(invalid())
}

/// The byte offset of the first `pattern` in `filter` that is not inside a quoted value.
fn find_outside_quotes(filter: &str, pattern: &str) -> Option<usize> {
    let mut quote = None;
    for (i, c) in filter.char_indices() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None if filter[i..].starts_with(pattern) => return Some(i),
            None if c == '\'' || c == '"' => quote = Some(c),
            None => {}
        }
    }
    None
}

/// `list` split on each `sep` that is not inside a quoted value.
fn split_outside_quotes(list: &str, sep: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut quote = None;
    let mut start = 0;
    for (i, c) in list.char_indices() {
        match quote {
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None if c == '\'' || c == '"' => quote = Some(c),
            None if c == sep => {
                parts.push(&list[start..i]);
                start = i + c.len_utf8();
            }
            None => {}
        }
    }
    parts.push(&list[start..]);
    parts
}

/// Whether `c` cannot be part of an unquoted field or value: whitespace, a quote, an operator
/// character, `;`, `&`, `|` or a parenthesis. A token with one in it holds more than one term,
/// such as `a AND x > 1` or `a && x > 1`.
fn is_separator(c: char) -> bool {
    c.is_whitespace() || "'\"=<>!&|;()".contains(c)
}

/// The one literal `value` holds: a quoted string without its quotes, or an unquoted token.
/// `None` when it holds more, such as a quote left inside it, or an unquoted value with
/// whitespace or an operator, `;`, `&`, `|` or a parenthesis in it.
fn literal(value: &str) -> Option<&str> {
    match value.chars().next() {
        Some(q @ ('\'' | '"')) => value
            .strip_prefix(q)
            .and_then(|v| v.strip_suffix(q))
            .filter(|v| !v.contains(q)),
        _ if value.contains(is_separator) => None,
        _ => Some(value),
    }
}

/// Java `HoodieTableConfig.BOOTSTRAP_BASE_PATH`, set on a bootstrapped table.
pub(crate) const BOOTSTRAP_BASE_PATH: &str = "hoodie.bootstrap.base.path";

/// Whether `base_file` is a METADATA_ONLY bootstrap skeleton: its instant is the
/// bootstrap sentinel and the table was bootstrapped. Every skeleton guard uses
/// this one predicate.
pub(crate) fn is_bootstrap_skeleton(hudi_configs: &HudiConfigs, base_file: &BaseFile) -> bool {
    hudi_configs.get_raw(BOOTSTRAP_BASE_PATH).is_some()
        && base_file.is_metadata_bootstrap_skeleton()
}

/// Refuse file slices that include a METADATA_ONLY bootstrap skeleton, whose data
/// columns this crate does not merge in from the bootstrap source.
fn refuse_bootstrap_skeletons(hudi_configs: &HudiConfigs, file_slices: &[FileSlice]) -> Result<()> {
    let Some(skeleton) = file_slices.iter().find(|fs| {
        fs.base_file
            .as_ref()
            .is_some_and(|base_file| is_bootstrap_skeleton(hudi_configs, base_file))
    }) else {
        return Ok(());
    };
    Err(CoreError::Unsupported(format!(
        "METADATA_ONLY bootstrap skeleton file slices are not yet supported: file group '{}' in \
         partition '{}' still has its bootstrap base file, whose data columns are under \
         {BOOTSTRAP_BASE_PATH}",
        skeleton.file_id(),
        skeleton.partition_path
    )))
}

/// Every composite key contains a comma. Only quoted commas survive [`parse_write_filter`],
/// so a value without one could be a fragment of an unquoted key.
fn ensure_record_key_list_parsable(hudi_configs: &HudiConfigs, filter: &Filter) -> Result<()> {
    if filter.field == MetaField::RecordKey.as_ref()
        && matches!(
            filter.operator,
            crate::expr::ExprOperator::In | crate::expr::ExprOperator::NotIn
        )
        && configured_record_key_fields(hudi_configs)?.len() > 1
        && filter.values.iter().any(|key| !key.contains(','))
    {
        return Err(CoreError::Unsupported(format!(
            "an unquoted IN list on {} cannot hold composite record keys, which contain ','; \
             quote each complete key",
            filter.field
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Opening a table, planning it through its metadata table and reading it
    /// builds one object store. The store holds the resolved credentials and the
    /// connection pool, so every `Storage` the table makes must reuse it.
    ///
    /// The counter is thread-local, which holds on the current-thread runtime
    /// `#[tokio::test]` uses.
    #[tokio::test]
    async fn table_open_plan_and_read_build_one_object_store() -> Result<()> {
        use hudi_test::QuickstartTripsTable;
        let before = crate::storage::object_stores_built();

        let table = Table::new(&QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro()).await?;
        assert!(table.is_metadata_table_enabled());
        let rows: usize = table
            .read(&ReadOptions::new())
            .await?
            .iter()
            .map(|batch| batch.num_rows())
            .sum();
        assert!(rows > 0);
        assert!(table.compute_table_stats(None).await.is_some());
        assert!(
            table.cached_metadata_table.initialized(),
            "the plan must have opened the metadata table, not fallen back to listing"
        );

        assert_eq!(
            crate::storage::object_stores_built() - before,
            1,
            "a table open, plan and read must share one object store"
        );
        Ok(())
    }

    /// The condition an incremental read is refused on.
    ///
    /// Archived commits are not enumerated unless
    /// `hoodie.internal.timeline.archived.enabled` is set, so a window reaching
    /// below the active timeline would report fewer changes than it covers.
    ///
    /// Both directions are asserted: a window inside the active timeline must
    /// pass, or every incremental read of an archived table would fail.
    #[tokio::test]
    async fn test_window_predating_the_active_timeline_is_reported() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await?;

        let boundary = hudi_table
            .timeline
            .earliest_active_instant
            .clone()
            .expect("fixture has an active timeline");

        // A start below the boundary: the window covers commits that are no
        // longer enumerable.
        assert_eq!(
            hudi_table.window_predates_active_timeline("00000000000000"),
            Some(boundary.as_str()),
            "a start below the active timeline must be reported with the boundary"
        );

        // The boundary itself, and anything after it, is wholly inside the
        // active timeline.
        assert!(
            hudi_table
                .window_predates_active_timeline(&boundary)
                .is_none(),
            "a window starting exactly at the boundary covers no archived commit"
        );
        // Hudi compares instant times lexicographically, so appending any
        // character yields a string that sorts strictly after the boundary —
        // i.e. a window that opens inside the active timeline.
        let after = format!("{boundary}9");
        assert!(
            hudi_table.window_predates_active_timeline(&after).is_none(),
            "a window inside the active timeline must not be refused"
        );

        // A seconds-only start names the boundary's first millisecond, as the
        // selector reads it, so it is not before a boundary at that millisecond.
        let mut at_a_whole_second = hudi_table.clone();
        at_a_whole_second.timeline.earliest_active_instant = Some("20261225120000000".to_string());
        assert!(
            at_a_whole_second
                .window_predates_active_timeline("20261225120000")
                .is_none()
        );
        assert!(
            at_a_whole_second
                .window_predates_active_timeline("20261225115959")
                .is_some()
        );
        Ok(())
    }

    /// An archived instant that adds no rows to an incremental window does not
    /// refuse it: a compaction or log compaction (a `commit` or `deltacommit`
    /// whose plan the history holds), a clean or a rollback. An archived data
    /// write completing in the same window still does.
    #[tokio::test]
    async fn test_window_an_archived_table_service_completed_in_is_read() {
        use crate::timeline::lsm_tree::tests::history_file_with_actions;
        use arrow_array::{Int64Array, StringArray};

        let batch = |id: &str| {
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Utf8, false),
                    Field::new("value", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![id])),
                    Arc::new(Int64Array::from(vec![1])),
                ],
            )
            .unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let mut table = Table::create(base_uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let mut completed = Vec::new();
        for id in ["a", "b", "c"] {
            let result = table.upsert([batch(id)]).await.unwrap();
            completed.push(result.completion_time.unwrap());
        }
        let before = |instant: &str, millis: i64| {
            const FORMAT: &str = "%Y%m%d%H%M%S%3f";
            (chrono::NaiveDateTime::parse_from_str(instant, FORMAT).unwrap()
                - chrono::TimeDelta::milliseconds(millis))
            .format(FORMAT)
            .to_string()
        };
        let boundary = Table::new(base_uri)
            .await
            .unwrap()
            .timeline
            .earliest_active_instant
            .clone()
            .unwrap();
        let history = dir.path().join(".hoodie/timeline/history");
        std::fs::create_dir_all(&history).unwrap();
        // Each archived instant is requested before the boundary and completes
        // inside the window that starts at the first commit's completion.
        let publish = |version: usize, rows: &[(String, &str, Option<&[u8]>)]| {
            let rows: Vec<_> = rows
                .iter()
                .map(|(requested, action, plan)| {
                    (
                        requested.as_str(),
                        Some(completed[1].as_str()),
                        *action,
                        *plan,
                    )
                })
                .collect();
            let name = format!("{}_{}_0.parquet", rows[0].0, rows[rows.len() - 1].0);
            let bytes = history_file_with_actions(&rows);
            std::fs::write(history.join(&name), &bytes).unwrap();
            std::fs::write(
                history.join(format!("manifest_{version}")),
                format!(
                    r#"{{"files":[{{"fileName":"{name}","fileLen":{}}}]}}"#,
                    bytes.len()
                ),
            )
            .unwrap();
            std::fs::write(history.join("_version_"), version.to_string()).unwrap();
        };
        let plan: Option<&[u8]> = Some(b"plan");
        let table_services = vec![
            (before(&boundary, 5), "commit", plan),
            (before(&boundary, 4), "deltacommit", plan),
            (before(&boundary, 3), "clean", plan),
            (before(&boundary, 2), "rollback", None),
        ];
        publish(1, &table_services);
        let window = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp(&completed[0]);
        let rows =
            |batches: Vec<RecordBatch>| batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let table = Table::new(base_uri).await.unwrap();
        assert!(completed[0] >= boundary);
        assert_eq!(rows(table.read(&window).await.unwrap()), 2);
        // An empty window misses nothing, even before the active timeline.
        let long_before = before(&boundary, 10_000);
        let empty = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp(&long_before)
            .with_end_timestamp(&long_before);
        assert_eq!(rows(table.read(&empty).await.unwrap()), 0);
        // No start means from the beginning, so a window up to a bootstrap
        // instant time, which sorts below every other, is not empty.
        let from_the_beginning = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_end_timestamp("00000000000002");
        assert!(matches!(
            table.read(&from_the_beginning).await.unwrap_err(),
            CoreError::Unsupported(_)
        ));

        let data_write = before(&boundary, 1);
        let mut with_data_write = table_services;
        with_data_write.push((data_write.clone(), "deltacommit", None));
        publish(2, &with_data_write);
        let err = Table::new(base_uri)
            .await
            .unwrap()
            .read(&window)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, CoreError::Unsupported(message) if message.contains(&data_write)),
            "{err}"
        );
    }

    /// An archived commit is requested before the earliest active instant
    /// (unless the table was archived beyond a savepoint), but on layout 2 can
    /// complete after it, so a window starting at or after the boundary can
    /// still reach it. A handle reads the history once per timeline
    /// listing, however many windows it checks.
    #[tokio::test]
    async fn test_window_an_archived_commit_completed_in_is_refused() {
        use crate::storage::counting::CountingObjectStore;
        use crate::timeline::lsm_tree::tests::history_file;
        use arrow_array::{Int64Array, StringArray};
        use object_store::local::LocalFileSystem;

        let batch = |id: &str| {
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Utf8, false),
                    Field::new("value", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![id])),
                    Arc::new(Int64Array::from(vec![1])),
                ],
            )
            .unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let mut table = Table::create(base_uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let mut completed = Vec::new();
        for id in ["a", "b", "c"] {
            let result = table.upsert([batch(id)]).await.unwrap();
            completed.push(result.completion_time.unwrap());
        }
        // Requested just before the first active commit; one completed after it,
        // one after every active commit.
        let before = |instant: &str, millis: i64| {
            const FORMAT: &str = "%Y%m%d%H%M%S%3f";
            (chrono::NaiveDateTime::parse_from_str(instant, FORMAT).unwrap()
                - chrono::TimeDelta::milliseconds(millis))
            .format(FORMAT)
            .to_string()
        };
        let boundary = Table::new(base_uri)
            .await
            .unwrap()
            .timeline
            .earliest_active_instant
            .clone()
            .unwrap();
        let (requested, late) = (before(&boundary, 2), before(&boundary, 1));
        let history = dir.path().join(".hoodie/timeline/history");
        std::fs::create_dir_all(&history).unwrap();
        let publish = |version: usize, files: &[(String, Vec<u8>)]| {
            // Named by the manifest but absent: a file of instants requested over
            // a day before the boundary must not be read.
            let mut entries = vec![
                r#"{"fileName":"00000000000000001_00000000000000002_0.parquet","fileLen":100}"#
                    .to_string(),
            ];
            for (name, bytes) in files {
                std::fs::write(history.join(name), bytes).unwrap();
                entries.push(format!(
                    r#"{{"fileName":"{name}","fileLen":{}}}"#,
                    bytes.len()
                ));
            }
            std::fs::write(
                history.join(format!("manifest_{version}")),
                format!(r#"{{"files":[{}]}}"#, entries.join(",")),
            )
            .unwrap();
            std::fs::write(history.join("_version_"), version.to_string()).unwrap();
        };
        let first_file = (
            format!("{requested}_{late}_0.parquet"),
            history_file(&[
                (&requested, Some(&completed[1])),
                (&late, Some("99991231235959999")),
            ]),
        );
        publish(1, std::slice::from_ref(&first_file));

        let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
        let mut table = TableBuilder::from_base_uri(base_uri)
            .with_object_store(store)
            .build()
            .await
            .unwrap();
        // Listings of the archive folder, reads of `_version_` and reads of the
        // manifests.
        let lookups = || {
            (
                counts
                    .listed_prefixes()
                    .iter()
                    .filter(|prefix| prefix.ends_with("timeline/history"))
                    .count(),
                counts.requests_to("history/_version_").1,
                counts.requests_to("history/manifest_1").1
                    + counts.requests_to("history/manifest_2").1,
            )
        };
        let file_reads = || counts.requests_to(&first_file.0).1;
        assert!(completed[0] >= boundary);
        let window_from = |start: &str| {
            ReadOptions::new()
                .with_query_type(QueryType::Incremental)
                .with_start_timestamp(start)
        };
        let rows =
            |batches: Vec<RecordBatch>| batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        assert_eq!(lookups(), (0, 0, 0));
        let err = table.read(&window_from(&completed[0])).await.unwrap_err();
        assert!(
            matches!(&err, CoreError::Unsupported(message)
                if message.contains(&requested) && message.contains(&completed[1])),
            "{err}"
        );
        assert_eq!(lookups(), (1, 1, 1));
        let read_once = file_reads();
        assert!(read_once > 0);

        // The archived commit completed at the start, so the window leaves it out.
        let after_archived = window_from(&completed[1]);
        assert_eq!(rows(table.read(&after_archived).await.unwrap()), 1);
        // The other completed after the window ends, at the latest completion.
        let up_to_date = window_from(&completed[2]);
        assert_eq!(rows(table.read(&up_to_date).await.unwrap()), 0);
        // A caller that plans slices and builds a reader checks the window twice.
        table.get_file_slices(&after_archived).await.unwrap();
        table
            .create_file_group_reader_with_options(Some(&after_archived), empty_options())
            .await
            .unwrap();
        // None of them, nor a clone of the handle, read the history again.
        table.clone().read(&after_archived).await.unwrap();
        assert_eq!((lookups(), file_reads()), ((1, 1, 1), read_once));

        // A write reloads the timeline, and the next window reads the history as
        // it is then.
        let archived_since = before(&boundary, 3 * 60 * 60 * 1000);
        publish(
            2,
            &[
                first_file.clone(),
                (
                    format!("{archived_since}_{archived_since}_0.parquet"),
                    history_file(&[(&archived_since, Some(&completed[2]))]),
                ),
            ],
        );
        table.upsert([batch("d")]).await.unwrap();
        let before_read = lookups();
        let err = table.read(&after_archived).await.unwrap_err();
        assert!(
            matches!(&err, CoreError::Unsupported(message) if message.contains(&archived_since)),
            "{err}"
        );
        let (lists, versions, manifests) = lookups();
        assert_eq!(
            (lists, versions, manifests),
            (before_read.0 + 1, before_read.1 + 1, before_read.2 + 1)
        );

        // With an unreadable manifest, a lookup that reads the history fails,
        // which shows the two that pass read nothing: an empty window, and one
        // starting over a day after the boundary.
        let table = Table::new(base_uri).await.unwrap();
        let manifest = std::fs::read(history.join("manifest_2")).unwrap();
        std::fs::write(history.join("manifest_2"), "not a manifest").unwrap();
        let lookup = |after: &str, up_to: &str| {
            let (after, up_to) = (after.to_string(), up_to.to_string());
            let timeline = &table.timeline;
            async move { timeline.archived_instant_completed_in(&after, &up_to).await }
        };
        assert!(lookup(&completed[0], &completed[2]).await.is_err());
        assert_eq!(lookup(&completed[2], &completed[2]).await.unwrap(), None);
        assert_eq!(
            lookup("20991231000000000", "20991231000000001")
                .await
                .unwrap(),
            None
        );
        // The failure is not kept. A window starting 25 hours after the boundary
        // needs only instants from an hour before it, yet what it reads serves
        // the earlier window too.
        std::fs::write(history.join("manifest_2"), manifest).unwrap();
        let day_later = before(&boundary, -25 * 60 * 60 * 1000);
        assert_eq!(lookup(&day_later, "99991231235959998").await.unwrap(), None);
        assert_eq!(
            lookup(&completed[1], &completed[2]).await.unwrap(),
            Some((archived_since, completed[2].clone()))
        );
    }

    mod test_parse_write_filter {
        use super::super::parse_write_filter;
        use crate::expr::ExprOperator;

        #[test]
        fn test_parse_write_filter_in_with_parens_strips_quotes() {
            let filter = parse_write_filter("id IN ('a', 'b')").unwrap();
            assert_eq!(filter.operator, ExprOperator::In);
            assert_eq!(filter.values, vec!["a".to_string(), "b".to_string()]);
        }

        #[test]
        fn test_parse_write_filter_not_in_parses_as_not_in() {
            let filter = parse_write_filter("id NOT IN ('a')").unwrap();
            assert_eq!(filter.operator, ExprOperator::NotIn);
            assert_eq!(filter.field, "id");
            assert_eq!(filter.values, vec!["a".to_string()]);
        }

        #[test]
        fn test_parse_write_filter_or_clause_errors_instead_of_silent_no_match() {
            let err = parse_write_filter("id = 'a' OR id = 'b'").unwrap_err();
            assert!(err.to_string().contains("single comparison"), "{err}");
        }

        #[test]
        fn test_parse_write_filter_refuses_unquoted_and_or() {
            for filter in [
                "id != a AND value > 3",
                "id = a or id = b",
                "id NOT IN ('a') AND id IN ('b')",
                "id IN ('a') OR(id = 'b')",
                "value > 3 AND id = 'a'",
                "id != a\tAND value > 3",
                "id != a AND(value > 3)",
            ] {
                let err = parse_write_filter(filter).unwrap_err();
                assert!(
                    err.to_string().contains("AND/OR are not supported"),
                    "{filter}: {err}"
                );
            }
        }

        #[test]
        fn test_parse_write_filter_keeps_and_or_inside_quotes_and_words() {
            let filter = parse_write_filter("band = 'rock AND roll'").unwrap();
            assert_eq!(filter.field, "band");
            assert_eq!(filter.values, vec!["rock AND roll".to_string()]);
            let filter = parse_write_filter("brand IN (\"or\", andes)").unwrap();
            assert_eq!(filter.values, vec!["or".to_string(), "andes".to_string()]);
            let filter = parse_write_filter("name = \"O'Brien\"").unwrap();
            assert_eq!(filter.values, vec!["O'Brien".to_string()]);
            // An operator inside a quoted value is part of the value.
            let filter = parse_write_filter("note = 'x != y'").unwrap();
            assert_eq!(filter.field, "note");
            assert_eq!(filter.values, vec!["x != y".to_string()]);
        }

        #[test]
        fn test_parse_write_filter_keeps_and_or_as_whole_unquoted_values() {
            for (filter, value) in [
                ("state = OR", "OR"),
                ("slug = terms-and-conditions", "terms-and-conditions"),
                ("and = 1", "1"),
            ] {
                let parsed = parse_write_filter(filter).unwrap();
                assert_eq!(parsed.values, vec![value.to_string()], "{filter}");
            }
            let parsed = parse_write_filter("state IN (CA, OR)").unwrap();
            assert_eq!(parsed.values, vec!["CA".to_string(), "OR".to_string()]);
        }

        #[test]
        fn test_parse_write_filter_refuses_more_than_one_unquoted_token() {
            for filter in [
                "id != a && value > 3",
                "id != a || id != b",
                "id != a;",
                "id !== a",
                "city = new york",
                "id IN (a, b c)",
            ] {
                let err = parse_write_filter(filter).unwrap_err();
                assert!(
                    err.to_string().contains("single comparison"),
                    "{filter}: {err}"
                );
            }
            let filter = parse_write_filter("ts >= 2024-01-01T00:00:00").unwrap();
            assert_eq!(filter.values, vec!["2024-01-01T00:00:00".to_string()]);
        }

        #[test]
        fn test_parse_write_filter_keeps_a_quoted_empty_in_value() {
            let filter = parse_write_filter("id NOT IN ('a', '', )").unwrap();
            assert_eq!(filter.values, vec!["a".to_string(), String::new()]);
        }

        #[test]
        fn test_parse_write_filter_in_list_keeps_a_quoted_comma() {
            let filter = parse_write_filter("id IN ('a, b', c)").unwrap();
            assert_eq!(filter.values, vec!["a, b".to_string(), "c".to_string()]);
        }

        #[test]
        fn test_parse_write_filter_refuses_a_quote_left_inside_a_value() {
            for filter in ["id IN ('a', b')", "id NOT IN ('a)", "id = 'a", "id = 'a'b'"] {
                let err = parse_write_filter(filter).unwrap_err();
                assert!(
                    err.to_string().contains("single comparison"),
                    "{filter}: {err}"
                );
            }
        }

        #[test]
        fn test_parse_write_filter_simple_equality() {
            let filter = parse_write_filter("id = 'a'").unwrap();
            assert_eq!(filter.operator, ExprOperator::Eq);
            assert_eq!(filter.values, vec!["a".to_string()]);
        }
    }
    use crate::config::HUDI_CONF_DIR;
    use crate::config::internal::HudiInternalConfig;
    use crate::config::table::BaseFileFormatValue;
    use crate::config::table::HudiTableConfig::{
        BaseFileFormat, Checksum, DatabaseName, DropsPartitionFields, IsHiveStylePartitioning,
        IsPartitionPathUrlencoded, KeyGeneratorClass, OrderingFields, PartitionFields,
        PopulatesMetaFields, RecordKeyFields, TableName, TableType, TableVersion,
        TimelineLayoutVersion, TimelineTimezone,
    };
    use crate::config::util::empty_options;
    use crate::error::CoreError;
    use crate::metadata::meta_field::MetaField;
    use crate::storage::Storage;
    use crate::storage::util::join_url_segments;
    use crate::timeline::EARLIEST_START_TIMESTAMP;
    use hudi_test::util::EnvVarGuard;
    use hudi_test::{SampleTable, assert_arrow_field_names_eq, assert_avro_field_names_eq};
    use serial_test::serial;
    use std::collections::HashSet;
    use std::fs::canonicalize;
    use std::path::PathBuf;
    use std::{env, panic};

    /// Test helper that loads resolved `HudiConfigs` from a test data directory
    /// without constructing a full `Table`. Useful for testing config parsing
    /// with intentionally invalid values that would prevent table construction.
    async fn get_test_configs(table_dir_name: &str) -> Arc<HudiConfigs> {
        let base_url = Url::from_file_path(
            canonicalize(PathBuf::from("tests").join("data").join(table_dir_name)).unwrap(),
        )
        .unwrap();
        let mut resolver = crate::table::builder::OptionResolver::new_with_options(
            base_url.as_str(),
            [("hoodie.internal.skip.config.validation", "true")],
        );
        resolver.resolve_options().await.unwrap();
        Arc::new(HudiConfigs::new(resolver.hudi_options.iter()))
    }

    /// Test helper to create a new `Table` instance without validating the configuration.
    ///
    /// # Arguments
    ///
    /// * `table_dir_name` - Name of the table root directory; all under `crates/core/tests/data/`.
    async fn get_test_table_without_validation(table_dir_name: &str) -> Table {
        let base_url = Url::from_file_path(
            canonicalize(PathBuf::from("tests").join("data").join(table_dir_name)).unwrap(),
        )
        .unwrap();
        Table::new_with_options(
            base_url.as_str(),
            [("hoodie.internal.skip.config.validation", "true")],
        )
        .await
        .unwrap()
    }

    /// Test helper to get relative file paths from the table with filters.
    async fn get_file_paths_with_filters(
        table: &Table,
        filters: &[(&str, &str, &str)],
    ) -> Result<Vec<String>> {
        let mut file_paths = Vec::new();
        let base_url = table.base_url();
        let options = ReadOptions::new().with_filters(filters.iter().copied())?;
        for f in table.get_file_slices(&options).await? {
            let Some(relative_path) = f.base_file_relative_path()? else {
                continue;
            };
            let file_url = join_url_segments(&base_url, &[relative_path.as_str()])?;
            file_paths.push(file_url.to_string());
        }
        Ok(file_paths)
    }

    /// A scan memory budget lowers the core fan-out's concurrency; without one
    /// the ceiling stands: the configured value when set, the core count
    /// otherwise.
    ///
    /// Pins the wiring rather than the arithmetic — `slices_in_flight` has its
    /// own tests, and passing those tells you nothing about whether this path
    /// calls it. The equivalent wiring on the DataFusion side was claimed,
    /// compiled, and shipped absent; this is the same class of gap on the core
    /// path.
    #[tokio::test]
    async fn a_scan_memory_budget_lowers_the_core_fan_out() {
        use crate::file_group::base_file::BaseFile;
        use crate::file_group::file_slice::FileSlice;
        use crate::storage::file_metadata::FileMetadata;
        use std::str::FromStr;

        // Log files with recorded sizes: an unmeasured slice is unestimatable and
        // floors at 1, which would make the bounded arm pass for the wrong reason.
        let slices: Vec<FileSlice> = (0..4)
            .map(|i| {
                let name = format!("a{i}0000-0000-0000-0000-00000000000{i}-0_0-1-0_001.parquet");
                let mut fs = FileSlice::new(BaseFile::from_str(&name).unwrap(), String::new());
                let log = format!(".a{i}0000-0000-0000-0000-00000000000{i}-0_002.log.1_0-1-0");
                let mut lf = crate::file_group::log_file::LogFile::from_str(&log).unwrap();
                lf.file_metadata = Some(FileMetadata::new(&log, 8 * 1024 * 1024));
                fs.log_files.insert(lf);
                fs
            })
            .collect();

        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let unbounded = Table::new(base_url.as_str()).await.unwrap();
        let cores = std::thread::available_parallelism().unwrap().get();
        assert_eq!(
            unbounded.bounded_read_concurrency(&slices),
            cores,
            "with no budget and no configured ceiling, the core count stands"
        );
        let slice_refs: Vec<&FileSlice> = slices.iter().collect();
        assert_eq!(
            unbounded.bounded_read_concurrency_for(&slice_refs),
            4,
            "the metadata read keeps the config's own default"
        );
        let configured = Table::new_with_options(
            base_url.as_str(),
            [(HudiReadConfig::FileSliceReadConcurrency.as_ref(), "3")],
        )
        .await
        .unwrap();
        assert_eq!(
            configured.bounded_read_concurrency(&slices),
            3,
            "with no budget the configured ceiling stands"
        );
        assert_eq!(
            configured.bounded_read_concurrency_for(&slice_refs),
            3,
            "a configured ceiling applies to the metadata read too"
        );

        // Each slice estimates at 66 MiB + 4 x 8 MiB = 98 MiB, so 128 MiB admits one.
        let bounded = Table::new_with_options(
            base_url.as_str(),
            [("hoodie.read.scan.max.memory.size", "134217728")],
        )
        .await
        .unwrap();
        assert_eq!(
            bounded.bounded_read_concurrency(&slices),
            1,
            "a 128 MiB budget must admit one 98 MiB slice, not the ceiling"
        );
    }

    /// `read_stream` returns exactly what `read` returns, and the slice
    /// concurrency ceiling changes neither.
    ///
    /// The invariant this pins is the documented contract at
    /// `read_snapshot_stream_inner`: the streaming path reads slices sequentially,
    /// so `hoodie.read.file.slice.read.concurrency` does not apply to it. Setting
    /// the ceiling to 1 and to 8 must produce the same rows as the eager read —
    /// if a future change made the stream fan out, the row totals would still
    /// match, but the config would start mattering, and this test is where that
    /// divergence gets noticed.
    ///
    /// It does not prove sequentiality. Nothing observable from outside
    /// distinguishes one slice in flight from four; the contract is asserted by
    /// the doc comment and by `.then`, and this test pins the consequence a caller
    /// can actually check.
    #[tokio::test]
    async fn read_stream_matches_read_and_ignores_the_slice_ceiling() -> Result<()> {
        use futures::StreamExt;

        // A partitioned fixture, because the point is several file slices: on a
        // single-slice table this test cannot tell "read every slice" from "read
        // the first", and a `.take(1)` mutation passes it.
        let base_url = SampleTable::V6ComplexkeygenHivestyle.url_to_cow();
        let eager = Table::new(base_url.as_str())
            .await?
            .read(&ReadOptions::new())
            .await?;
        let expected: usize = eager.iter().map(|b| b.num_rows()).sum();
        assert!(
            expected > 0,
            "the fixture must return rows, or nothing is pinned"
        );

        for ceiling in ["1", "8"] {
            let table = Table::new_with_options(
                base_url.as_str(),
                [(HudiReadConfig::FileSliceReadConcurrency.as_ref(), ceiling)],
            )
            .await?;
            let mut stream = table.read_stream(&ReadOptions::new()).await?;
            let mut rows = 0usize;
            while let Some(batch) = stream.next().await {
                rows += batch?.num_rows();
            }
            assert_eq!(
                rows, expected,
                "read_stream at concurrency={ceiling} must return the eager row count"
            );
        }
        Ok(())
    }

    /// A table that does not populate meta fields can still have them in its
    /// base files; `read_stream` returns the table's columns for it, as `read`
    /// does, not the file's.
    #[tokio::test]
    async fn read_stream_returns_read_columns_when_base_files_carry_unpopulated_meta_fields()
    -> Result<()> {
        use futures::TryStreamExt;

        let base_url = SampleTable::V6SimplekeygenHivestyleNoMetafields.url_to_mor_parquet();
        let table = Table::new(base_url.as_str()).await?;
        let names = |schema: &Schema| -> Vec<String> {
            schema.fields().iter().map(|f| f.name().clone()).collect()
        };
        let expected = names(&table.get_schema().await?);
        assert!(!expected.iter().any(|name| name.starts_with("_hoodie_")));

        let eager = table.read(&ReadOptions::new()).await?;
        let streamed: Vec<RecordBatch> = table
            .read_stream(&ReadOptions::new())
            .await?
            .try_collect()
            .await?;
        for batch in eager.iter().chain(&streamed) {
            assert_eq!(names(&batch.schema()), expected);
        }
        // The same rows with the same values, in whatever order each read emits them.
        let sorted = |batches: &[RecordBatch]| -> Result<RecordBatch> {
            let batch = arrow::compute::concat_batches(&batches[0].schema(), batches)?;
            let indices = crate::util::arrow::lexsort_to_indices(batch.columns(), false);
            Ok(arrow::compute::take_record_batch(&batch, &indices)?)
        };
        let eager = sorted(&eager)?;
        assert_eq!(eager.num_rows(), 4);
        assert_eq!(sorted(&streamed)?, eager);
        Ok(())
    }

    #[tokio::test]
    async fn test_hudi_table_get_hudi_options() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let hudi_options = hudi_table.hudi_options();
        for (k, v) in hudi_options.iter() {
            assert!(k.starts_with("hoodie."));
            assert!(!v.is_empty());
        }
    }

    #[tokio::test]
    async fn test_hudi_table_get_storage_options() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();

        let cloud_prefixes: HashSet<_> = Storage::CLOUD_STORAGE_PREFIXES
            .iter()
            .map(|prefix| prefix.to_lowercase())
            .collect();

        for (key, value) in hudi_table.storage_options.iter() {
            let key_lower = key.to_lowercase();
            assert!(
                cloud_prefixes
                    .iter()
                    .any(|prefix| key_lower.starts_with(prefix)),
                "Storage option key '{key}' should start with a cloud storage prefix"
            );
            assert!(
                !value.is_empty(),
                "Storage option value for key '{key}' should not be empty"
            );
        }
    }

    #[tokio::test]
    async fn test_hudi_table_storage_options_accessor_and_is_mor() {
        let cow_base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let cow_table = Table::new(cow_base_url.as_str()).await.unwrap();
        assert_eq!(
            cow_table.storage_options(),
            cow_table.storage_options.as_ref().clone()
        );
        assert!(!cow_table.is_mor());

        let mor_base_url =
            SampleTable::V6SimplekeygenNonhivestyleOverwritetable.url_to_mor_parquet();
        let mor_table = Table::new(mor_base_url.as_str()).await.unwrap();
        assert!(mor_table.is_mor());
    }

    #[cfg(feature = "datafusion")]
    #[tokio::test]
    async fn test_hudi_table_register_storage() {
        use datafusion::execution::runtime_env::RuntimeEnv;
        use std::sync::Arc;

        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let runtime_env = Arc::new(RuntimeEnv::default());
        hudi_table.register_storage(runtime_env);
    }

    #[tokio::test]
    #[serial(env_vars)]
    async fn hudi_table_get_schema_from_empty_table_without_create_schema() {
        let table = get_test_table_without_validation("table_props_no_create_schema").await;

        let schema = table.get_schema().await;
        assert!(schema.is_err());
        assert!(matches!(schema.unwrap_err(), CoreError::SchemaNotFound(_)));

        let schema = table.get_schema_in_avro_str().await;
        assert!(schema.is_err());
        assert!(matches!(schema.unwrap_err(), CoreError::SchemaNotFound(_)));
    }

    #[tokio::test]
    async fn hudi_table_get_schema_from_empty_table_resolves_to_table_create_schema() {
        for base_url in SampleTable::V6Empty.urls() {
            let hudi_table = Table::new(base_url.as_str()).await.unwrap();

            // Validate the Arrow schema without meta fields
            let schema = hudi_table.get_schema().await;
            assert!(schema.is_ok());
            let schema = schema.unwrap();
            assert_arrow_field_names_eq!(schema, ["id", "name", "isActive"]);

            // Validate the Arrow schema with meta fields
            let schema = hudi_table.get_schema_with_meta_fields().await;
            assert!(schema.is_ok());
            let schema = schema.unwrap();
            assert_arrow_field_names_eq!(
                schema,
                [MetaField::field_names(), vec!["id", "name", "isActive"]].concat()
            );

            // Validate the Avro schema without meta fields
            let avro_schema = hudi_table.get_schema_in_avro_str().await;
            assert!(avro_schema.is_ok());
            let avro_schema = avro_schema.unwrap();
            assert_avro_field_names_eq!(&avro_schema, ["id", "name", "isActive"]);

            // Validate the Avro schema with meta fields
            let avro_schema = hudi_table.get_schema_in_avro_str_with_meta_fields().await;
            assert!(avro_schema.is_ok());
            let avro_schema = avro_schema.unwrap();
            assert_avro_field_names_eq!(
                &avro_schema,
                [
                    MetaField::field_names().as_slice(),
                    &["id", "name", "isActive"]
                ]
                .concat()
            );
        }
    }

    #[tokio::test]
    async fn hudi_table_get_schema() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let original_field_names = [
            "id",
            "name",
            "isActive",
            "byteField",
            "shortField",
            "intField",
            "longField",
            "floatField",
            "doubleField",
            "decimalField",
            "dateField",
            "timestampField",
            "binaryField",
            "arrayField",
            "mapField",
            "structField",
        ];

        // Check Arrow schema without meta fields
        let arrow_schema = hudi_table.get_schema().await;
        assert!(arrow_schema.is_ok());
        let arrow_schema = arrow_schema.unwrap();
        assert_arrow_field_names_eq!(arrow_schema, original_field_names);

        // Check Arrow schema with meta fields
        let arrow_schema = hudi_table.get_schema_with_meta_fields().await;
        assert!(arrow_schema.is_ok());
        let arrow_schema = arrow_schema.unwrap();
        assert_arrow_field_names_eq!(
            arrow_schema,
            [MetaField::field_names(), original_field_names.to_vec()].concat()
        );

        // Check Avro schema without meta fields
        let avro_schema = hudi_table.get_schema_in_avro_str().await;
        assert!(avro_schema.is_ok());
        let avro_schema = avro_schema.unwrap();
        assert_avro_field_names_eq!(&avro_schema, original_field_names);
    }

    #[tokio::test]
    async fn hudi_table_get_partition_schema() {
        let base_url = SampleTable::V6TimebasedkeygenNonhivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let schema = hudi_table.get_partition_schema().await;
        assert!(schema.is_ok());
        let schema = schema.unwrap();
        assert_arrow_field_names_eq!(schema, [MetaField::PartitionPath.as_ref()]);
    }

    #[tokio::test]
    async fn hudi_table_get_partition_schema_uses_config_order_not_table_schema_order() {
        // V6ComplexkeygenHivestyle declares PARTITIONED BY (byteField, shortField).
        // The returned partition schema must follow the partition.fields config order,
        // which also matches the on-disk partition path order: byteField=.../shortField=...
        let base_url = SampleTable::V6ComplexkeygenHivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let schema = hudi_table.get_partition_schema().await.unwrap();
        assert_arrow_field_names_eq!(schema, ["byteField", "shortField"]);
    }

    /// Asserts that every batch `read` and `read_stream` return for `options`
    /// has the fields `get_read_schema` declares, and returns the declared schema.
    async fn assert_read_schema_matches_read(table: &Table, options: &ReadOptions) -> Schema {
        use futures::TryStreamExt;
        let declared = table.get_read_schema(options).await.unwrap();
        let eager = table.read(options).await.unwrap();
        let streamed: Vec<RecordBatch> = table
            .read_stream(options)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        for batches in [&eager, &streamed] {
            assert!(!batches.is_empty(), "the read returned no batch to compare");
            for batch in batches {
                assert_eq!(batch.schema().fields(), declared.fields());
            }
        }
        declared
    }

    #[tokio::test]
    async fn hudi_table_get_read_schema_matches_read_batches() {
        use hudi_test::QuickstartTripsTable;
        let tables = [
            SampleTable::V6Nonpartitioned.path_to_cow(),
            SampleTable::V9TxnsNonpartMeta.path_to_mor_avro(),
            SampleTable::V8SimplekeygenHivestyleNoMetafields.path_to_cow(),
            SampleTable::V6SimplekeygenHivestyleNoMetafields.path_to_mor_parquet(),
            SampleTable::V9TxnsSimpleMeta.path_to_mor_avro(),
            QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro(),
            QuickstartTripsTable::MorLayoutAllDataTypes.path_to_mor_avro(),
            QuickstartTripsTable::MorLayoutNullContainers.path_to_mor_avro(),
            QuickstartTripsTable::MorEvoAddCol.path_to_mor_avro(),
            QuickstartTripsTable::MorEvoPromotion.path_to_mor_avro(),
        ];
        for path in tables {
            let table = Table::new(&path).await.unwrap();
            let full = assert_read_schema_matches_read(&table, &ReadOptions::new()).await;
            let populates_meta_fields: bool = table
                .hudi_configs
                .get_or_default(HudiTableConfig::PopulatesMetaFields)
                .into();
            let expected = if populates_meta_fields {
                table.get_schema_with_meta_fields().await.unwrap()
            } else {
                table.get_schema().await.unwrap()
            };
            assert_eq!(full.fields(), expected.fields(), "{path}");

            // A projection keeps its own order, not the table's.
            let names = full.fields().iter().map(|f| f.name().clone());
            let reversed: Vec<String> = names.rev().take(2).collect();
            let options = ReadOptions::new().with_projection(reversed.clone());
            let projected = assert_read_schema_matches_read(&table, &options).await;
            let projected: Vec<&str> = projected
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            assert_eq!(projected, reversed, "{path}");
        }
    }

    #[tokio::test]
    async fn hudi_table_get_read_schema_without_matching_rows_or_commits() {
        use futures::StreamExt;
        let table = Table::new(&SampleTable::V6Nonpartitioned.path_to_cow())
            .await
            .unwrap();
        let options = ReadOptions::new()
            .with_filters([("id", "=", "-1")])
            .unwrap()
            .with_projection(["name", "id"]);
        assert!(
            table
                .read_stream(&options)
                .await
                .unwrap()
                .next()
                .await
                .is_none()
        );
        let schema = table.get_read_schema(&options).await.unwrap();
        assert_arrow_field_names_eq!(schema, ["name", "id"]);

        let err = table
            .get_read_schema(&ReadOptions::new().with_projection(["no_such_column"]))
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::Schema(_)), "{err}");

        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().join("t").to_str().unwrap().to_string();
        let created = Table::create(base_uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        assert!(created.read(&ReadOptions::new()).await.unwrap().is_empty());
        let schema = created.get_read_schema(&ReadOptions::new()).await.unwrap();
        assert!(schema.fields().is_empty());
        let projected = ReadOptions::new().with_projection(["id"]);
        assert!(created.read(&projected).await.unwrap().is_empty());
        let schema = created.get_read_schema(&projected).await.unwrap();
        assert!(schema.fields().is_empty());
    }

    /// A created table with no commit still gets a file group reader, and its
    /// empty plan reads no rows, as `read` returns none.
    #[tokio::test]
    async fn hudi_table_create_file_group_reader_without_commits() {
        for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
            let dir = tempfile::tempdir().unwrap();
            let table = Table::create(dir.path().to_str().unwrap())
                .with_table_name("t")
                .with_table_type(table_type.clone())
                .with_record_key_fields(["id"])
                .create()
                .await
                .unwrap();
            let options = ReadOptions::new();
            for read_options in [None, Some(&options)] {
                let reader = table
                    .create_file_group_reader_with_options(
                        read_options,
                        std::iter::empty::<(&str, &str)>(),
                    )
                    .await
                    .unwrap();
                let mut num_rows = 0;
                for slice in table.get_file_slices(&options).await.unwrap() {
                    num_rows += reader
                        .read_file_slice(&slice, &options)
                        .await
                        .unwrap()
                        .num_rows();
                }
                assert_eq!(num_rows, 0, "{table_type:?}");
            }
            assert!(table.read(&options).await.unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn hudi_table_get_read_schema_reports_an_unreadable_commit() {
        let path = SampleTable::V6Nonpartitioned.path_to_cow_fresh();
        let latest = std::fs::read_dir(std::path::Path::new(&path).join(".hoodie"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|p| p.extension().is_some_and(|ext| ext == "commit"))
            .max()
            .unwrap();
        std::fs::write(latest, "{}").unwrap();
        let table = Table::new(&path).await.unwrap();
        let err = table
            .get_read_schema(&ReadOptions::new())
            .await
            .unwrap_err();
        assert!(matches!(err, CoreError::CommitMetadata(_)), "{err}");
    }

    #[tokio::test]
    #[serial(env_vars)]
    async fn validate_invalid_table_props() {
        let configs = get_test_configs("table_props_invalid").await;
        assert!(
            configs.validate(BaseFileFormat).is_err(),
            "required config is missing"
        );
        assert!(configs.validate(Checksum).is_err());
        assert!(
            configs.validate(DatabaseName).is_ok(),
            "non-required config is missing"
        );
        assert!(configs.validate(DropsPartitionFields).is_err());
        assert!(configs.validate(IsHiveStylePartitioning).is_err());
        assert!(configs.validate(IsPartitionPathUrlencoded).is_err());
        assert!(
            configs.validate(KeyGeneratorClass).is_ok(),
            "non-required config is missing"
        );
        assert!(
            configs.validate(PartitionFields).is_ok(),
            "non-required config is missing"
        );
        assert!(
            configs.validate(OrderingFields).is_ok(),
            "non-required config is missing"
        );
        assert!(
            configs.validate(PopulatesMetaFields).is_ok(),
            "non-required config is missing"
        );
        assert!(
            configs.validate(RecordKeyFields).is_ok(),
            "non-required config is missing"
        );
        assert!(
            configs.validate(TableName).is_err(),
            "required config is missing"
        );
        assert!(
            configs.validate(TableType).is_ok(),
            "Valid table type value"
        );
        assert!(configs.validate(TableVersion).is_err());
        assert!(configs.validate(TimelineLayoutVersion).is_err());
        assert!(
            configs.validate(TimelineTimezone).is_ok(),
            "non-required config is missing"
        );
    }

    #[tokio::test]
    #[serial(env_vars)]
    async fn get_invalid_table_props() {
        let _env = EnvVarGuard::save([HUDI_CONF_DIR]);
        unsafe {
            env::remove_var(HUDI_CONF_DIR);
        }
        let configs = get_test_configs("table_props_invalid").await;
        assert!(configs.get(BaseFileFormat).is_err());
        assert!(configs.get(Checksum).is_err());
        assert!(configs.get(DatabaseName).is_err());
        assert!(configs.get(DropsPartitionFields).is_err());
        assert!(configs.get(IsHiveStylePartitioning).is_err());
        assert!(configs.get(IsPartitionPathUrlencoded).is_err());
        assert!(configs.get(KeyGeneratorClass).is_err());
        assert!(configs.get(PartitionFields).is_err());
        assert!(configs.get(OrderingFields).is_err());
        assert!(configs.get(PopulatesMetaFields).is_err());
        assert!(configs.get(RecordKeyFields).is_err());
        assert!(configs.get(TableName).is_err());
        assert!(configs.get(TableType).is_ok(), "Valid table type value");
        assert!(configs.get(TableVersion).is_err());
        assert!(configs.get(TimelineLayoutVersion).is_err());
        assert!(configs.get(TimelineTimezone).is_err());
    }

    #[tokio::test]
    #[serial(env_vars)]
    async fn get_default_for_invalid_table_props() {
        let _env = EnvVarGuard::save([HUDI_CONF_DIR]);
        unsafe {
            env::remove_var(HUDI_CONF_DIR);
        }
        let configs = get_test_configs("table_props_invalid").await;
        let actual: String = configs.get_or_default(BaseFileFormat).into();
        assert_eq!(actual, "parquet");
        assert!(panic::catch_unwind(|| configs.get_or_default(Checksum)).is_err());
        let actual: String = configs.get_or_default(DatabaseName).into();
        assert_eq!(actual, "default");
        let actual: bool = configs.get_or_default(DropsPartitionFields).into();
        assert!(!actual);
        let actual: bool = configs.get_or_default(IsHiveStylePartitioning).into();
        assert!(!actual);
        let actual: bool = configs.get_or_default(IsPartitionPathUrlencoded).into();
        assert!(!actual);
        assert!(panic::catch_unwind(|| configs.get_or_default(KeyGeneratorClass)).is_err());
        let actual: Vec<String> = configs.get_or_default(PartitionFields).into();
        assert!(actual.is_empty());
        assert!(panic::catch_unwind(|| configs.get_or_default(OrderingFields)).is_err());
        let actual: bool = configs.get_or_default(PopulatesMetaFields).into();
        assert!(actual);
        assert!(panic::catch_unwind(|| configs.get_or_default(RecordKeyFields)).is_err());
        assert!(panic::catch_unwind(|| configs.get_or_default(TableName)).is_err());
        let actual: String = configs.get_or_default(TableType).into();
        assert_eq!(actual, "COPY_ON_WRITE");
        assert!(panic::catch_unwind(|| configs.get_or_default(TableVersion)).is_err());
        assert!(panic::catch_unwind(|| configs.get_or_default(TimelineLayoutVersion)).is_err());
        let actual: String = configs.get_or_default(TimelineTimezone).into();
        assert_eq!(actual, "local");
    }

    #[tokio::test]
    #[serial(env_vars)]
    async fn get_valid_table_props() {
        let table = get_test_table_without_validation("table_props_valid").await;
        let configs = table.hudi_configs;
        let actual: String = configs.get(BaseFileFormat).unwrap().into();
        assert_eq!(actual, "parquet");
        let actual: isize = configs.get(Checksum).unwrap().into();
        assert_eq!(actual, 3761586722);
        let actual: String = configs.get(DatabaseName).unwrap().into();
        assert_eq!(actual, "db");
        let actual: bool = configs.get(DropsPartitionFields).unwrap().into();
        assert!(!actual);
        let actual: bool = configs.get(IsHiveStylePartitioning).unwrap().into();
        assert!(!actual);
        let actual: bool = configs.get(IsPartitionPathUrlencoded).unwrap().into();
        assert!(!actual);
        let actual: String = configs.get(KeyGeneratorClass).unwrap().into();
        assert_eq!(actual, "org.apache.hudi.keygen.SimpleKeyGenerator");
        let actual: Vec<String> = configs.get(PartitionFields).unwrap().into();
        assert_eq!(actual, vec!["city"]);
        let actual: Vec<String> = configs.get(OrderingFields).unwrap().into();
        assert_eq!(actual, vec!["ts"]);
        let actual: bool = configs.get(PopulatesMetaFields).unwrap().into();
        assert!(actual);
        let actual: Vec<String> = configs.get(RecordKeyFields).unwrap().into();
        assert_eq!(actual, vec!["uuid"]);
        let actual: String = configs.get(TableName).unwrap().into();
        assert_eq!(actual, "trips");
        let actual: String = configs.get(TableType).unwrap().into();
        assert_eq!(actual, "COPY_ON_WRITE");
        let actual: isize = configs.get(TableVersion).unwrap().into();
        assert_eq!(actual, 6);
        let actual: isize = configs.get(TimelineLayoutVersion).unwrap().into();
        assert_eq!(actual, 1);
        let actual: String = configs.get(TimelineTimezone).unwrap().into();
        assert_eq!(actual, "local");
    }

    #[tokio::test]
    #[serial(env_vars)]
    async fn get_global_table_props() {
        let _env = EnvVarGuard::save([HUDI_CONF_DIR]);
        unsafe {
            env::remove_var(HUDI_CONF_DIR);
        }
        // Without the environment variable HUDI_CONF_DIR
        let configs = get_test_configs("table_props_partial").await;
        assert!(configs.get(DatabaseName).is_err());
        assert!(configs.get(TableType).is_err());
        let actual: String = configs.get(TableName).unwrap().into();
        assert_eq!(actual, "trips");

        // Environment variable HUDI_CONF_DIR points to nothing
        let base_path = env::current_dir().unwrap();
        let hudi_conf_dir = base_path.join("random/wrong/dir");
        unsafe {
            env::set_var(HUDI_CONF_DIR, hudi_conf_dir.as_os_str());
        }
        let configs = get_test_configs("table_props_partial").await;
        assert!(configs.get(DatabaseName).is_err());
        assert!(configs.get(TableType).is_err());
        let actual: String = configs.get(TableName).unwrap().into();
        assert_eq!(actual, "trips");

        // With global config
        let base_path = env::current_dir().unwrap();
        let hudi_conf_dir = base_path.join("tests/data/hudi_conf_dir");
        unsafe {
            env::set_var(HUDI_CONF_DIR, hudi_conf_dir.as_os_str());
        }
        let table = get_test_table_without_validation("table_props_partial").await;
        let configs = table.hudi_configs;
        let actual: String = configs.get(DatabaseName).unwrap().into();
        assert_eq!(actual, "tmpdb");
        let actual: String = configs.get(TableType).unwrap().into();
        assert_eq!(actual, "MERGE_ON_READ");
        let actual: String = configs.get(TableName).unwrap().into();
        assert_eq!(actual, "trips");
        // Hudi's DFSPropertiesConfiguration splits each line on the delimiter
        // without Properties unescaping, so backslashes reach the value as written.
        assert_eq!(
            configs
                .as_options()
                .get("hoodie.write.lock.filesystem.path")
                .map(String::as_str),
            Some(r"C:\tmp\hudi\lock")
        );
    }

    #[tokio::test]
    async fn hudi_table_read_file_slice() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let batches = hudi_table
            .create_file_group_reader_with_options(None, empty_options())
            .await
            .unwrap()
            .read_file_slice_from_paths(
                "a079bdb3-731c-4894-b855-abfcd6921007-0_0-203-274_20240418173551906.parquet",
                Vec::<&str>::new(),
                &ReadOptions::new(),
            )
            .await
            .unwrap();
        assert_eq!(batches.num_rows(), 4);
        assert_eq!(batches.num_columns(), 21);
    }

    /// Regression test: the reader handed out by the public constructor must read an
    /// evolved table with the TABLE's schema, not the base file's.
    ///
    /// This constructor is what DataFusion and the Python bindings use. It never
    /// set the data schema, so a v2 read fell back to the base file's — and a
    /// base file written before `num` was promoted from int to long forced the
    /// log's 5000000000 back into i32, returning 705032704 with no error. The
    /// exact value is asserted because that is the whole failure: not a crash,
    /// a wrong number.
    #[tokio::test]
    async fn test_public_file_group_reader_reads_with_the_table_schema() {
        use crate::config::read::HudiReadConfig;
        use hudi_test::QuickstartTripsTable;

        let table_path = QuickstartTripsTable::MorEvoPromotion.path_to_mor_avro();
        let table = Table::new(&table_path).await.unwrap();
        let options = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2");

        let reader = table
            .create_file_group_reader_with_options(Some(&options), empty_options())
            .await
            .unwrap();
        let slices = table.get_file_slices(&options).await.unwrap();
        assert_eq!(slices.len(), 1, "fixture is a single non-partitioned slice");

        let batch = reader.read_file_slice(&slices[0], &options).await.unwrap();

        assert_eq!(
            batch.schema().field_with_name("num").unwrap().data_type(),
            &arrow_schema::DataType::Int64,
            "the promoted column must come back at the table's width"
        );
        let num = batch
            .column_by_name("num")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .expect("num is i64");
        let mut values: Vec<i64> = num.values().to_vec();
        values.sort_unstable();
        assert_eq!(
            values,
            vec![3, 4, 11, 5_000_000_000],
            "5000000000 must survive; reading it as i32 yielded 705032704"
        );
        assert_eq!(
            batch.schema().field_with_name("fnum").unwrap().data_type(),
            &arrow_schema::DataType::Float64,
            "the promoted float must not be narrowed back to f32 either"
        );
    }

    #[tokio::test]
    async fn hudi_table_read_snapshot_and_as_of() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();

        let snapshot_batches = hudi_table.read(&ReadOptions::new()).await.unwrap();
        assert!(!snapshot_batches.is_empty());
        let snapshot_rows = snapshot_batches
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>();
        assert!(snapshot_rows > 0);

        let as_of_batches = hudi_table
            .read(&ReadOptions::new().with_as_of_timestamp(&latest_timestamp))
            .await
            .unwrap();
        assert!(!as_of_batches.is_empty());
    }

    #[tokio::test]
    async fn empty_hudi_table_read_apis_return_empty() {
        use futures::{StreamExt, TryStreamExt};

        let base_url = SampleTable::V6Empty.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();

        let snapshot_batches = hudi_table.read(&ReadOptions::new()).await.unwrap();
        assert!(snapshot_batches.is_empty());

        let incremental_batches = hudi_table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(EARLIEST_START_TIMESTAMP),
            )
            .await
            .unwrap();
        assert!(incremental_batches.is_empty());

        let mut snapshot_stream = hudi_table.read_stream(&ReadOptions::new()).await.unwrap();
        assert!(snapshot_stream.next().await.is_none());

        let file_slices = hudi_table
            .get_file_slices_stream(&ReadOptions::new())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert!(file_slices.is_empty());
    }

    #[tokio::test]
    async fn hudi_table_read_snapshot_stream_returns_batches_with_options() -> Result<()> {
        use futures::TryStreamExt;

        let base_url = SampleTable::V6SimplekeygenNonhivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let options = ReadOptions::new()
            .with_filters([("byteField", ">=", "10")])?
            .with_projection(["id"])
            .with_batch_size(2)?;

        let stream = hudi_table.read_stream(&options).await.unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();
        assert!(!batches.is_empty());
        assert!(batches[0].column_by_name("id").is_some());
        Ok(())
    }

    /// The streaming read carries the completion gate too.
    ///
    /// It reaches the gate through its own pass-through, separate from the eager read's, and
    /// it is the path DataFusion and the Python binding use. The gold sweep only exercises
    /// the eager one, so without this a regression that disarmed the gate for every streaming
    /// read would leave the whole suite green — which is exactly what a mutation of the
    /// streaming pass-through did before this test existed.
    ///
    /// The fixture's orphaned delta commit sets `rider = 'ORPHANED-B'` at `ts = 300`, above
    /// every other row's ordering value, so an admitted orphan wins the row outright rather
    /// than losing the merge for an unrelated reason.
    #[tokio::test]
    async fn hudi_table_read_stream_excludes_an_uncommitted_instants_blocks() -> Result<()> {
        use arrow_array::Array;
        use futures::TryStreamExt;
        use hudi_test::QuickstartTripsTable;

        let base_url = QuickstartTripsTable::MorUncommittedLogV6.url_to_mor_avro();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();

        let stream = hudi_table.read_stream(&ReadOptions::new()).await.unwrap();
        let batches = stream.try_collect::<Vec<_>>().await.unwrap();

        let riders: Vec<String> = batches
            .iter()
            .filter_map(|b| b.column_by_name("rider").cloned())
            .flat_map(|c| {
                let arr = c
                    .as_any()
                    .downcast_ref::<arrow_array::StringArray>()
                    .expect("rider is a string column")
                    .clone();
                (0..arr.len()).map(move |i| arr.value(i).to_string())
            })
            .collect();

        assert!(
            !riders.is_empty(),
            "the streaming read returned no rows, so it cannot show the gate ran"
        );
        assert!(
            !riders.iter().any(|r| r == "ORPHANED-B"),
            "the streaming read merged a block from an instant that never completed: {riders:?}"
        );
        assert!(
            riders.iter().any(|r| r == "rider-B"),
            "the base row the orphan would have overwritten must survive: {riders:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn hudi_table_read_snapshot_stream_returns_empty_when_no_file_slices_match_filters()
    -> Result<()> {
        use futures::StreamExt;

        let base_url = SampleTable::V6SimplekeygenNonhivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let options = ReadOptions::new().with_filters([("byteField", "=", "999")])?;

        let mut stream = hudi_table.read_stream(&options).await.unwrap();
        assert!(stream.next().await.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn hudi_table_read_with_incremental_query_type() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let batches = hudi_table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(EARLIEST_START_TIMESTAMP),
            )
            .await
            .unwrap();
        assert!(!batches.is_empty());
    }

    #[tokio::test]
    async fn hudi_table_read_dispatches_on_query_type() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();

        // Default: Snapshot.
        let snapshot = hudi_table.read(&ReadOptions::new()).await.unwrap();
        assert!(!snapshot.is_empty());

        // Explicit Incremental returns the same shape as the dedicated shortcut.
        let incremental = hudi_table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(EARLIEST_START_TIMESTAMP),
            )
            .await
            .unwrap();
        assert!(!incremental.is_empty());

        // Shortcuts override query_type set on the input options.
        let forced_snapshot = hudi_table
            .read(&ReadOptions::new().with_query_type(QueryType::Incremental))
            .await
            .unwrap();
        assert!(!forced_snapshot.is_empty());
    }

    #[tokio::test]
    async fn hudi_table_read_stream_errors_on_incremental() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let result = hudi_table
            .read_stream(&ReadOptions::new().with_query_type(QueryType::Incremental))
            .await;
        match result {
            Ok(_) => panic!("incremental streaming must error"),
            Err(e) => {
                assert!(matches!(e, CoreError::Unsupported(_)));
                assert!(e.to_string().contains("not yet supported"));
            }
        }
    }

    #[tokio::test]
    async fn hudi_table_get_file_slices_dispatches_on_query_type() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();

        let snapshot_slices = hudi_table
            .get_file_slices(&ReadOptions::new())
            .await
            .unwrap();
        let incremental_slices = hudi_table
            .get_file_slices(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(EARLIEST_START_TIMESTAMP),
            )
            .await
            .unwrap();
        assert!(!snapshot_slices.is_empty());
        assert!(!incremental_slices.is_empty());
    }

    #[tokio::test]
    async fn hudi_table_get_file_slices_stream_matches_eager_snapshot() -> Result<()> {
        use futures::TryStreamExt;

        let base_url = SampleTable::V6SimplekeygenNonhivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await?;
        let options = ReadOptions::new().with_filters([("byteField", ">=", "20")])?;

        let mut eager = hudi_table.get_file_slices(&options).await?;
        let mut streamed = hudi_table
            .get_file_slices_stream(&options)
            .await?
            .try_collect::<Vec<_>>()
            .await?;

        let compare = |left: &FileSlice, right: &FileSlice| {
            left.partition_path
                .cmp(&right.partition_path)
                .then_with(|| left.file_id().cmp(right.file_id()))
                .then_with(|| left.base_instant_time().cmp(right.base_instant_time()))
        };
        eager.sort_by(compare);
        streamed.sort_by(compare);
        assert_eq!(streamed, eager);
        Ok(())
    }

    #[tokio::test]
    async fn test_file_slices_stream_uses_column_stats_without_per_file_reads() -> Result<()> {
        use crate::storage::recording::{RequestKind, record_storage_requests};
        use futures::TryStreamExt;

        let path = SampleTable::V9TxnsSimpleMeta.path_to_cow_fresh();
        let options = ReadOptions::new().with_filters([("txn_ts", ">=", "1700800000000")])?;
        let mut eager = Table::new(&path).await?.get_file_slices(&options).await?;
        let recording = record_storage_requests(std::time::Duration::ZERO, false);
        let table = Table::new(&path).await?;
        let mut streamed = table
            .get_file_slices_stream(&options)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        let requests = recording.log.requests();
        drop(recording);
        assert!(
            requests.iter().any(|r| r.kind == RequestKind::Get
                && r.path.contains("/.hoodie/metadata/column_stats/"))
        );
        let data_files: HashSet<_> = requests
            .iter()
            .filter(|r| {
                r.kind == RequestKind::Get
                    && !r.path.contains("/.hoodie/")
                    && r.path.ends_with(".parquet")
            })
            .map(|r| r.path.as_str())
            .collect();
        assert!(data_files.len() <= 1, "{data_files:?}");
        assert!(!eager.is_empty());
        eager.sort_by(|a, b| a.file_id().cmp(b.file_id()));
        streamed.sort_by(|a, b| a.file_id().cmp(b.file_id()));
        assert_eq!(streamed, eager);
        Ok(())
    }

    #[tokio::test]
    async fn hudi_table_get_file_slices_stream_matches_eager_metadata_snapshot() -> Result<()> {
        use futures::TryStreamExt;

        let base_url = SampleTable::V9TxnsSimpleMeta.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await?;
        assert!(hudi_table.is_metadata_table_enabled());

        let mut eager = hudi_table.get_file_slices(&ReadOptions::new()).await?;
        let mut streamed = hudi_table
            .get_file_slices_stream(&ReadOptions::new())
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        eager.sort_by(|left, right| {
            left.partition_path
                .cmp(&right.partition_path)
                .then_with(|| left.file_id().cmp(right.file_id()))
        });
        streamed.sort_by(|left, right| {
            left.partition_path
                .cmp(&right.partition_path)
                .then_with(|| left.file_id().cmp(right.file_id()))
        });
        assert_eq!(streamed, eager);
        Ok(())
    }

    #[tokio::test]
    async fn hudi_table_get_file_slices_stream_matches_eager_metadata_fallback() -> Result<()> {
        use futures::TryStreamExt;

        let table_path = SampleTable::V9TxnsSimpleMeta.path_to_cow_fresh();
        let root = std::path::Path::new(&table_path);
        std::fs::rename(
            root.join(".hoodie/metadata"),
            root.join(".hoodie/metadata-unavailable"),
        )
        .unwrap();
        let table = Table::new(&table_path).await?;
        assert!(table.is_metadata_table_enabled());
        assert!(table.get_or_init_metadata_table().await.is_err());
        let options = ReadOptions::new();
        let mut eager = table.get_file_slices(&options).await?;
        let mut streamed = table
            .get_file_slices_stream(&options)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert!(!eager.is_empty());
        let compare = |left: &FileSlice, right: &FileSlice| {
            left.partition_path
                .cmp(&right.partition_path)
                .then_with(|| left.file_id().cmp(right.file_id()))
        };
        eager.sort_by(compare);
        streamed.sort_by(compare);
        assert_eq!(streamed, eager);
        Ok(())
    }

    #[tokio::test]
    async fn hudi_table_get_file_slices_stream_matches_eager_incremental() -> Result<()> {
        use futures::TryStreamExt;

        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await?;
        let options = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp(EARLIEST_START_TIMESTAMP);

        let eager = hudi_table.get_file_slices(&options).await?;
        let streamed = hudi_table
            .get_file_slices_stream(&options)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(streamed, eager);
        Ok(())
    }

    #[tokio::test]
    async fn read_with_invalid_as_of_timestamp_errors() {
        // `as_of_timestamp` is parsed via `format_timestamp` before any IO. A
        // malformed value must surface as `TimestampParsingError` rather than
        // silently being treated as "latest" or sliced into a no-op result.
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let options = ReadOptions::new().with_as_of_timestamp("not-a-timestamp");

        let snapshot_err = hudi_table.read(&options).await.unwrap_err();
        assert!(
            matches!(snapshot_err, CoreError::TimestampParsingError(_)),
            "expected TimestampParsingError, got: {snapshot_err}"
        );

        let stream_result = hudi_table.read_stream(&options).await;
        match stream_result {
            Ok(_) => panic!("read_stream must propagate the parse error synchronously"),
            Err(e) => assert!(
                matches!(e, CoreError::TimestampParsingError(_)),
                "expected TimestampParsingError on stream path, got: {e}"
            ),
        }
    }

    #[tokio::test]
    async fn hudi_table_read_options_hudi_options_plumbed_to_reader() {
        // Per-read hudi_options should override table-level configs without
        // mutating the table. Here we set the per-read StartTimestamp
        // via hudi_options on a snapshot read; the read should still succeed.
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let options =
            ReadOptions::new().with_hudi_option(HudiReadConfig::StartTimestamp.as_ref(), "0");
        let batches = hudi_table.read(&options).await.unwrap();
        assert!(!batches.is_empty());
    }

    #[tokio::test]
    async fn hudi_table_get_file_slices_as_of_replacecommit() {
        // Insert-overwrite-table replacecommit: as_of before vs at the replacecommit
        // returns different slice sets. Splitter behavior is covered by
        // util::collection::split_into_chunks tests.
        let base_url = SampleTable::V6SimplekeygenNonhivestyleOverwritetable.url_to_mor_parquet();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();

        // before replacecommit
        let second_latest_timestamp = "20250121000656060";
        let file_slices = hudi_table
            .get_file_slices(&ReadOptions::new().with_as_of_timestamp(second_latest_timestamp))
            .await
            .unwrap();
        assert_eq!(file_slices.len(), 3);
        let p10: Vec<_> = file_slices
            .iter()
            .filter(|f| f.partition_path == "10")
            .collect();
        assert_eq!(p10.len(), 1, "Partition 10 should have 1 file slice");
        let file_slice = p10[0];
        assert_eq!(
            file_slice.base_file.as_ref().unwrap().file_name(),
            "92e64357-e4d1-4639-a9d3-c3535829d0aa-0_1-53-79_20250121000647668.parquet"
        );
        assert_eq!(file_slice.log_files.len(), 1);
        assert_eq!(
            file_slice.log_files.iter().next().unwrap().file_name(),
            ".92e64357-e4d1-4639-a9d3-c3535829d0aa-0_20250121000647668.log.1_0-73-101"
        );

        // as of replacecommit
        let latest_timestamp = "20250121000702475";
        let file_slices = hudi_table
            .get_file_slices(&ReadOptions::new().with_as_of_timestamp(latest_timestamp))
            .await
            .unwrap();
        assert_eq!(file_slices.len(), 1);
    }

    #[tokio::test]
    async fn hudi_table_get_file_slices_as_of_timestamps() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();

        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let file_slices = hudi_table
            .get_file_slices(&ReadOptions::new())
            .await
            .unwrap();
        assert_eq!(
            file_slices
                .iter()
                .map(|f| f.base_file_relative_path().unwrap().unwrap())
                .collect::<Vec<_>>(),
            vec!["a079bdb3-731c-4894-b855-abfcd6921007-0_0-203-274_20240418173551906.parquet",]
        );

        // as of the latest timestamp
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let file_slices = hudi_table
            .get_file_slices(&ReadOptions::new().with_as_of_timestamp("20240418173551906"))
            .await
            .unwrap();
        assert_eq!(
            file_slices
                .iter()
                .map(|f| f.base_file_relative_path().unwrap().unwrap())
                .collect::<Vec<_>>(),
            vec!["a079bdb3-731c-4894-b855-abfcd6921007-0_0-203-274_20240418173551906.parquet",]
        );

        // as of just smaller than the latest timestamp
        let hudi_table = Table::new_with_options(base_url.as_str(), empty_options())
            .await
            .unwrap();
        let file_slices = hudi_table
            .get_file_slices(&ReadOptions::new().with_as_of_timestamp("20240418173551905"))
            .await
            .unwrap();
        assert_eq!(
            file_slices
                .iter()
                .map(|f| f.base_file_relative_path().unwrap().unwrap())
                .collect::<Vec<_>>(),
            vec!["a079bdb3-731c-4894-b855-abfcd6921007-0_0-182-253_20240418173550988.parquet",]
        );

        // as of non-exist old timestamp
        let hudi_table = Table::new_with_options(base_url.as_str(), empty_options())
            .await
            .unwrap();
        let file_slices = hudi_table
            .get_file_slices(&ReadOptions::new().with_as_of_timestamp("19700101000000"))
            .await
            .unwrap();
        assert_eq!(
            file_slices
                .iter()
                .map(|f| f.base_file_relative_path().unwrap().unwrap())
                .collect::<Vec<_>>(),
            Vec::<String>::new()
        );
    }

    #[tokio::test]
    async fn empty_hudi_table_get_file_slices_incremental() {
        let base_url = SampleTable::V6Empty.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let file_slices = hudi_table
            .get_file_slices(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(EARLIEST_START_TIMESTAMP),
            )
            .await
            .unwrap();
        assert!(file_slices.is_empty())
    }

    #[tokio::test]
    async fn hudi_table_get_file_slices_incremental() {
        let base_url = SampleTable::V6SimplekeygenNonhivestyleOverwritetable.url_to_mor_parquet();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let mut file_slices = hudi_table
            .get_file_slices(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_end_timestamp("20250121000656060"),
            )
            .await
            .unwrap();
        assert_eq!(file_slices.len(), 3);

        file_slices.sort_unstable_by_key(|f| f.partition_path.clone());

        let file_slice_0 = &file_slices[0];
        assert_eq!(file_slice_0.partition_path, "10");
        assert_eq!(
            file_slice_0.file_id(),
            "92e64357-e4d1-4639-a9d3-c3535829d0aa-0"
        );
        assert_eq!(file_slice_0.log_files.len(), 1);

        let file_slice_1 = &file_slices[1];
        assert_eq!(file_slice_1.partition_path, "20");
        assert_eq!(
            file_slice_1.file_id(),
            "d49ae379-4f20-4549-8e23-a5f9604412c0-0"
        );
        assert!(file_slice_1.log_files.is_empty());

        let file_slice_2 = &file_slices[2];
        assert_eq!(file_slice_2.partition_path, "30");
        assert_eq!(
            file_slice_2.file_id(),
            "de3550df-e12c-4591-9335-92ff992258a2-0"
        );
        assert!(file_slice_2.log_files.is_empty());

        // FileMetadata is populated for incremental queries (issue #401).
        // size comes from HoodieWriteStat.fileSizeInBytes; byte_size and num_records
        // are estimated from the cached FileStatsEstimator (seeded from a sample
        // base file in commit metadata at or before end_timestamp).
        let m0 = file_slice_0
            .base_file
            .as_ref()
            .unwrap()
            .file_metadata
            .as_ref()
            .unwrap();
        assert_eq!(m0.size, 440878);
        assert_eq!(m0.byte_size, 326703);
        assert_eq!(m0.num_records, 2);

        let m1 = file_slice_1
            .base_file
            .as_ref()
            .unwrap()
            .file_metadata
            .as_ref()
            .unwrap();
        assert_eq!(m1.size, 440616);
        assert_eq!(m1.byte_size, 326509);
        assert_eq!(m1.num_records, 2);

        let m2 = file_slice_2
            .base_file
            .as_ref()
            .unwrap()
            .file_metadata
            .as_ref()
            .unwrap();
        assert_eq!(m2.size, 440638);
        assert_eq!(m2.byte_size, 326525);
        assert_eq!(m2.num_records, 2);
    }

    #[tokio::test]
    async fn hudi_table_get_file_paths_for_simple_keygen_non_hive_style() {
        let base_url = SampleTable::V6SimplekeygenNonhivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        assert_eq!(hudi_table.timeline.completed_commits.len(), 2);

        let partition_filters = &[];
        let actual = get_file_paths_with_filters(&hudi_table, partition_filters)
            .await
            .unwrap()
            .into_iter()
            .collect::<HashSet<_>>();
        let expected = [
            "10/97de74b1-2a8e-4bb7-874c-0a74e1f42a77-0_0-119-166_20240418172804498.parquet",
            "20/76e0556b-390d-4249-b7ad-9059e2bc2cbd-0_0-98-141_20240418172802262.parquet",
            "30/6db57019-98ee-480e-8eb1-fb3de48e1c24-0_1-119-167_20240418172804498.parquet",
        ]
        .map(|f| join_url_segments(&base_url, &[f]).unwrap().to_string())
        .into_iter()
        .collect::<HashSet<_>>();
        assert_eq!(actual, expected);

        let filters = [("byteField", ">=", "10"), ("byteField", "<", "30")];
        let actual = get_file_paths_with_filters(&hudi_table, &filters)
            .await
            .unwrap()
            .into_iter()
            .collect::<HashSet<_>>();
        let expected = [
            "10/97de74b1-2a8e-4bb7-874c-0a74e1f42a77-0_0-119-166_20240418172804498.parquet",
            "20/76e0556b-390d-4249-b7ad-9059e2bc2cbd-0_0-98-141_20240418172802262.parquet",
        ]
        .map(|f| join_url_segments(&base_url, &[f]).unwrap().to_string())
        .into_iter()
        .collect::<HashSet<_>>();
        assert_eq!(actual, expected);

        let actual = get_file_paths_with_filters(&hudi_table, &[("byteField", ">", "30")])
            .await
            .unwrap()
            .into_iter()
            .collect::<HashSet<_>>();
        let expected = HashSet::new();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn hudi_table_get_file_paths_for_complex_keygen_hive_style() {
        let base_url = SampleTable::V6ComplexkeygenHivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        assert_eq!(hudi_table.timeline.completed_commits.len(), 2);

        let partition_filters = &[];
        let actual = get_file_paths_with_filters(&hudi_table, partition_filters)
            .await
            .unwrap()
            .into_iter()
            .collect::<HashSet<_>>();
        let expected= [
            "byteField=10/shortField=300/a22e8257-e249-45e9-ba46-115bc85adcba-0_0-161-223_20240418173235694.parquet",
            "byteField=20/shortField=100/bb7c3a45-387f-490d-aab2-981c3f1a8ada-0_0-140-198_20240418173213674.parquet",
            "byteField=30/shortField=100/4668e35e-bff8-4be9-9ff2-e7fb17ecb1a7-0_1-161-224_20240418173235694.parquet",
        ]
            .map(|f| { join_url_segments(&base_url, &[f]).unwrap().to_string() })
            .into_iter()
            .collect::<HashSet<_>>();
        assert_eq!(actual, expected);

        let filters = [
            ("byteField", ">=", "10"),
            ("byteField", "<", "20"),
            ("shortField", "!=", "100"),
        ];
        let actual = get_file_paths_with_filters(&hudi_table, &filters)
            .await
            .unwrap()
            .into_iter()
            .collect::<HashSet<_>>();
        let expected = [
            "byteField=10/shortField=300/a22e8257-e249-45e9-ba46-115bc85adcba-0_0-161-223_20240418173235694.parquet",
        ]
            .map(|f| { join_url_segments(&base_url, &[f]).unwrap().to_string() })
            .into_iter()
            .collect::<HashSet<_>>();
        assert_eq!(actual, expected);

        let filters = [("byteField", ">=", "20"), ("shortField", "=", "300")];
        let actual = get_file_paths_with_filters(&hudi_table, &filters)
            .await
            .unwrap()
            .into_iter()
            .collect::<HashSet<_>>();
        let expected = HashSet::new();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn test_get_or_init_estimator_returns_none_for_non_parquet_format() {
        let base_url = SampleTable::V9TxnsSimpleMeta.url_to_cow();
        let table = Table::new_with_options(
            base_url.as_str(),
            [
                (BaseFileFormat.as_ref(), BaseFileFormatValue::HFile.as_ref()),
                (HudiInternalConfig::SkipConfigValidation.as_ref(), "true"),
            ],
        )
        .await
        .unwrap();
        let latest_ts = table.timeline.get_latest_commit_time().unwrap();
        assert!(table.get_or_init_estimator(&latest_ts).await.is_none());
    }

    #[tokio::test]
    async fn test_get_or_init_estimator_retries_after_early_timestamp_without_sample() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let table = Table::new(base_url.as_str()).await.unwrap();

        // No completed commits at or before this timestamp, so no sample file can be found.
        let early_ts = "19700101000000";
        assert!(table.get_or_init_estimator(early_ts).await.is_none());

        // A later request should still be able to initialize and cache the estimator,
        // and the subsequent early-timestamp call must hit the same cached instance.
        let latest_ts = table.timeline.get_latest_commit_time().unwrap();
        let initialized = table.get_or_init_estimator(&latest_ts).await.unwrap();
        let cached = table.get_or_init_estimator(early_ts).await.unwrap();
        assert!(std::ptr::eq(initialized, cached));
    }

    /// On a single-file-group table the latest base file is also the
    /// estimator's sample, so its estimated row count must be exact.
    #[tokio::test]
    async fn test_get_file_slices_single_file_estimates_exact_num_records() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let table = Table::new(base_url.as_str()).await.unwrap();

        let file_slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        assert_eq!(file_slices.len(), 1);
        let metadata = file_slices[0]
            .base_file
            .as_ref()
            .unwrap()
            .file_metadata
            .as_ref()
            .unwrap();

        let batches = table.read(&ReadOptions::new()).await.unwrap();
        let actual_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(actual_rows, 4);
        assert_eq!(metadata.num_records, actual_rows as i64);
    }

    /// A write on the handle drops the footer sample taken before it, and
    /// caches the latest commit's metadata for the commit it wrote.
    #[tokio::test]
    async fn test_write_drops_cached_estimator_and_commit_metadata() {
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        let batch = |id: &str| {
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Utf8, false),
                    Field::new("value", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![id])),
                    Arc::new(Int64Array::from(vec![1])),
                ],
            )
            .unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.append([batch("a")]).await.unwrap();
        let latest_ts = table.timeline.get_latest_commit_time().unwrap();
        assert!(table.get_or_init_estimator(&latest_ts).await.is_some());
        let before = table.timeline.get_latest_commit_metadata().await.unwrap();

        table.append([batch("b")]).await.unwrap();
        assert!(table.cached_estimator.get().is_none());
        let after = table.timeline.get_latest_commit_metadata().await.unwrap();
        assert!(Arc::ptr_eq(
            &after,
            &table.timeline.get_latest_commit_metadata().await.unwrap()
        ));
        let reopened = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_ne!(after, before);
        assert_eq!(
            after,
            reopened
                .timeline
                .get_latest_commit_metadata()
                .await
                .unwrap()
        );
        let rows: usize = table
            .read(&ReadOptions::new())
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 2);
    }

    fn id_value_batch(id: &str) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("value", DataType::Int64, false),
            ])),
            vec![
                Arc::new(arrow_array::StringArray::from(vec![id])),
                Arc::new(arrow_array::Int64Array::from(vec![1])),
            ],
        )
        .unwrap()
    }

    /// A write opens the metadata table before it lists the data timeline.
    /// When a commit lands between the two, the data listing shows it and the
    /// metadata table does not, and the write opens the metadata table again
    /// before it plans; otherwise it keeps the one it opened.
    #[tokio::test]
    async fn test_write_reopens_a_metadata_table_listed_before_a_commit() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = Table::create(uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.append([id_value_batch("a")]).await.unwrap();

        let count = crate::write::lock::completed_write_count(&table);
        let completed_writes = || Some(count.load(std::sync::atomic::Ordering::SeqCst));

        // The metadata table and the data timeline as a starting write lists them.
        table.completed_writes_before_listing = completed_writes();
        table.clear_read_caches_for_write();
        table.get_or_init_metadata_table().await.unwrap();
        table.timeline.reload_completed_commits().await.unwrap();
        table.reopen_metadata_table_if_behind();
        assert!(table.opened_metadata_table().is_some());

        // Another commit completes after the metadata table was opened and
        // before the data timeline is listed. The count is read after it, as
        // for a commit from another process, which the count does not see.
        table.clear_read_caches_for_write();
        table.get_or_init_metadata_table().await.unwrap();
        let mut other = Table::new(uri).await.unwrap();
        other.append([id_value_batch("b")]).await.unwrap();
        table.completed_writes_before_listing = completed_writes();
        table.timeline.reload_completed_commits().await.unwrap();
        let latest = table.timeline.get_latest_commit_time().unwrap();
        table.reopen_metadata_table_if_behind();
        assert!(table.opened_metadata_table().is_none());
        assert!(table.write_in_progress());

        let mdt = table.open_metadata_table_for_plan().await.unwrap();
        assert!(
            mdt.timeline
                .completed_commits
                .iter()
                .any(|instant| instant.requested_time == latest),
            "{latest}"
        );
    }

    /// A compaction requested before another write's instant, and completed
    /// after that write and after the starting write opened the metadata
    /// table, is older than the latest commit the data timeline lists, so no
    /// timestamp shows it; the completed write count does, and the starting
    /// write opens the metadata table again.
    #[tokio::test]
    async fn test_write_reopens_a_metadata_table_listed_before_an_older_commit() {
        use crate::storage::fault::BeforeRequestStore;
        use std::sync::atomic::Ordering;
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let mut table = Table::create(&uri)
            .with_table_name("t")
            .with_table_type(crate::config::table::TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.append([id_value_batch("a")]).await.unwrap();
        table.upsert([id_value_batch("a")]).await.unwrap();
        let starting = Arc::new(tokio::sync::Mutex::new(Table::new(&uri).await.unwrap()));

        // Once the compaction has requested its instant, another write
        // commits, and then the starting write begins: it reads the count,
        // opens the metadata table and lists its files partition.
        let (writer_uri, during) = (uri.clone(), starting.clone());
        let between = Box::pin(async move {
            let mut writer = Table::new(&writer_uri).await.unwrap();
            writer.upsert([id_value_batch("b")]).await.unwrap();
            let mut table = during.lock().await;
            table.completed_writes_before_listing =
                Some(crate::write::lock::completed_write_count(&table).load(Ordering::SeqCst));
            table.clear_read_caches_for_write();
            table.get_or_init_metadata_table().await.unwrap();
            table
                .metadata_partition_files_for_write("files")
                .await
                .unwrap();
        });
        let mut compactor = Table::new(&uri).await.unwrap();
        let storage = compactor.file_system_view.storage.clone();
        let store = BeforeRequestStore::before_put(
            storage.object_store.clone(),
            |path| !path.as_ref().contains("/.hoodie/"),
            between,
        );
        compactor.file_system_view.storage = Storage::new_with_object_store(
            storage.base_url.as_ref().clone(),
            store.clone(),
            storage.hudi_configs.clone(),
        );
        let compaction = compactor.compact().await.unwrap().requested_time.unwrap();
        assert!(!store.is_armed(), "the compaction put no file");

        let mut table = starting.lock().await;
        table.timeline.reload_completed_commits().await.unwrap();
        let latest = table.timeline.get_latest_commit_time().unwrap();
        assert!(latest > compaction, "{latest} {compaction}");
        table.reopen_metadata_table_if_behind();
        assert!(table.opened_metadata_table().is_none());
        let files = table
            .metadata_partition_files_for_write("files")
            .await
            .unwrap()
            .unwrap();
        assert!(
            files.iter().any(|file| file.name.contains(&compaction)),
            "{files:?}"
        );
    }

    /// An upsert whose data timeline listing shows a commit its metadata table
    /// predates updates the key that commit wrote rather than inserting it
    /// again.
    #[tokio::test]
    async fn test_upsert_updates_a_key_committed_before_its_timeline_listing() {
        use crate::storage::fault::BeforeRequestStore;
        use std::sync::atomic::{AtomicBool, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let mut table = Table::create(&uri)
            .with_table_name("t")
            .with_table_type(crate::config::table::TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.append([id_value_batch("a")]).await.unwrap();

        // By the data timeline listing, the upsert has opened the metadata
        // table; another handle then commits the key the upsert writes.
        let other_uri = uri.clone();
        let other = Box::pin(async move {
            let mut other = Table::new(&other_uri).await.unwrap();
            other.append([id_value_batch("b")]).await.unwrap();
        });
        let armed = Arc::new(AtomicBool::new(false));
        let storage = table.timeline.storage.clone();
        let store = BeforeRequestStore::before_list(
            storage.object_store.clone(),
            {
                let armed = armed.clone();
                move |prefix| {
                    armed.load(Ordering::SeqCst)
                        && prefix.as_ref().ends_with(".hoodie/timeline")
                        && !prefix.as_ref().contains(".hoodie/metadata")
                }
            },
            other,
        );
        table.timeline = crate::timeline::Timeline::new_from_storage(
            table.hudi_configs.clone(),
            Storage::new_with_object_store(
                storage.base_url.as_ref().clone(),
                store.clone(),
                storage.hudi_configs.clone(),
            ),
            None,
        )
        .await
        .unwrap();
        armed.store(true, Ordering::SeqCst);

        let result = table.upsert([id_value_batch("b")]).await.unwrap();
        assert!(!store.is_armed(), "the data timeline was not listed");
        assert_eq!((result.num_updates, result.num_inserts), (1, 0));
    }

    /// The sample carries the size its commit recorded for it, which is the
    /// file's size on disk.
    #[tokio::test]
    async fn test_sample_base_file_recorded_size() -> Result<()> {
        let base = SampleTable::V9TxnsNonpartMeta.path_to_cow();
        let table = Table::new(&base).await?;
        let ts = table.timeline.get_latest_commit_time()?;
        let (path, size) = table.sample_base_file_path_at_or_before(&ts).await.unwrap();
        let on_disk = std::fs::metadata(std::path::Path::new(&base).join(&path))
            .unwrap()
            .len();
        assert_eq!(size, Some(on_disk), "{path}");
        Ok(())
    }

    /// Regression test: the slice fan-out honours
    /// `hoodie.read.file.slice.read.concurrency`.
    ///
    /// Both read paths used a bare `try_join_all` over every file slice, so the
    /// knob that already bounds the DataFusion scan was ignored here — the direct
    /// and Python paths issued one concurrent read per slice with no ceiling. The
    /// bogus-value half is what keeps this honest: it fails if the config stops
    /// being consulted, even when the fixture is too small to show a difference
    /// in row counts.
    #[tokio::test]
    async fn test_read_honours_the_file_slice_concurrency_bound() {
        use crate::config::read::HudiReadConfig;

        let base_url = SampleTable::V6ComplexkeygenHivestyle.url_to_cow();

        let unbounded = Table::new(base_url.as_str()).await.unwrap();
        let expected = unbounded
            .read(&ReadOptions::new())
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>();
        assert!(expected > 0, "fixture must return rows");

        // A ceiling of one serialises the reads and must not change the answer.
        let serial = Table::new_with_options(
            base_url.as_str(),
            [(HudiReadConfig::FileSliceReadConcurrency.as_ref(), "1")],
        )
        .await
        .unwrap();
        assert_eq!(serial.bounded_read_concurrency(&[]), 1);
        let serial_rows = serial
            .read(&ReadOptions::new())
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum::<usize>();
        assert_eq!(
            serial_rows, expected,
            "bounding concurrency must not change what is read"
        );

        // A ceiling of zero would stall the fan-out forever. It never reaches it:
        // the value is rejected when the read resolves its options.
        let zero = Table::new_with_options(
            base_url.as_str(),
            [(HudiReadConfig::FileSliceReadConcurrency.as_ref(), "0")],
        )
        .await
        .unwrap();
        let err = zero
            .read(&ReadOptions::new())
            .await
            .expect_err("a concurrency ceiling of zero must be rejected, not used");
        assert!(
            err.to_string()
                .contains(HudiReadConfig::FileSliceReadConcurrency.as_ref()),
            "the error must name the offending key, got: {err}"
        );
        // And the ceiling the fan-out would have used is never zero regardless.
        assert!(zero.bounded_read_concurrency(&[]) >= 1);
    }

    /// Regression test: the file group reader version set at TABLE level must
    /// actually select the reader, and a typo in it must fail the read.
    ///
    /// `Table::build` used to drop every `hoodie.read.*` key, so both halves of
    /// this were broken in the same way and were indistinguishable: a table-level
    /// version 2 read with version 1, and a table-level `not-a-version` also read
    /// with version 1 instead of reporting the bad value. The bogus half is what
    /// makes this test non-vacuous — it fails if the key stops reaching the
    /// reader, even if the two versions happen to agree on the fixture.
    #[tokio::test]
    async fn test_table_level_reader_version_reaches_the_reader() {
        use crate::config::read::HudiReadConfig;
        use hudi_test::QuickstartTripsTable;
        let table_path = QuickstartTripsTable::MorEvoPromotion.path_to_mor_avro();

        // A promoted column reads as i64 only when version 2 actually ran;
        // version 1 cannot widen it (see the gold-parity known list).
        let table = Table::new_with_options(
            &table_path,
            [(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2")],
        )
        .await
        .unwrap();
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(
            batches[0]
                .schema()
                .field_with_name("num")
                .unwrap()
                .data_type(),
            &arrow_schema::DataType::Int64,
            "a table-level reader version of 2 must select version 2"
        );

        // And a value that is not a version must be reported, not ignored.
        let table = Table::new_with_options(
            &table_path,
            [(
                HudiReadConfig::FileGroupReaderVersion.as_ref(),
                "not-a-version",
            )],
        )
        .await
        .unwrap();
        let err = table
            .read(&ReadOptions::new())
            .await
            .expect_err("a bogus table-level reader version must fail the read");
        assert!(
            err.to_string().contains("not-a-version"),
            "the error must name the offending value, got: {err}"
        );
    }

    /// Regression test: the start bound handed to the log scan is a real instant, not
    /// a synthesized "one tick below" string.
    ///
    /// It used to be the earliest admitted instant decremented as an integer, to
    /// bring it back inside an exclusive bound. But an instant time is a
    /// `yyyyMMddHHmmssSSS` string and the decrement borrows across its fields:
    /// `20250713010500000` becomes `20250713010499999`, whose `ss` is 99. That
    /// sorts correctly, so the log scan looked right, and fails
    /// `Instant::parse_datetime`, so any read whose earliest admitted commit
    /// landed on a whole second died with "Invalid epoch millis".
    ///
    /// No fixture has a commit on a whole second, which is why this went unseen.
    /// So the assertion is the property that makes the parse safe for every
    /// fixture rather than a reproduction of the one input that broke: the bound
    /// is an instant the timeline actually contains, so it parses by
    /// construction.
    /// Regression test: a table-built reader carries the timeline's
    /// committed/inflight sets, so the log-block scan can gate on them.
    ///
    /// The gate exists to skip blocks from an instant that never completed — the
    /// straddling case where a writer is still inflight when a later one
    /// commits, so its blocks sort below the latest instant and pass every other
    /// gate. It was inert for every read through this crate because nothing
    /// populated its inputs.
    #[tokio::test]
    async fn test_table_reader_carries_the_completion_gate_inputs() {
        use hudi_test::SampleTable;

        let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
        let table = Table::new(base_url.as_str()).await.unwrap();

        let inputs = table.timeline.completion_gate_inputs();
        assert!(
            !inputs.completed_instants.is_empty(),
            "the fixture's completed commits must reach the gate"
        );
        assert!(
            inputs.archived_boundary.is_some(),
            "the archival boundary is the gate's second half — an archived \
             instant is committed by definition"
        );

        // And the reader the read paths use actually receives them.
        let reader = table
            .create_file_group_reader_with_options(None, empty_options())
            .await
            .unwrap();
        assert!(
            reader.has_completion_gate_inputs(),
            "a reader built from a table must be able to gate the log scan"
        );
    }

    /// From table version 8 the timeline records completion times, so a log file
    /// whose delta commit never completed is already dropped when the file slice
    /// is built. Java stops applying the per-block gate there
    /// (`BaseHoodieLogRecordReader`, `tableVersion.lesserThan(EIGHT)`), and so
    /// does this. Paired with the version-6 test above, the two pin the
    /// condition rather than only the armed case.
    #[tokio::test]
    async fn test_completion_gate_is_not_armed_from_table_version_eight() {
        use hudi_test::QuickstartTripsTable;

        let table_path = QuickstartTripsTable::V9MorNonpart3Commits.path_to_mor_avro();
        let table = Table::new(&table_path).await.unwrap();
        assert!(
            table.completion_gate_inputs().unwrap().is_none(),
            "a version 9 table must not arm the per-block gate"
        );

        let reader = table
            .create_file_group_reader_with_options(None, empty_options())
            .await
            .unwrap();
        assert!(
            !reader.has_completion_gate_inputs(),
            "the slice already excludes an uncommitted log file on this layout"
        );
    }

    #[tokio::test]
    async fn test_resolve_incremental_window_start_bound_is_a_real_instant() {
        use crate::config::internal::HudiInternalConfig;
        use crate::config::read::HudiReadConfig;
        use hudi_test::QuickstartTripsTable;

        let table_path = QuickstartTripsTable::V9MorCompactedIncremental.path_to_mor_avro();
        let table = Table::new(&table_path).await.unwrap();

        // A window spanning the whole fixture, so every one of its delta commits
        // is admitted and the earliest of them becomes the start bound.
        let prepared = table
            .prepare_reader_options(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp("20260807223520000")
                    .with_end_timestamp("20260807223532000"),
            )
            .await
            .unwrap();

        let start = prepared
            .hudi_options
            .get(HudiReadConfig::StartTimestamp.as_ref())
            .expect("an incremental read pins a start bound");

        // It sits strictly below the earliest admitted instant, so the
        // exclusive bound still admits it...
        let admitted: Vec<&str> = prepared
            .hudi_options
            .get(HudiInternalConfig::IncrementalInstantTimes.as_ref())
            .expect("the admitted instants travel with the read")
            .split(',')
            .collect();
        assert!(
            start.as_str() < admitted[0],
            "the start bound must sort below the earliest admitted instant, \
             got {start} vs {}",
            admitted[0]
        );

        // ...and it is a real time, which the integer decrement was not.
        crate::timeline::instant::Instant::parse_datetime(start, "UTC")
            .expect("the start bound must parse as an instant");
    }

    /// Resolution carries the window's end as given, which its re-expressed end
    /// timestamp is not; options it did not produce are refused.
    #[tokio::test]
    async fn test_incremental_window_end_comes_only_from_resolution() {
        use hudi_test::QuickstartTripsTable;

        let table_path = QuickstartTripsTable::V9MorCompactedIncremental.path_to_mor_avro();
        let table = Table::new(&table_path).await.unwrap();
        let window = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp("20260807223520000")
            .with_end_timestamp("20260807223532000");

        let prepared = table.prepare_reader_options(&window).await.unwrap();
        assert_eq!(
            Table::incremental_window_end(&prepared).unwrap(),
            "20260807223532000"
        );
        assert_ne!(prepared.end_timestamp(), Some("20260807223532000"));
        assert!(Table::incremental_window_end(&window).is_err());
    }

    /// The decrement steps in the time domain, so it never produces an
    /// out-of-range field. Each input below is a boundary the integer decrement
    /// borrowed across.
    #[test]
    fn test_instant_time_minus_one_stays_a_valid_instant() {
        for (input, want) in [
            // whole second — the case that broke: `ss` became 99
            ("20250713010500000", "20250713010459999"),
            // whole minute, and whole hour: two and three fields borrow
            ("20250713010000000", "20250713005959999"),
            ("20250713000000000", "20250712235959999"),
            // midnight: the date itself steps back
            ("20250101000000000", "20241231235959999"),
            // no borrow at all — unchanged behaviour
            ("20250713010501000", "20250713010500999"),
            // second-precision instants borrow the same way
            ("20250713010500", "20250713010459"),
        ] {
            let got = instant_time_minus_one(input);
            assert_eq!(got, want, "decrementing {input}");
            assert!(got.as_str() < input, "{got} must sort below {input}");
            crate::timeline::instant::Instant::parse_datetime(&got, "UTC")
                .unwrap_or_else(|e| panic!("{got} must parse as an instant: {e}"));
        }

        // A metadata table's epoch-millis timestamps have no date fields, so
        // they keep the integer decrement; zero stays put rather than wrapping.
        assert_eq!(
            instant_time_minus_one("00000000000000001"),
            "00000000000000000"
        );
        assert_eq!(
            instant_time_minus_one("00000000000000000"),
            "00000000000000000"
        );
    }

    /// Regression test: `read` and `read_stream` must agree on the schema of an
    /// evolved table.
    ///
    /// `read_stream` resolved the table's schema and then handed it to a base-file
    /// path that ignored it, so read-optimized streaming returned the base file's
    /// narrow types — i32/f32 where the eager read gave i64/f64. A caller that
    /// declared the table's schema up front (the DataFusion scan does) then got
    /// batches that did not match its own plan.
    #[tokio::test]
    async fn test_stream_and_eager_agree_on_an_evolved_schema() {
        use crate::config::read::HudiReadConfig;
        use futures::StreamExt;
        use hudi_test::QuickstartTripsTable;

        let table_path = QuickstartTripsTable::MorEvoPromotion.path_to_mor_avro();
        let table = Table::new(&table_path).await.unwrap();
        let table_schema = table.get_schema().await.unwrap();

        // Read-optimized is the case that diverged: it returns before the
        // reader version is consulted, so it took the base-file-only streaming
        // path.
        for read_optimized in [true, false] {
            let mut options = ReadOptions::new()
                .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2");
            if read_optimized {
                options =
                    options.with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true");
            }

            let eager = table.read(&options).await.unwrap();
            let mut stream = table.read_stream(&options).await.unwrap();
            let mut streamed = Vec::new();
            while let Some(batch) = stream.next().await {
                streamed.push(batch.unwrap());
            }

            for column in ["num", "fnum"] {
                let want = table_schema.field_with_name(column).unwrap().data_type();
                assert_eq!(
                    eager[0]
                        .schema()
                        .field_with_name(column)
                        .unwrap()
                        .data_type(),
                    want,
                    "eager read of '{column}' (read_optimized={read_optimized})"
                );
                assert_eq!(
                    streamed[0]
                        .schema()
                        .field_with_name(column)
                        .unwrap()
                        .data_type(),
                    want,
                    "streamed read of '{column}' (read_optimized={read_optimized}) must match \
                     the eager read and the table's declared schema"
                );
            }

            let eager_rows: usize = eager.iter().map(|b| b.num_rows()).sum();
            let streamed_rows: usize = streamed.iter().map(|b| b.num_rows()).sum();
            assert_eq!(
                eager_rows, streamed_rows,
                "row counts must agree (read_optimized={read_optimized})"
            );
        }
    }

    /// A column a later writer added must appear in a streamed read too, and a
    /// projection naming it must not fail just because the base file predates it.
    #[tokio::test]
    async fn test_stream_null_fills_a_column_added_after_the_base_file() {
        use crate::config::read::HudiReadConfig;
        use futures::StreamExt;
        use hudi_test::QuickstartTripsTable;

        let table_path = QuickstartTripsTable::MorEvoAddCol.path_to_mor_avro();
        let table = Table::new(&table_path).await.unwrap();
        let options = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2")
            .with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true")
            .with_projection(["key", "extra"]);

        let mut stream = table.read_stream(&options).await.unwrap();
        let mut streamed = Vec::new();
        while let Some(batch) = stream.next().await {
            streamed.push(batch.unwrap());
        }

        let schema = streamed[0].schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            names,
            vec!["key", "extra"],
            "the projection must be honored even though the base file has no 'extra'"
        );
        // The base file predates the column, so every value is null.
        let extra = streamed[0].column_by_name("extra").unwrap();
        assert_eq!(
            extra.null_count(),
            extra.len(),
            "a column added after this base file must read as null, not error"
        );
    }

    /// Version 2 streams a merged slice instead of materializing it, and must
    /// return exactly what the eager read returns.
    ///
    /// The streaming path used to collect-and-merge for any slice with log files
    /// and wrap the result in a one-item stream — `batch_size` was ignored and
    /// output memory was the whole merged slice, even though version 2 already
    /// had a bounded row-group-at-a-time form with no caller. Asserting more than
    /// one batch is what keeps this honest: with the old fallback it was always
    /// exactly one.
    /// A real merge-on-read read completes on a single-worker runtime without
    /// starving a task sharing it, and returns the same rows as the eager read.
    ///
    /// `current_thread` is the point: one worker, so a read that monopolised it
    /// outright - or that reached the deleted blocking bridge from inside the
    /// runtime - would deadlock or starve the ticker completely, and this test
    /// would hang or fail. It is a liveness check over the whole production path:
    /// table open, log scan and gating, log-content fetch, base file, merge.
    ///
    /// **What it does NOT prove, established by mutation rather than assumed:**
    /// it cannot detect blocking. Making `StorageReader::fill_window` sleep
    /// 200 ms on the worker thread - twice, inside the log read - leaves this
    /// test passing, because the assertions only require the ticker to advance
    /// somewhere in each window and a real read has many other await points that
    /// mask a blocked one. A pass here is not evidence that nothing blocks.
    ///
    /// What does pin non-blocking, and where:
    ///   - the merge loop: `merge_stream_lets_other_tasks_run_between_chunks`,
    ///     which owns every await in its base source and so cannot be masked;
    ///   - the log read: no `block_on` remains in this crate outside test
    ///     helpers - a structural property, asserted by no test.
    #[tokio::test]
    async fn test_a_merge_on_read_read_runs_on_a_single_worker_runtime() {
        use crate::config::read::HudiReadConfig;
        use futures::StreamExt;
        use hudi_test::QuickstartTripsTable;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let ticks = Arc::new(AtomicUsize::new(0));
        let counter = ticks.clone();
        let ticker = tokio::spawn(async move {
            loop {
                counter.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
            }
        });

        let table_path = QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro();
        let table = Table::new(&table_path).await.unwrap();
        let options = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2");

        let mut stream = table.read_stream(&options).await.unwrap();
        let before_first = ticks.load(Ordering::SeqCst);

        let first = stream
            .next()
            .await
            .expect("the fixture yields at least one chunk")
            .unwrap();
        let after_first = ticks.load(Ordering::SeqCst);
        assert!(
            after_first > before_first,
            "the ticker never ran while the log scan and base open happened \
             ({before_first} -> {after_first}); that phase starved the only worker"
        );

        let mut rows = first.num_rows();
        let mut chunks = 1usize;
        while let Some(batch) = stream.next().await {
            rows += batch.unwrap().num_rows();
            chunks += 1;
        }
        let after_all = ticks.load(Ordering::SeqCst);
        assert!(
            after_all > after_first,
            "the ticker did not advance across the remaining {} chunk(s) \
             ({after_first} -> {after_all}); the merge held the only worker thread",
            chunks - 1
        );

        // The read still has to be a read.
        assert!(rows > 0, "the fixture must return rows");
        let eager: usize = table
            .read(&options)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, eager, "the streamed read must return the same rows");

        ticker.abort();
    }

    #[tokio::test]
    async fn test_stream_merges_a_slice_incrementally_and_matches_the_eager_read() {
        use crate::config::read::HudiReadConfig;
        use futures::StreamExt;
        use hudi_test::QuickstartTripsTable;

        let table_path = QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro();
        let table = Table::new(&table_path).await.unwrap();
        let options = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2")
            .with_hudi_option(HudiReadConfig::StreamBatchSize.as_ref(), "2");

        let eager = table.read(&options).await.unwrap();
        let eager_rows: usize = eager.iter().map(|b| b.num_rows()).sum();
        assert!(eager_rows > 2, "fixture must exceed one batch to be a test");

        let mut stream = table.read_stream(&options).await.unwrap();
        let mut streamed = Vec::new();
        while let Some(batch) = stream.next().await {
            streamed.push(batch.unwrap());
        }
        let streamed_rows: usize = streamed.iter().map(|b| b.num_rows()).sum();

        assert_eq!(
            streamed_rows, eager_rows,
            "the streamed merge must produce the same rows as the eager one"
        );
        assert!(
            streamed.len() > 1,
            "a batch size of 2 over {eager_rows} rows must yield more than one batch; got {} \
             (one batch means the merge was materialized whole)",
            streamed.len()
        );
        assert_eq!(
            streamed[0].schema(),
            eager[0].schema(),
            "both paths must return the same schema"
        );

        // Same rows in the same ORDER, not merely the same multiset. Both entry
        // points merge the base a row group at a time, so the sequence is a
        // shared property and sorting here would stop guarding it.
        //
        // Honest limit: this fixture cannot yet detect a violation. The order
        // only diverges when one base batch holds both surviving and replaced
        // rows, and every MOR fixture in this repo updates every key, so
        // collapsing the base on one path is invisible here — verified by
        // mutation. `batch_boundaries_change_the_merged_row_order` in
        // `buffer::key_based` is what discriminates; this pins the two entry
        // points together and will discriminate given a fixture with surviving
        // base rows across more than one batch.
        let key_of = |batches: &[RecordBatch]| {
            let mut keys: Vec<String> = Vec::new();
            for batch in batches {
                let column = batch.column_by_name("uuid").unwrap();
                let strings = column
                    .as_any()
                    .downcast_ref::<arrow_array::StringArray>()
                    .unwrap();
                keys.extend((0..batch.num_rows()).map(|i| strings.value(i).to_string()));
            }
            keys
        };
        assert_eq!(
            key_of(&streamed),
            key_of(&eager),
            "the two entry points must return the same rows in the same order"
        );
    }

    /// A read config that selects WHICH read to perform is dropped at table
    /// level, so it cannot silently redirect every later read.
    #[tokio::test]
    async fn test_table_level_query_shape_config_is_not_baked_in() {
        use crate::config::read::HudiReadConfig;
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let table = Table::new_with_options(
            base_url.as_str(),
            [(HudiReadConfig::AsOfTimestamp.as_ref(), "20240101000000000")],
        )
        .await
        .unwrap();
        assert!(
            !table.hudi_configs.contains(HudiReadConfig::AsOfTimestamp),
            "a table-level as-of timestamp would pin every read to that instant"
        );
        // The read still resolves against the latest commit, not the dropped one.
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        assert!(batches.iter().map(|b| b.num_rows()).sum::<usize>() > 0);
    }

    #[tokio::test]
    async fn test_compute_table_stats_with_mdt() {
        use hudi_test::QuickstartTripsTable;
        let table_path = QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro();
        let table = Table::new(&table_path).await.unwrap();
        assert!(table.is_metadata_table_enabled());

        let stats = table.compute_table_stats(None).await;
        assert!(
            stats.is_some(),
            "Stats should be Some for MDT-enabled table"
        );
        let (rows, bytes) = stats.unwrap();
        assert!(rows > 0, "Should have estimated rows > 0, got {rows}");
        assert!(bytes > 0, "Should have estimated bytes > 0, got {bytes}");
    }

    #[tokio::test]
    async fn test_compute_table_stats_with_sample_mdt_table() {
        let base_url = SampleTable::V9TxnsSimpleMeta.url_to_cow();
        let table = Table::new(base_url.as_str()).await.unwrap();
        assert!(table.is_metadata_table_enabled());

        let stats = table.compute_table_stats(None).await;
        assert!(stats.is_some(), "Stats should be Some for sample MDT table");
        let (rows, bytes) = stats.unwrap();
        assert!(rows > 0);
        assert!(bytes > 0);
    }

    /// The metadata table's records of a base file agree with the rows in the file.
    #[tokio::test]
    async fn test_base_file_column_stats_match_the_base_file_rows() {
        use arrow::array::Array;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let base_url = SampleTable::V9TxnsSimpleMeta.url_to_cow();
        let table = Table::new(base_url.as_str()).await.unwrap();
        assert!(table.base_file_column_stats_configured().unwrap());
        let schema = table.get_schema_with_meta_fields().await.unwrap();
        let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        assert!(slices.len() > 1);

        let stats = table
            .base_file_column_stats(&slices)
            .await
            .unwrap()
            .expect("the table maintains the column_stats partition");
        assert_eq!(stats.len(), slices.len());

        let mut bounds_checked = 0;
        for (slice, columns) in slices.iter().zip(&stats) {
            let path = slice.base_file_relative_path().unwrap().unwrap();
            let file = std::fs::File::open(base_url.to_file_path().unwrap().join(&path)).unwrap();
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)
                .unwrap()
                .build()
                .unwrap();
            let batches: Vec<RecordBatch> = reader.map(|batch| batch.unwrap()).collect();
            let rows = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
            assert!(!columns.is_empty(), "no column stats for {path}");

            for (name, column) in columns {
                let field = schema.field_with_name(name).unwrap();
                let values =
                    arrow::compute::cast(rows.column_by_name(name).unwrap(), field.data_type())
                        .unwrap();
                assert_eq!(column.value_count, rows.num_rows() as u64, "{path} {name}");
                assert_eq!(
                    column.null_count,
                    values.null_count() as u64,
                    "{path} {name}"
                );
                assert!(column.total_uncompressed_size > 0, "{path} {name}");

                // Nulls sort first, so the bounds are the first and last non-null values.
                let sorted = arrow::compute::sort(&values, None).unwrap();
                let non_null =
                    sorted.slice(sorted.null_count(), sorted.len() - sorted.null_count());
                if non_null.is_empty() {
                    assert!(column.min_value.is_none() && column.max_value.is_none());
                    continue;
                }
                let min = column.min_value.as_ref().expect("min of a non-null column");
                let max = column.max_value.as_ref().expect("max of a non-null column");
                assert_eq!(min.data_type(), field.data_type(), "{path} {name}");
                assert_eq!(
                    &min.to_data(),
                    &non_null.slice(0, 1).to_data(),
                    "{path} {name}"
                );
                assert_eq!(
                    &max.to_data(),
                    &non_null.slice(non_null.len() - 1, 1).to_data(),
                    "{path} {name}"
                );
                bounds_checked += 1;
            }
        }
        assert!(bounds_checked > 0);
    }

    /// A slice passed twice gets the same statistics at both positions.
    #[tokio::test]
    async fn test_base_file_column_stats_of_a_repeated_slice() {
        let base_url = SampleTable::V9TxnsSimpleMeta.url_to_cow();
        let table = Table::new(base_url.as_str()).await.unwrap();
        let slice = table.get_file_slices(&ReadOptions::new()).await.unwrap()[0].clone();
        let single = table
            .base_file_column_stats(std::slice::from_ref(&slice))
            .await
            .unwrap()
            .unwrap();
        assert!(!single[0].is_empty());

        let stats = table
            .base_file_column_stats(&[slice.clone(), slice])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stats.len(), 2);
        for columns in &stats {
            assert_eq!(columns.len(), single[0].len());
            for (name, expected) in &single[0] {
                let actual = &columns[name];
                assert_eq!(actual.value_count, expected.value_count, "{name}");
                assert_eq!(actual.null_count, expected.null_count, "{name}");
                assert_eq!(actual.min_value, expected.min_value, "{name}");
                assert_eq!(actual.max_value, expected.max_value, "{name}");
            }
        }
    }

    #[tokio::test]
    async fn test_base_file_column_stats_is_none_without_the_column_stats_partition() {
        let table = Table::new(SampleTable::V6Nonpartitioned.url_to_cow().as_str())
            .await
            .unwrap();
        let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        assert!(
            table
                .base_file_column_stats(&slices)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn test_base_file_column_stats_of_no_slices_is_empty() {
        let base_url = SampleTable::V9TxnsSimpleMeta.url_to_cow();
        let table = Table::new(base_url.as_str()).await.unwrap();
        let stats = table.base_file_column_stats(&[]).await.unwrap();
        assert_eq!(stats.map(|stats| stats.len()), Some(0));
    }

    /// A table written by this crate with string values longer than parquet's statistics
    /// truncation length: the bounds are truncated, so they no longer equal the values, and
    /// still bound every value.
    #[tokio::test]
    async fn test_base_file_column_stats_bounds_of_long_strings_are_loose_but_valid() {
        use arrow_array::{Array, ArrayRef, StringArray};

        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let mut table = Table::create(base_uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let notes = [
            format!("{}1", "b".repeat(100)),
            format!("{}z", "m".repeat(80)),
            format!("{}9", "y".repeat(70)),
        ];
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("note", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(StringArray::from(notes.to_vec())),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();

        let table = Table::new(base_uri).await.unwrap();
        let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        let stats = table
            .base_file_column_stats(&slices)
            .await
            .unwrap()
            .expect("tables written by this crate maintain column_stats");
        assert_eq!(stats.len(), 1);
        let note = &stats[0]["note"];
        let bound = |value: &Option<ArrayRef>| {
            let value = arrow::compute::cast(value.as_ref().unwrap(), &DataType::Utf8).unwrap();
            let value = value.as_any().downcast_ref::<StringArray>().unwrap();
            assert_eq!(value.len(), 1);
            value.value(0).to_string()
        };
        let (min, max) = (bound(&note.min_value), bound(&note.max_value));
        let (true_min, true_max) = (notes.iter().min().unwrap(), notes.iter().max().unwrap());
        assert!(min.len() < true_min.len() && max.len() < true_max.len());
        assert!(min.as_str() <= true_min.as_str(), "{min} > {true_min}");
        assert!(max.as_str() >= true_max.as_str(), "{max} < {true_max}");
        assert_eq!(note.value_count, 3);
        assert_eq!(note.null_count, 0);
    }

    /// The lookup asks only for the columns the `column_stats` index definition lists.
    #[tokio::test]
    async fn test_base_file_column_stats_looks_up_the_indexed_columns_only() {
        use arrow_array::{Int64Array, StringArray};

        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let mut table = Table::create(base_uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_option(
                crate::metadata::table::column_stats::COLUMN_STATS_COLUMN_LIST_KEY,
                "value",
            )
            .create()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(StringArray::from(vec!["x", "y"])),
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();

        let table = Table::new(base_uri).await.unwrap();
        let indexed = [
            "_hoodie_commit_time",
            "_hoodie_partition_path",
            "_hoodie_record_key",
            "value",
        ];
        let schema = table.get_schema_with_meta_fields().await.unwrap();
        let lookup = crate::write::metadata::column_stats_lookup_columns(&table, &schema)
            .await
            .unwrap();
        assert_eq!(
            lookup.as_deref(),
            Some(indexed.map(String::from).as_slice())
        );

        let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        let stats = table
            .base_file_column_stats(&slices)
            .await
            .unwrap()
            .unwrap();
        for columns in &stats {
            let mut names: Vec<&str> = columns.keys().map(String::as_str).collect();
            names.sort_unstable();
            assert_eq!(names, indexed);
        }
    }

    /// A table written by this crate with one appended batch per city.
    async fn create_column_stats_table(base_uri: &str) -> Table {
        use arrow_array::{Int64Array, StringArray};

        let mut table = Table::create(base_uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])),
                Arc::new(StringArray::from(vec!["sf", "ny"])),
                Arc::new(Int64Array::from(vec![1, 2])),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();
        table
    }

    /// An index definition that cannot be read only loses the narrowing of the lookup.
    #[tokio::test]
    async fn test_base_file_column_stats_without_a_readable_index_definition() {
        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        create_column_stats_table(base_uri).await;
        std::fs::write(dir.path().join(".hoodie/.index_defs/index.json"), b"{").unwrap();

        let table = Table::new(base_uri).await.unwrap();
        let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        let stats = table
            .base_file_column_stats(&slices)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stats.len(), 2);
        assert!(stats.iter().all(|columns| columns.contains_key("value")));
    }

    /// A metadata table compacted past the snapshot cannot be read as of it, which is
    /// no statistics rather than a failure.
    #[tokio::test]
    async fn test_base_file_column_stats_is_none_once_the_metadata_table_moved_past_the_snapshot() {
        use arrow_array::{Int64Array, StringArray};

        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        create_column_stats_table(base_uri).await;
        let table = Table::new(base_uri).await.unwrap();
        let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();

        let mut writer = Table::new_with_options(
            base_uri,
            [("hoodie.metadata.compact.max.delta.commits", "1")],
        )
        .await
        .unwrap();
        for (id, city) in [("c", "la"), ("d", "sf")] {
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Utf8, false),
                    Field::new("city", DataType::Utf8, false),
                    Field::new("value", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![id])),
                    Arc::new(StringArray::from(vec![city])),
                    Arc::new(Int64Array::from(vec![3])),
                ],
            )
            .unwrap();
            writer.append([batch]).await.unwrap();
        }
        assert!(
            table
                .base_file_column_stats(&slices)
                .await
                .unwrap()
                .is_none()
        );
    }

    /// A table without a `column_stats` index definition may index any column, so every
    /// column is looked up.
    #[tokio::test]
    async fn test_column_stats_lookup_columns_without_an_index_definition_is_none() {
        let table = Table::new(SampleTable::V6Nonpartitioned.url_to_cow().as_str())
            .await
            .unwrap();
        let schema = table.get_schema_with_meta_fields().await.unwrap();
        assert_eq!(
            crate::write::metadata::column_stats_lookup_columns(&table, &schema)
                .await
                .unwrap(),
            None
        );
    }

    /// The table total is estimated file by file, so the per-file footer overhead
    /// is taken out once per file rather than once for the whole table.
    #[tokio::test]
    async fn test_compute_table_stats_estimates_rows_per_base_file() {
        let base_url = SampleTable::V9TxnsSimpleMeta.url_to_cow();
        let table = Table::new(base_url.as_str()).await.unwrap();
        let (estimated_rows, _) = table.compute_table_stats(None).await.unwrap();

        let partition_schema = table.get_partition_schema().await.unwrap();
        let pruner = PartitionPruner::new(&[], &partition_schema, &table.hudi_configs).unwrap();
        let mdt = table.get_or_init_metadata_table().await.unwrap();
        let valid = table.valid_instant_timestamps(mdt).await.unwrap();
        let records = mdt
            .fetch_files_partition_records(&pruner, &valid)
            .await
            .unwrap();
        let reader = crate::file_group::base_file::parquet::ParquetBaseFileReader::new(
            table.file_system_view.storage.clone(),
        );
        let mut num_files = 0_u64;
        let mut actual_rows = 0_u64;
        for record in records.values().filter(|r| !r.is_all_partitions()) {
            for (name, _) in record.active_files_with_sizes() {
                let path = format!("{}/{name}", record.key);
                let footer = reader.get_parquet_metadata(&path).await.unwrap();
                num_files += 1;
                actual_rows += footer.file_metadata().num_rows() as u64;
            }
        }
        // Each of these small files estimates to between one row and one more than it
        // holds; subtracting the footer once for the whole table would instead count
        // every other file's footer (about 437 KB each) as rows.
        assert!(num_files > 1);
        assert!(
            (num_files..=actual_rows + num_files).contains(&estimated_rows),
            "estimated {estimated_rows} rows for {num_files} files holding {actual_rows}"
        );
    }

    #[tokio::test]
    async fn test_compute_table_stats_returns_none_when_base_file_extension_does_not_match() {
        let base_url = SampleTable::V9TxnsSimpleMeta.url_to_cow();
        let table = Table::new_with_options(
            base_url.as_str(),
            [
                (BaseFileFormat.as_ref(), BaseFileFormatValue::HFile.as_ref()),
                (HudiInternalConfig::SkipConfigValidation.as_ref(), "true"),
            ],
        )
        .await
        .unwrap();
        assert!(table.is_metadata_table_enabled());
        assert!(table.compute_table_stats(None).await.is_none());
    }

    #[tokio::test]
    async fn test_compute_table_stats_without_mdt() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let table = Table::new(base_url.as_str()).await.unwrap();
        assert!(!table.is_metadata_table_enabled());

        let stats = table.compute_table_stats(None).await;
        assert!(stats.is_none(), "Stats should be None for non-MDT table");
    }

    #[tokio::test]
    async fn test_compute_table_stats_returns_none_for_incremental() {
        let base_url = SampleTable::V6SimplekeygenNonhivestyleOverwritetable.url_to_mor_parquet();
        let table = Table::new(base_url.as_str()).await.unwrap();

        let options = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_end_timestamp("20250121000656060");
        assert!(
            table.compute_table_stats(Some(&options)).await.is_none(),
            "Incremental stats should be None"
        );
    }

    #[tokio::test]
    async fn test_clone_table_with_mdt() {
        let base_url = SampleTable::V9TxnsNonpartMeta.url_to_mor_avro();
        let table = Table::new(base_url.as_str()).await.unwrap();
        assert!(table.is_metadata_table_enabled());

        let cloned = table.clone();
        assert_eq!(cloned.table_name(), table.table_name());
        assert_eq!(cloned.table_type(), table.table_type());

        // Clone shares the cached metadata table via Arc<OnceCell>
        let file_slices = cloned.get_file_slices(&ReadOptions::new()).await.unwrap();
        assert!(!file_slices.is_empty());

        // compute_table_stats works on cloned table
        let stats = cloned.compute_table_stats(None).await;
        assert!(stats.is_some());
        let (rows, bytes) = stats.unwrap();
        assert!(rows > 0);
        assert!(bytes > 0);
    }

    #[tokio::test]
    async fn test_get_file_slices_falls_back_to_storage_when_metadata_table_init_fails() {
        let base_url = SampleTable::V9TxnsSimpleNometa.url_to_cow();
        let table =
            Table::new_with_options(base_url.as_str(), [("hoodie.metadata.enable", "true")])
                .await
                .unwrap();
        assert!(table.is_metadata_table_enabled());

        let file_slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        assert!(!file_slices.is_empty());
    }

    #[tokio::test]
    async fn test_get_file_slices_with_mdt() {
        let base_url = SampleTable::V9TxnsSimpleMeta.url_to_cow();
        let table = Table::new(base_url.as_str()).await.unwrap();
        assert!(table.is_metadata_table_enabled());

        // This exercises the MDT code path in get_file_slices_inner:
        // metadata table init, fetch_files_partition_records, and
        // fs_view's load_file_groups with estimator
        let file_slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        assert!(!file_slices.is_empty());

        // Verify file metadata is populated from MDT with estimated stats
        for fsl in &file_slices {
            let metadata = fsl
                .base_file
                .as_ref()
                .unwrap()
                .file_metadata
                .as_ref()
                .unwrap();
            assert!(metadata.size > 0);
        }
    }

    #[tokio::test]
    async fn test_get_file_slices_with_mdt_quickstart_table() {
        use hudi_test::QuickstartTripsTable;

        let table_path = QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro();
        let table = Table::new(&table_path).await.unwrap();
        assert!(table.is_metadata_table_enabled());

        let metadata_table = table.get_or_init_metadata_table().await.unwrap();
        let partition_schema = table.get_partition_schema().await.unwrap();
        let partition_pruner =
            PartitionPruner::new(&[], &partition_schema, table.hudi_configs.as_ref()).unwrap();
        let valid = table
            .valid_instant_timestamps(metadata_table)
            .await
            .unwrap();
        let records = metadata_table
            .fetch_files_partition_records(&partition_pruner, &valid)
            .await
            .unwrap();
        assert!(!records.is_empty());

        let file_slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        assert!(!file_slices.is_empty());
    }

    /// The rows of `batches` restricted to `columns`, each rendered as one
    /// string and sorted, so two reads compare regardless of batch boundaries
    /// and row order.
    fn sorted_rows(batches: &[RecordBatch], columns: &[String]) -> Vec<String> {
        use arrow::array::{Array, make_array};
        use arrow::util::display::array_value_to_string;
        let mut rows = Vec::new();
        for batch in batches {
            let arrays: Vec<_> = columns
                .iter()
                .map(|c| {
                    let column = batch
                        .column_by_name(c)
                        .unwrap_or_else(|| panic!("column '{c}' missing from the read"))
                        .clone();
                    // Formatting a timestamp in a named zone such as "UTC" needs
                    // arrow's chrono-tz, which a build without default features
                    // leaves out, so the zone is dropped and the instant kept.
                    match column.data_type() {
                        DataType::Timestamp(unit, Some(_)) => make_array(
                            column
                                .to_data()
                                .into_builder()
                                .data_type(DataType::Timestamp(*unit, None))
                                .build()
                                .unwrap(),
                        ),
                        _ => column,
                    }
                })
                .collect();
            for i in 0..batch.num_rows() {
                let row: Vec<String> = arrays
                    .iter()
                    .map(|a| array_value_to_string(a, i).unwrap())
                    .collect();
                rows.push(row.join("|"));
            }
        }
        rows.sort();
        rows
    }

    /// The table's columns a merge does not need on its own: not a meta field,
    /// a record key or an ordering field. Projecting to these is what makes the
    /// merge-on-read reader add its own columns back.
    async fn columns_the_merge_does_not_need(table: &Table) -> Vec<String> {
        let keys: Vec<String> = table
            .hudi_configs
            .try_get(HudiTableConfig::RecordKeyFields)
            .unwrap()
            .map(Into::into)
            .unwrap_or_default();
        let ordering: Vec<String> = table
            .hudi_configs
            .try_get(HudiTableConfig::OrderingFields)
            .unwrap()
            .map(Into::into)
            .unwrap_or_default();
        table
            .get_schema()
            .await
            .unwrap()
            .fields()
            .iter()
            .map(|f| f.name().to_string())
            .filter(|n| !n.starts_with("_hoodie_") && !keys.contains(n) && !ordering.contains(n))
            .collect()
    }

    async fn collect_stream(table: &Table, options: &ReadOptions) -> Vec<RecordBatch> {
        use futures::StreamExt;
        let mut stream = table.read_stream(options).await.unwrap();
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap());
        }
        batches
    }

    /// A projected merge-on-read read returns exactly what the full read
    /// returns for the same columns, eagerly and streamed, though the reader
    /// now reads only the projection plus the columns the merge needs. Covers
    /// event-time and commit-time ordering, a delete block, and a column added
    /// after the base file was written.
    #[tokio::test]
    async fn test_v2_projected_read_matches_the_full_read() {
        use crate::config::read::HudiReadConfig;
        use hudi_test::QuickstartTripsTable;

        for fixture in [
            QuickstartTripsTable::V8Trips8I3U1D,
            QuickstartTripsTable::V9Mor8I4UCommitTime,
            QuickstartTripsTable::V9MorNonpart3Commits,
            QuickstartTripsTable::MorEvoAddCol,
        ] {
            let table = Table::new(&fixture.path_to_mor_avro()).await.unwrap();
            let full_options = ReadOptions::new()
                .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2");
            let full = table.read(&full_options).await.unwrap();

            let candidates = columns_the_merge_does_not_need(&table).await;
            assert!(
                !candidates.is_empty(),
                "{fixture:?} has no column to project"
            );
            let mut reversed = candidates.clone();
            reversed.reverse();
            for projection in [vec![candidates[0].clone()], reversed] {
                let expected = sorted_rows(&full, &projection);
                let options = full_options.clone().with_projection(projection.clone());

                let eager = table.read(&options).await.unwrap();
                assert_eq!(
                    sorted_rows(&eager, &projection),
                    expected,
                    "{fixture:?} eager {projection:?}"
                );

                let streamed = collect_stream(&table, &options).await;
                assert_eq!(
                    sorted_rows(&streamed, &projection),
                    expected,
                    "{fixture:?} streamed {projection:?}"
                );
                for batch in eager.iter().chain(streamed.iter()) {
                    let names: Vec<String> = batch
                        .schema()
                        .fields()
                        .iter()
                        .map(|f| f.name().to_string())
                        .collect();
                    assert_eq!(
                        names, projection,
                        "{fixture:?} keeps the projection's order"
                    );
                }
            }
        }
    }

    /// Reads `table` projected to `projection`, eagerly and streamed, and checks
    /// both return what `full` (the unprojected read with `options`) holds for
    /// those columns.
    async fn assert_projection_matches_full_read(
        table: &Table,
        options: &ReadOptions,
        full: &[RecordBatch],
        projection: &[String],
        label: &str,
    ) {
        let expected = sorted_rows(full, projection);
        let options = options.clone().with_projection(projection.to_vec());
        let eager = table.read(&options).await.unwrap();
        assert_eq!(
            sorted_rows(&eager, projection),
            expected,
            "{label} eager {projection:?}"
        );
        let streamed = collect_stream(table, &options).await;
        assert_eq!(
            sorted_rows(&streamed, projection),
            expected,
            "{label} streamed {projection:?}"
        );
    }

    /// A record from a partial-update block stays partial when it happens to
    /// carry every projected column. `k1`'s second update holds only `ts` and `b`
    /// and loses on ordering to its first, which holds `ts` and `a`; the fold
    /// must still take `b` from the loser, so a read projected to `b` sees
    /// `b-low`, not the base file's `b-init`. `k2` folds the other way round.
    /// With the spill tier, a 1 KiB merge budget spills every record, so the
    /// partial mark has to survive the round trip.
    #[tokio::test]
    async fn test_v2_projected_read_folds_a_partial_update_covering_the_projection() {
        use crate::config::read::HudiReadConfig;
        use hudi_test::QuickstartTripsTable;

        let mut budgets: Vec<Vec<(&str, &str)>> = vec![vec![]];
        if cfg!(feature = "spill-rocksdb") {
            budgets.push(vec![("hoodie.memory.merge.max.size", "1024")]);
        }
        for budget in budgets {
            let table = Table::new_with_options(
                &QuickstartTripsTable::MorPartialUpdateEventTime.path_to_mor_avro(),
                budget.clone(),
            )
            .await
            .unwrap();
            let options = ReadOptions::new()
                .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2");
            let full = table.read(&options).await.unwrap();
            let key = MetaField::RecordKey.as_ref().to_string();
            assert_eq!(
                sorted_rows(&full, &[key.clone(), "a".to_string(), "b".to_string()]),
                vec!["k1|a-high|b-low", "k2|a-low|b-high"],
                "{budget:?}"
            );
            for projection in [
                vec!["b".to_string()],
                vec![key.clone(), "b".to_string()],
                vec![key.clone(), "a".to_string()],
                vec![key.clone(), "a".to_string(), "b".to_string()],
            ] {
                assert_projection_matches_full_read(
                    &table,
                    &options,
                    &full,
                    &projection,
                    "partial update",
                )
                .await;
            }
        }
    }

    /// `log`, a log file of Avro data blocks, with each block rewritten as an
    /// HFile data block that keeps the block's header and its records' bytes.
    async fn avro_log_as_hfile_log(dir: &std::path::Path, log: &str) -> Vec<u8> {
        use crate::file_group::log_file::reader::LogFileReader;
        use crate::file_group::log_file::writer::write_log_block;
        use crate::file_group::log_file::{BlockMetadataKey, BlockType};
        use apache_avro::types::Value;

        let storage = Storage::new_with_base_url(
            crate::storage::util::parse_uri(dir.to_str().unwrap()).unwrap(),
        )
        .unwrap();
        let mut reader = LogFileReader::new(Arc::new(HudiConfigs::empty()), storage, log)
            .await
            .unwrap();
        let mut rewritten = Vec::new();
        for block in reader
            .read_all_blocks_metadata_only_unbounded()
            .await
            .unwrap()
        {
            assert_eq!(block.block_type, BlockType::AvroData);
            let schema =
                apache_avro::Schema::parse_str(&block.header[&BlockMetadataKey::Schema]).unwrap();
            // Content length, block version, record count, then each record
            // behind its length.
            let content = block
                .resident_content
                .expect("a small log file is resident");
            let count = u32::from_be_bytes(content[12..16].try_into().unwrap());
            let mut at = 16;
            let mut entries = Vec::new();
            for _ in 0..count {
                let len = u32::from_be_bytes(content[at..at + 4].try_into().unwrap()) as usize;
                let datum = content[at + 4..at + 4 + len].to_vec();
                at += 4 + len;
                let Value::Record(fields) =
                    apache_avro::from_avro_datum(&schema, &mut datum.as_slice(), None).unwrap()
                else {
                    panic!("a log record is an Avro record");
                };
                let key = fields
                    .into_iter()
                    .find(|(name, _)| name == MetaField::RecordKey.as_ref())
                    .map(|(_, value)| match value {
                        Value::Union(_, inner) => *inner,
                        other => other,
                    });
                let Some(Value::String(key)) = key else {
                    panic!("a log record carries its record key");
                };
                entries.push((key, datum));
            }
            let hfile =
                crate::hfile::HFileWriter::write(&entries, std::collections::BTreeMap::new())
                    .unwrap();
            rewritten.extend(write_log_block(BlockType::HfileData, block.header, &hfile));
        }
        rewritten
    }

    /// The fold of a partial update does not depend on the block format that
    /// carries it. The two updates of the test above, rewritten as HFile data
    /// blocks with the same headers and records, give the same full read, and
    /// every projected read returns what the full read holds.
    #[tokio::test]
    async fn test_v2_projected_read_folds_a_partial_update_in_an_hfile_block() {
        use crate::config::read::HudiReadConfig;
        use hudi_test::QuickstartTripsTable;

        fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
            std::fs::create_dir_all(to).unwrap();
            for entry in std::fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                let target = to.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy_dir(&entry.path(), &target);
                } else {
                    std::fs::copy(entry.path(), target).unwrap();
                }
            }
        }

        let fixture = QuickstartTripsTable::MorPartialUpdateEventTime.path_to_mor_avro();
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("table");
        copy_dir(std::path::Path::new(&fixture), &dir);
        let logs: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.contains(".log."))
            .collect();
        assert_eq!(logs.len(), 2, "one log file per partial update");
        for log in &logs {
            let rewritten = avro_log_as_hfile_log(&dir, log).await;
            std::fs::write(dir.join(log), rewritten).unwrap();
        }

        let table = Table::new(dir.to_str().unwrap()).await.unwrap();
        let options = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2");
        let full = table.read(&options).await.unwrap();
        let key = MetaField::RecordKey.as_ref().to_string();
        assert_eq!(
            sorted_rows(&full, &[key.clone(), "a".to_string(), "b".to_string()]),
            vec!["k1|a-high|b-low", "k2|a-low|b-high"]
        );
        for projection in [
            vec!["b".to_string()],
            vec![key.clone(), "b".to_string()],
            vec![key.clone(), "a".to_string()],
            vec![key.clone(), "a".to_string(), "b".to_string()],
        ] {
            assert_projection_matches_full_read(
                &table,
                &options,
                &full,
                &projection,
                "partial update in an HFile block",
            )
            .await;
        }
    }

    /// A projection over a slice merged by record position, over a table whose
    /// record key is a composite of data columns with no meta fields, and an
    /// empty projection (a row count) all return what the full read returns.
    #[tokio::test]
    async fn test_v2_projected_read_matches_the_full_read_for_other_merge_shapes() {
        use crate::config::read::HudiReadConfig;
        use hudi_test::{QuickstartTripsTable, SampleTable};

        let v2 = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2");

        let positions =
            Table::new(&QuickstartTripsTable::MorLayoutDuplicateKeys.path_to_mor_avro())
                .await
                .unwrap();
        let by_position = v2
            .clone()
            .with_hudi_option(HudiReadConfig::MergeUseRecordPositions.as_ref(), "true");
        let full = positions.read(&by_position).await.unwrap();
        let projection = vec![columns_the_merge_does_not_need(&positions).await[0].clone()];
        assert_projection_matches_full_read(
            &positions,
            &by_position,
            &full,
            &projection,
            "record positions",
        )
        .await;

        let virtual_key = Table::new(&SampleTable::V9TxnsComplexNometa.path_to_mor_avro())
            .await
            .unwrap();
        let full = virtual_key.read(&v2).await.unwrap();
        let candidates = columns_the_merge_does_not_need(&virtual_key).await;
        assert!(!candidates.is_empty());
        assert_projection_matches_full_read(
            &virtual_key,
            &v2,
            &full,
            &candidates[..1],
            "composite key without meta fields",
        )
        .await;

        let trips = Table::new(&QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro())
            .await
            .unwrap();
        let full_rows: usize = trips
            .read(&v2)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        let count_only = v2.clone().with_projection(Vec::<String>::new());
        let eager_rows: usize = trips
            .read(&count_only)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        let streamed_rows: usize = collect_stream(&trips, &count_only)
            .await
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!((eager_rows, streamed_rows), (full_rows, full_rows));
    }

    /// The projection reaches the base file: a projected merge-on-read read
    /// fetches fewer bytes than the full read of the same slices.
    #[tokio::test]
    async fn test_v2_projected_read_fetches_fewer_bytes() {
        use crate::config::read::HudiReadConfig;
        use crate::storage::counting::CountingObjectStore;
        use crate::table::builder::TableBuilder;
        use hudi_test::QuickstartTripsTable;
        use object_store::local::LocalFileSystem;

        let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
        let table =
            TableBuilder::from_base_uri(&QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro())
                .with_object_store(store)
                .build()
                .await
                .unwrap();
        let options = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2");
        let projection = vec![columns_the_merge_does_not_need(&table).await[0].clone()];

        // Warm up anything a first read caches (schema, metadata table), so the
        // two measured reads differ only in the columns they decode.
        collect_stream(&table, &options).await;

        let before = counts.bytes_read();
        let full = collect_stream(&table, &options).await;
        let full_bytes = counts.bytes_read() - before;

        let before = counts.bytes_read();
        let projected =
            collect_stream(&table, &options.clone().with_projection(projection.clone())).await;
        let projected_bytes = counts.bytes_read() - before;

        assert_eq!(
            sorted_rows(&projected, &projection),
            sorted_rows(&full, &projection)
        );
        assert!(
            projected_bytes < full_bytes,
            "a projected read must fetch fewer bytes: projected {projected_bytes}, full {full_bytes}"
        );
    }

    /// Row groups in a local parquet file, read straight from its footer.
    fn local_row_groups(table: &Table, relative_path: &str) -> usize {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let file = std::fs::File::open(local_path(table, relative_path)).unwrap();
        SerializedFileReader::new(file)
            .unwrap()
            .metadata()
            .num_row_groups()
    }

    fn local_path(table: &Table, relative_path: &str) -> std::path::PathBuf {
        table.base_url().to_file_path().unwrap().join(relative_path)
    }

    async fn drain(
        stream: futures::stream::BoxStream<'static, Result<RecordBatch>>,
    ) -> Vec<RecordBatch> {
        use futures::TryStreamExt;
        stream.try_collect().await.unwrap()
    }

    /// What one slice read sent to its base file, read with and without the
    /// base file's size.
    struct BaseFileRequests {
        /// `(heads, gets)` with the size given.
        with_size: (usize, usize),
        /// `(heads, gets)` with the size looked up.
        without_size: (usize, usize),
        row_groups: usize,
        sized_rows: Vec<String>,
        looked_up_rows: Vec<String>,
    }

    /// Reads one slice of the wanted shape twice, with and without its base
    /// file's size, counting the requests each read sends to the base file.
    async fn base_file_requests(
        fixture_path: &str,
        options: ReadOptions,
        want_logs: bool,
    ) -> BaseFileRequests {
        use crate::storage::counting::CountingObjectStore;
        use crate::table::builder::TableBuilder;
        use object_store::local::LocalFileSystem;

        let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
        let table = TableBuilder::from_base_uri(fixture_path)
            .with_object_store(store)
            .build()
            .await
            .unwrap();
        let slice = table
            .get_file_slices(&options)
            .await
            .unwrap()
            .into_iter()
            .find(|s| s.base_file.is_some() && s.has_log_file() == want_logs)
            .expect("the fixture has a slice of the wanted shape");
        let path = slice.base_file_relative_path().unwrap().unwrap();
        let logs: Vec<String> = slice
            .log_files
            .iter()
            .map(|l| slice.log_file_relative_path(l).unwrap())
            .collect();
        let size = std::fs::metadata(local_path(&table, &path)).unwrap().len();
        let projection = columns_the_merge_does_not_need(&table).await[..1].to_vec();
        let options = options.with_projection(projection.clone());
        let reader = table
            .create_file_group_reader_with_options(Some(&options), Vec::<(String, String)>::new())
            .await
            .unwrap();

        let before = counts.requests_to(&path);
        let sized = drain(
            reader
                .read_file_slice_from_paths_stream_with_base_file_size(
                    &path,
                    Some(size),
                    logs.clone(),
                    &options,
                )
                .await
                .unwrap(),
        )
        .await;
        let after = counts.requests_to(&path);
        let with_size = (after.0 - before.0, after.1 - before.1);

        let before = counts.requests_to(&path);
        let looked_up = drain(
            reader
                .read_file_slice_from_paths_stream(&path, logs, &options)
                .await
                .unwrap(),
        )
        .await;
        let after = counts.requests_to(&path);
        let without_size = (after.0 - before.0, after.1 - before.1);

        BaseFileRequests {
            with_size,
            without_size,
            row_groups: local_row_groups(&table, &path),
            sized_rows: sorted_rows(&sized, &projection),
            looked_up_rows: sorted_rows(&looked_up, &projection),
        }
    }

    /// A copy-on-write slice read opens its base file once: no size lookup when
    /// the size is given, and one footer fetch, so the only other reads are the
    /// projected column's chunks.
    #[tokio::test]
    async fn test_base_file_stream_fetches_the_footer_once() {
        let fixture = hudi_test::SampleTable::V8Nonpartitioned.path_to_cow();
        let BaseFileRequests {
            with_size,
            without_size,
            row_groups,
            sized_rows,
            looked_up_rows,
        } = base_file_requests(&fixture, ReadOptions::new(), false).await;
        assert_eq!(with_size.0, 0, "a known size needs no metadata lookup");
        assert_eq!(
            without_size.0, 1,
            "an unknown size costs one metadata lookup"
        );
        assert!(
            with_size.1 <= 2 + row_groups,
            "one footer fetch (two requests) plus one per row group, got {} gets for {row_groups} row groups",
            with_size.1
        );
        assert_eq!(with_size.1, without_size.1);
        assert_eq!(sized_rows, looked_up_rows);
    }

    /// A merging slice read opens its base file once too, through the
    /// merge-on-read reader.
    #[tokio::test]
    async fn test_merging_stream_fetches_the_base_file_footer_once() {
        use crate::config::read::HudiReadConfig;
        use hudi_test::QuickstartTripsTable;

        let fixture = QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro();
        let options = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2");
        let BaseFileRequests {
            with_size,
            without_size,
            row_groups,
            sized_rows,
            looked_up_rows,
        } = base_file_requests(&fixture, options, true).await;
        assert_eq!(with_size.0, 0, "a known size needs no metadata lookup");
        assert_eq!(
            without_size.0, 1,
            "an unknown size costs one metadata lookup"
        );
        assert!(
            with_size.1 <= 2 + row_groups * 2,
            "one footer fetch (two requests) plus the merge's column chunks, got {} gets for {row_groups} row groups",
            with_size.1
        );
        assert_eq!(sized_rows, looked_up_rows);
    }

    /// An incremental read narrows rows by `_hoodie_commit_time` after the
    /// merge, so a projection without that column still gets it from the
    /// reader and returns what the full incremental read returns.
    #[tokio::test]
    async fn test_v2_projected_incremental_read_matches_the_full_read() {
        use crate::config::read::HudiReadConfig;
        use hudi_test::QuickstartTripsTable;

        let table = Table::new(&QuickstartTripsTable::V9MorCompactedIncremental.path_to_mor_avro())
            .await
            .unwrap();
        let options = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2")
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp("20260807223527000")
            .with_end_timestamp("20260807223532000");
        let full = table.read(&options).await.unwrap();
        let projection = vec![columns_the_merge_does_not_need(&table).await[0].clone()];
        let projected = table
            .read(&options.clone().with_projection(projection.clone()))
            .await
            .unwrap();
        let expected = sorted_rows(&full, &projection);
        assert!(!expected.is_empty(), "the window must admit some rows");
        assert_eq!(sorted_rows(&projected, &projection), expected);
    }

    fn slice_files(slices: &[FileSlice]) -> Vec<String> {
        let mut files: Vec<String> = slices
            .iter()
            .map(|fs| {
                let base = fs.base_file.as_ref().map(|b| b.file_name());
                let logs: Vec<String> = fs.log_files.iter().map(|l| l.file_name()).collect();
                format!("{}/{base:?}/{logs:?}", fs.partition_path)
            })
            .collect();
        files.sort();
        files
    }

    /// The storage requests of `plan`, recorded from when it starts.
    async fn requests_of<T>(
        recording: &crate::storage::recording::RecordingGuard,
        plan: impl std::future::Future<Output = Result<T>>,
    ) -> Result<(T, Vec<crate::storage::recording::Request>)> {
        let start = std::time::Instant::now();
        let planned = plan.await?;
        let requests = recording
            .log
            .requests()
            .into_iter()
            .filter(|r| r.start >= start)
            .collect();
        Ok((planned, requests))
    }

    /// GETs of the data table's latest completed commit file among `requests`.
    fn latest_commit_gets(table: &Table, requests: &[crate::storage::recording::Request]) -> usize {
        let latest = format!(
            "/{}",
            table.timeline.completed_commits.last().unwrap().file_name()
        );
        requests
            .iter()
            .filter(|r| {
                r.kind == crate::storage::recording::RequestKind::Get
                    && !r.path.contains("/.hoodie/metadata/")
                    && r.path.ends_with(&latest)
            })
            .count()
    }

    /// Opening a table and reading it fetches the latest commit's metadata
    /// once, though the plan, the reader and the row estimate all use it.
    #[tokio::test]
    async fn a_read_fetches_the_latest_commit_metadata_once() -> Result<()> {
        use crate::storage::recording::record_storage_requests;

        // Keep the fresh extraction alive for the whole loop; a bare temporary
        // would be dropped before its directory is read.
        let cow_fresh = SampleTable::V9TxnsSimpleMeta.path_to_cow_fresh();
        let mor_cached = SampleTable::V9TxnsSimpleMeta.path_to_mor_avro();
        for base_uri in [cow_fresh.as_str(), mor_cached.as_str()] {
            let recording = record_storage_requests(std::time::Duration::ZERO, false);
            let table = Table::new(base_uri).await?;
            let batches = table.read(&ReadOptions::new()).await?;
            let requests = recording.log.requests();
            drop(recording);

            assert!(batches.iter().any(|b| b.num_rows() > 0), "{base_uri}");
            assert_eq!(
                latest_commit_gets(&table, &requests),
                1,
                "{base_uri}: {requests:#?}"
            );
        }
        Ok(())
    }

    /// A file group reader built after another of the same snapshot, on the
    /// handle or a clone of it, makes no storage request; a DataFusion scan
    /// builds one per query.
    #[tokio::test]
    async fn a_later_reader_of_the_snapshot_makes_no_storage_request() -> Result<()> {
        use crate::storage::recording::record_storage_requests;

        let base_uri = SampleTable::V9TxnsSimpleMeta.path_to_mor_avro();
        let recording = record_storage_requests(std::time::Duration::ZERO, false);
        let table = Table::new(&base_uri).await?;
        table
            .create_file_group_reader_with_options(None, empty_options())
            .await?;
        let clone = table.clone();
        let (_, requests) = requests_of(&recording, async {
            table
                .create_file_group_reader_with_options(None, empty_options())
                .await?;
            clone
                .create_file_group_reader_with_options(None, empty_options())
                .await
        })
        .await?;
        drop(recording);

        assert!(requests.is_empty(), "{requests:#?}");
        Ok(())
    }

    /// A plan of the whole table after another of the same snapshot, on the
    /// handle or a clone of it, reads nothing from the metadata table and plans
    /// the same slices.
    #[tokio::test]
    async fn a_later_plan_of_the_snapshot_reuses_the_metadata_table_read() -> Result<()> {
        use crate::storage::recording::record_storage_requests;

        let base_uri = SampleTable::V9TxnsNonpartMeta.path_to_cow_fresh();
        let recording = record_storage_requests(std::time::Duration::from_millis(1), false);
        let table = Table::new(&base_uri).await?;
        let (first, first_requests) =
            requests_of(&recording, table.get_file_slices(&ReadOptions::new())).await?;
        let (second, second_requests) =
            requests_of(&recording, table.get_file_slices(&ReadOptions::new())).await?;
        let clone = table.clone();
        let (third, third_requests) =
            requests_of(&recording, clone.get_file_slices(&ReadOptions::new())).await?;
        drop(recording);

        let metadata_reads = |requests: &[crate::storage::recording::Request]| {
            requests
                .iter()
                .filter(|r| r.path.contains("/.hoodie/metadata/"))
                .count()
        };
        assert!(!first.is_empty());
        assert!(metadata_reads(&first_requests) > 0, "{first_requests:#?}");
        assert_eq!(metadata_reads(&second_requests), 0, "{second_requests:#?}");
        assert_eq!(metadata_reads(&third_requests), 0, "{third_requests:#?}");
        assert_eq!(slice_files(&second), slice_files(&first));
        assert_eq!(slice_files(&third), slice_files(&first));
        Ok(())
    }

    /// A later pruning plan of the snapshot whose filters cannot prune
    /// partitions does not open the metadata table or read the `files`
    /// partition again.
    #[tokio::test]
    async fn a_later_pruning_plan_does_not_reread_the_files_partition() -> Result<()> {
        use crate::storage::recording::record_storage_requests;

        let base_uri = SampleTable::V9TxnsSimpleMeta.path_to_cow_fresh();
        let recording = record_storage_requests(std::time::Duration::from_millis(1), false);
        let table = Table::new(&base_uri).await?;
        let options = ReadOptions::new().with_filters([("txn_ts", ">=", "1700800000000")])?;
        table.get_file_slices(&options).await?;
        let (second, requests) = requests_of(&recording, table.get_file_slices(&options)).await?;
        drop(recording);

        assert!(
            !requests
                .iter()
                .any(|r| r.path.contains("/.hoodie/metadata/files/")
                    || r.path.ends_with("/.hoodie/metadata/.hoodie/timeline")),
            "{requests:#?}"
        );
        let fresh = Table::new(&base_uri)
            .await?
            .get_file_slices(&options)
            .await?;
        assert_eq!(slice_files(&second), slice_files(&fresh));
        Ok(())
    }

    /// A plan restricted to some partitions neither reuses nor replaces what
    /// a whole-table plan read from the metadata table, and takes the schema
    /// that plan read.
    #[tokio::test]
    async fn a_partition_pruned_plan_reads_the_metadata_table_itself() -> Result<()> {
        use crate::storage::recording::record_storage_requests;

        let base_uri = SampleTable::V9TxnsSimpleMeta.path_to_cow_fresh();
        let recording = record_storage_requests(std::time::Duration::from_millis(50), false);
        let table = Table::new(&base_uri).await?;
        let whole = table.get_file_slices(&ReadOptions::new()).await?;
        let cached = table
            .cached_metadata_snapshot()
            .expect("a whole-table plan");
        let partition = whole[0].partition_path.clone();
        let region = partition.strip_prefix("region=").unwrap();
        let options = ReadOptions::new().with_filters([("region", "=", region)])?;
        let (pruned, requests) = requests_of(&recording, table.get_file_slices(&options)).await?;
        drop(recording);

        assert!(
            requests
                .iter()
                .any(|r| r.path.contains("/.hoodie/metadata/files/")),
            "{requests:#?}"
        );
        assert_eq!(latest_commit_gets(&table, &requests), 0, "{requests:#?}");
        assert!(!pruned.is_empty());
        assert!(pruned.iter().all(|fs| fs.partition_path == partition));
        let fresh = Table::new(&base_uri)
            .await?
            .get_file_slices(&options)
            .await?;
        assert_eq!(slice_files(&pruned), slice_files(&fresh));
        assert!(Arc::ptr_eq(
            &cached,
            &table.cached_metadata_snapshot().unwrap()
        ));
        Ok(())
    }

    /// A reload that lists a completed overwrite the cached read never saw, in
    /// the data or the metadata table, misses the cache, though the overwrite
    /// completed below the latest instant and so leaves the latest time and the
    /// pending instants unchanged.
    #[tokio::test]
    async fn a_reload_listing_an_unseen_overwrite_misses_the_cache() -> Result<()> {
        const OVERWRITE: &str = "20260307162454799";
        fn move_overwrite(from: &std::path::Path, to: &std::path::Path) {
            for entry in std::fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                if entry.file_name().to_string_lossy().starts_with(OVERWRITE) {
                    std::fs::rename(entry.path(), to.join(entry.file_name())).unwrap();
                }
            }
        }

        let base_uri = SampleTable::V9TxnsSimpleMeta.path_to_cow_fresh();
        let timelines = [".hoodie/timeline", ".hoodie/metadata/.hoodie/timeline"]
            .map(|dir| std::path::Path::new(&base_uri).join(dir));
        let hidden = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        for (timeline, hidden) in timelines.iter().zip(&hidden) {
            move_overwrite(timeline, hidden.path());
        }
        let mut table = Table::new(&base_uri).await?;
        let before = table.get_file_slices(&ReadOptions::new()).await?;
        assert!(
            table.cached_metadata_snapshot().is_some(),
            "the plan must list through the metadata table"
        );
        let (latest, pending) = (
            table.timeline.listed.latest.clone(),
            table.timeline.listed.pending.clone(),
        );

        for (timeline, hidden) in timelines.iter().zip(&hidden) {
            move_overwrite(hidden.path(), timeline);
        }
        table.timeline.reload_completed_commits().await?;
        assert_eq!(table.timeline.listed.latest, latest);
        assert_eq!(table.timeline.listed.pending, pending);
        let after = table.get_file_slices(&ReadOptions::new()).await?;
        let fresh = Table::new(&base_uri)
            .await?
            .get_file_slices(&ReadOptions::new())
            .await?;
        assert_ne!(
            slice_files(&before),
            slice_files(&fresh),
            "the overwrite must change the plan"
        );
        assert_eq!(slice_files(&after), slice_files(&fresh));
        Ok(())
    }

    /// A write on the handle drops what its plans read from the metadata
    /// table, so the next plan sees the write.
    #[tokio::test]
    async fn a_write_drops_the_metadata_table_read_of_earlier_plans() -> Result<()> {
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        let batch = |id: &str| {
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Utf8, false),
                    Field::new("value", DataType::Int64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![id])),
                    Arc::new(Int64Array::from(vec![1])),
                ],
            )
            .unwrap()
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut table = Table::create(path)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await?;
        table.append([batch("a")]).await?;
        table.get_file_slices(&ReadOptions::new()).await?;
        let read = Arc::downgrade(
            &table
                .cached_metadata_snapshot()
                .expect("the plan must list through the metadata table"),
        );

        table.append([batch("b")]).await?;
        assert!(read.upgrade().is_none(), "the write must drop the read");
        let after = table.get_file_slices(&ReadOptions::new()).await?;
        let fresh = Table::new(path)
            .await?
            .get_file_slices(&ReadOptions::new())
            .await?;
        assert_eq!(slice_files(&after), slice_files(&fresh));
        Ok(())
    }

    /// The longest run of requests in `requests` each starting after the one
    /// before it ended: the round trips a plan waits for one after another.
    fn sequential_rounds(requests: &[crate::storage::recording::Request]) -> usize {
        let mut by_end: Vec<_> = requests.iter().collect();
        by_end.sort_by_key(|r| r.end);
        let mut rounds = 0;
        let mut last_end = None;
        for request in by_end {
            if last_end.is_none_or(|end| request.start >= end) {
                rounds += 1;
                last_end = Some(request.end);
            }
        }
        rounds
    }

    /// A cold plan through the metadata table reads what does not depend on
    /// another read alongside it: the metadata table opens while the schema is
    /// read, the row-count sample's footer is read while the metadata table is,
    /// the `files` partition is listed without listing the others, and its
    /// slice's base file is read with its log files, at the size its listing
    /// gave.
    #[tokio::test]
    async fn cold_plan_reads_independent_files_concurrently() -> Result<()> {
        use crate::storage::recording::{Request, RequestKind, record_storage_requests};

        let base_uri = SampleTable::V9TxnsNonpartMeta.path_to_cow_fresh();
        let recording = record_storage_requests(std::time::Duration::from_millis(50), false);
        let table = Table::new(&base_uri).await?;
        let plan_start = std::time::Instant::now();
        let file_slices = table.get_file_slices(&ReadOptions::new()).await?;
        let plan: Vec<Request> = recording
            .log
            .requests()
            .into_iter()
            .filter(|r| r.start >= plan_start)
            .collect();
        drop(recording);

        assert!(!file_slices.is_empty());
        assert!(
            table.cached_metadata_table.initialized() && table.cached_estimator.initialized(),
            "the plan must list through the metadata table and sample a footer"
        );

        let matching = |kind: RequestKind, wanted: &dyn Fn(&str) -> bool| -> Vec<&Request> {
            plan.iter()
                .filter(|r| r.kind == kind && wanted(&r.path))
                .collect()
        };
        let overlap = |a: &[&Request], b: &[&Request]| {
            a.iter()
                .any(|x| b.iter().any(|y| x.start < y.end && y.start < x.end))
        };
        let commit = matching(RequestKind::Get, &|p| p.ends_with(".commit"));
        let mdt_properties = matching(RequestKind::Get, &|p| {
            p.ends_with(".hoodie/metadata/.hoodie/hoodie.properties")
        });
        let footer = matching(RequestKind::Get, &|p| {
            !p.contains("/.hoodie/") && p.ends_with(".parquet")
        });
        let mdt_reads: Vec<&Request> = plan
            .iter()
            .filter(|r| r.path.contains("/.hoodie/metadata/"))
            .collect();
        let hfile = matching(RequestKind::Get, &|p| p.ends_with(".hfile"));
        let mdt_logs = matching(RequestKind::Get, &|p| {
            p.contains("/.hoodie/metadata/files/.files-")
        });
        let mdt_partition_listings = matching(RequestKind::List, &|p| {
            p.contains(".hoodie/metadata") && !p.contains(".hoodie/metadata/.hoodie")
        });

        assert!(overlap(&commit, &mdt_properties), "{plan:#?}");
        assert!(overlap(&footer, &mdt_reads), "{plan:#?}");
        // The `files` partition is listed directly, not found by listing them all.
        assert_eq!(mdt_partition_listings.len(), 1, "{plan:#?}");
        assert!(
            mdt_partition_listings[0]
                .path
                .ends_with(".hoodie/metadata/files")
        );
        // ... while the metadata table opens, which the listing does not need.
        assert!(
            overlap(&mdt_partition_listings, &mdt_properties),
            "{plan:#?}"
        );
        // The sample's footer is read at the size its commit recorded, without
        // first asking the store for it. The count catches a size lookup only
        // because the recorder logs a HEAD as a `Get`: one would make it three.
        let sampled: std::collections::HashSet<&str> =
            footer.iter().map(|r| r.path.as_str()).collect();
        assert_eq!(sampled.len(), 1, "{plan:#?}");
        assert_eq!(footer.len(), 2, "{plan:#?}");
        assert_eq!(hfile.len(), 1, "{plan:#?}");
        assert!(overlap(&hfile, &mdt_logs), "{plan:#?}");
        let rounds = sequential_rounds(&plan);
        assert!(rounds <= 5, "{rounds} sequential rounds: {plan:#?}");
        Ok(())
    }

    /// A plan that may prune with the metadata table's `column_stats` lists that
    /// partition and `files` once each, while the metadata table opens, and its
    /// reads take those listings: the plan matches one whose reads list the
    /// partitions themselves.
    #[tokio::test]
    async fn a_pruning_plan_lists_metadata_partitions_while_the_metadata_table_opens() -> Result<()>
    {
        use crate::config::read::HudiReadConfig;
        use crate::expr::filter::from_str_tuples;
        use crate::storage::recording::{Request, RequestKind, record_storage_requests};
        use crate::table::fs_view::MetadataListing;
        use hudi_test::TableFormat;

        /// The base files of `slices`: a plan that prunes with `column_stats`
        /// reads base files only.
        fn slice_files(slices: &[FileSlice]) -> Vec<String> {
            let mut files: Vec<String> = slices
                .iter()
                .filter_map(|fs| {
                    let base = fs.base_file.as_ref()?;
                    Some(format!("{}/{}", fs.partition_path, base.file_name()))
                })
                .collect();
            files.sort();
            files
        }

        /// The plan with every metadata partition listed by the read that needs it.
        async fn plan_without_listings(
            table: &Table,
            filters: &[Filter],
        ) -> Result<Vec<FileSlice>> {
            let timestamp = table.timeline.get_latest_commit_time()?;
            let timeline_view = table.timeline.create_view_as_of(&timestamp).await?;
            let partition_schema = table.get_partition_schema().await?;
            let table_schema = table.get_schema_with_meta_fields().await?;
            let partition_pruner =
                PartitionPruner::new(filters, &partition_schema, table.hudi_configs.as_ref())?;
            let file_pruner = FilePruner::new(filters, &table_schema, &partition_schema)?;
            let mdt = table.metadata_table_now().await?;
            let valid_instants = table.valid_instant_timestamps(&mdt).await?;
            let files = mdt
                .fetch_files_partition_records(&partition_pruner, &valid_instants)
                .await?;
            table
                .file_system_view
                .get_file_slices(
                    &partition_pruner,
                    &file_pruner,
                    &table_schema,
                    &timeline_view,
                    Some(MetadataListing {
                        table: &mdt,
                        valid_instants: &valid_instants,
                        files: &files,
                        column_stats: None,
                    }),
                    None,
                    false,
                )
                .await
        }

        let txn_ts = ("txn_ts", ">=", "1700800000000");
        let snapshot = ReadOptions::new();
        let read_optimized = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true");
        for (sample, format, read, filters) in [
            (
                SampleTable::V9TxnsSimpleMeta,
                TableFormat::Cow,
                &snapshot,
                vec![txn_ts],
            ),
            (
                SampleTable::V9TxnsSimpleMeta,
                TableFormat::Cow,
                &snapshot,
                vec![txn_ts, ("region", "!=", "eu")],
            ),
            (
                SampleTable::V9TxnsSimpleMeta,
                TableFormat::MorAvro,
                &read_optimized,
                vec![txn_ts],
            ),
            (
                SampleTable::V9TxnsNonpartMeta,
                TableFormat::Cow,
                &snapshot,
                vec![("txn_ts", ">=", "1700650000000")],
            ),
        ] {
            let filters_desc = format!("{sample:?} {format:?} {filters:?}");
            let base_uri = sample.path_fresh(format);
            let recording = record_storage_requests(std::time::Duration::from_millis(50), false);
            let table = Table::new(&base_uri).await?;
            let options = read.clone().with_filters(filters.clone())?;
            let plan_start = std::time::Instant::now();
            let file_slices = table.get_file_slices(&options).await?;
            let plan: Vec<Request> = recording
                .log
                .requests()
                .into_iter()
                .filter(|r| r.start >= plan_start)
                .collect();
            drop(recording);

            let listings_of = |partition: &str| -> Vec<&Request> {
                let dir = format!(".hoodie/metadata/{partition}");
                plan.iter()
                    .filter(|r| r.kind == RequestKind::List && r.path.ends_with(&dir))
                    .collect()
            };
            let files_listings = listings_of("files");
            let column_stats_listings = listings_of("column_stats");
            assert_eq!(files_listings.len(), 1, "{filters_desc}: {plan:#?}");
            assert_eq!(column_stats_listings.len(), 1, "{filters_desc}: {plan:#?}");
            assert!(
                plan.iter().any(|r| r.kind == RequestKind::Get
                    && r.path.contains("/.hoodie/metadata/column_stats/")),
                "the plan must prune with column_stats: {filters_desc}: {plan:#?}"
            );
            let mdt_properties: Vec<&Request> = plan
                .iter()
                .filter(|r| {
                    r.path
                        .ends_with(".hoodie/metadata/.hoodie/hoodie.properties")
                })
                .collect();
            assert!(
                files_listings
                    .iter()
                    .chain(&column_stats_listings)
                    .all(|l| mdt_properties
                        .iter()
                        .any(|p| l.start < p.end && p.start < l.end)),
                "{filters_desc}: {plan:#?}"
            );

            let unfiltered = table.get_file_slices(read).await?;
            assert!(
                !file_slices.is_empty() && file_slices.len() < unfiltered.len(),
                "the filters must prune some files but not all: {filters_desc}"
            );
            let expected =
                plan_without_listings(&table, &from_str_tuples(filters.clone())?).await?;
            assert_eq!(
                slice_files(&file_slices),
                slice_files(&expected),
                "{filters_desc}"
            );
        }
        Ok(())
    }

    /// The base and log file names of `slices`, sorted, to compare two plans.
    fn plan_file_names(slices: &[FileSlice]) -> Vec<String> {
        let mut names: Vec<String> = slices
            .iter()
            .flat_map(|fs| {
                fs.base_file
                    .iter()
                    .map(|b| b.file_name())
                    .chain(fs.log_files.iter().map(|l| l.file_name()))
            })
            .collect();
        names.sort();
        names
    }

    /// A failed early `files` listing leaves the read to list the partition
    /// itself, and the plan is the one an unfailed listing gives.
    #[tokio::test]
    async fn a_plan_lists_files_again_when_the_early_listing_fails() -> Result<()> {
        use crate::storage::recording::{
            RequestKind, record_storage_requests_failing_first_list_of,
        };

        let base_uri = SampleTable::V9TxnsNonpartMeta.path_to_cow();
        let recording = record_storage_requests_failing_first_list_of(
            std::time::Duration::ZERO,
            ".hoodie/metadata/files",
        );
        let table = Table::new(&base_uri).await?;
        let file_slices = table.get_file_slices(&ReadOptions::new()).await?;
        let files_listings = recording
            .log
            .requests()
            .into_iter()
            .filter(|r| r.kind == RequestKind::List && r.path.ends_with(".hoodie/metadata/files"))
            .count();
        drop(recording);

        assert!(table.cached_metadata_table.initialized());
        assert_eq!(files_listings, 2, "the failed early listing and the read's");
        let expected = Table::new(&base_uri)
            .await?
            .get_file_slices(&ReadOptions::new())
            .await?;
        assert!(!expected.is_empty());
        assert_eq!(plan_file_names(&file_slices), plan_file_names(&expected));
        Ok(())
    }

    /// An early `files` listing that finds the partition empty, as one taken
    /// while the metadata table is rebuilt can, is listed again rather than read
    /// as an empty table.
    #[tokio::test]
    async fn an_empty_early_files_listing_is_listed_again() -> Result<()> {
        fn files_of(
            records: &HashMap<String, crate::metadata::table::records::FilesPartitionRecord>,
        ) -> Vec<String> {
            let mut files: Vec<String> = records
                .iter()
                .flat_map(|(key, record)| record.files.keys().map(move |f| format!("{key}/{f}")))
                .collect();
            files.sort();
            files
        }

        let table = Table::new(&SampleTable::V9TxnsNonpartMeta.path_to_cow()).await?;
        let mdt = table.metadata_table_now().await?;
        let valid_instants = table.valid_instant_timestamps(&mdt).await?;
        let partition_pruner = PartitionPruner::empty();
        let expected = mdt
            .fetch_files_partition_records(&partition_pruner, &valid_instants)
            .await?;
        let from_empty_listing = mdt
            .fetch_files_partition_records_listed(
                &partition_pruner,
                &valid_instants,
                Some(Vec::new()),
            )
            .await?;
        assert!(!files_of(&expected).is_empty());
        assert_eq!(files_of(&from_empty_listing), files_of(&expected));
        Ok(())
    }

    /// With the metadata table enabled but no partition declared, the metadata
    /// table does not open and the plan lists storage, so it does not list
    /// `files` ahead of a read that will not take the listing.
    #[tokio::test]
    async fn a_plan_without_declared_metadata_partitions_does_not_list_files() -> Result<()> {
        use crate::storage::recording::{RequestKind, record_storage_requests};

        let base_uri = SampleTable::V9TxnsNonpartMeta.path_to_cow_fresh();
        let properties_path = std::path::Path::new(&base_uri).join(".hoodie/hoodie.properties");
        let properties: String = std::fs::read_to_string(&properties_path)
            .unwrap()
            .lines()
            .filter(|line| !line.starts_with("hoodie.table.metadata.partitions"))
            .map(|line| format!("{line}\n"))
            .collect();
        std::fs::write(&properties_path, properties).unwrap();

        let recording = record_storage_requests(std::time::Duration::ZERO, false);
        let table = Table::new_with_options(
            &base_uri,
            [(HudiTableConfig::MetadataTableEnabled.as_ref(), "true")],
        )
        .await?;
        assert!(table.is_metadata_table_enabled());
        assert!(table.get_metadata_table_partitions().is_empty());
        let file_slices = table.get_file_slices(&ReadOptions::new()).await?;
        let files_listings = recording
            .log
            .requests()
            .into_iter()
            .filter(|r| r.kind == RequestKind::List && r.path.ends_with(".hoodie/metadata/files"))
            .count();
        drop(recording);

        assert!(!file_slices.is_empty());
        assert_eq!(files_listings, 0);
        Ok(())
    }

    /// A plan whose read cannot prune with `column_stats` does not list it: one
    /// filtered only on partition columns, `_hoodie_partition_path` under a
    /// timestamp-based key generator among them, or one over non-Parquet base
    /// files.
    #[tokio::test]
    async fn a_plan_that_cannot_prune_with_column_stats_does_not_list_it() -> Result<()> {
        use crate::storage::recording::{Request, RequestKind, record_storage_requests};

        for (sample, filter) in [
            (SampleTable::V9TxnsSimpleMeta, ("region", "!=", "eu")),
            (
                SampleTable::V9TimebasedkeygenNonhivestyle,
                (MetaField::PartitionPath.as_ref(), "!=", "x"),
            ),
            (SampleTable::V9LanceTxnsSimple, ("txn_ts", ">=", "0")),
        ] {
            let recording = record_storage_requests(std::time::Duration::from_millis(50), false);
            // Keep the fresh extraction alive for this iteration; a bare
            // temporary would delete its directory before the table is planned.
            let fresh = sample.path_to_cow_fresh();
            let table = Table::new(fresh.as_str()).await?;
            let options = ReadOptions::new().with_filters([filter])?;
            let plan_start = std::time::Instant::now();
            let file_slices = table.get_file_slices(&options).await?;
            let plan: Vec<Request> = recording
                .log
                .requests()
                .into_iter()
                .filter(|r| r.start >= plan_start)
                .collect();
            drop(recording);

            assert!(!file_slices.is_empty(), "{sample:?}");
            assert!(
                plan.iter()
                    .any(|r| r.kind == RequestKind::List
                        && r.path.ends_with(".hoodie/metadata/files")),
                "the plan must list through the metadata table: {sample:?}: {plan:#?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|r| r.path.contains(".hoodie/metadata/column_stats")),
                "{sample:?}: {plan:#?}"
            );
        }
        Ok(())
    }

    /// A table whose schema history the reader refuses stops planning once the
    /// refusal is known, rather than finishing the plan it would discard.
    #[tokio::test]
    async fn a_refused_schema_history_drops_the_plan_in_flight() -> Result<()> {
        use crate::storage::recording::{Request, record_storage_requests};

        let base_uri = SampleTable::V6SchemaOnReadRename.path_to_cow_fresh();
        let recording = record_storage_requests(std::time::Duration::from_millis(50), false);
        let table = Table::new(&base_uri).await?;
        let plan_start = std::time::Instant::now();
        let err = table
            .get_file_slices(&ReadOptions::new())
            .await
            .unwrap_err();
        // Only reads that complete are recorded; the dropped ones are not.
        let plan: Vec<Request> = recording
            .log
            .requests()
            .into_iter()
            .filter(|r| r.start >= plan_start)
            .collect();
        drop(recording);

        assert!(matches!(err, CoreError::Unsupported(_)), "{err}");
        // The history check's own two rounds: list `.hoodie/.schema`, then read
        // the latest schema commit. Finishing the plan takes four more.
        assert_eq!(sequential_rounds(&plan), 2, "{plan:#?}");
        Ok(())
    }

    /// A plan that fails on its filters returns once the schema is read, rather
    /// than after the metadata table opens alongside it.
    #[tokio::test]
    async fn a_plan_with_an_invalid_filter_fails_without_waiting_for_the_metadata_table()
    -> Result<()> {
        use crate::storage::recording::{Request, record_storage_requests};

        let base_uri = SampleTable::V9TxnsNonpartMeta.path_to_cow_fresh();
        let recording = record_storage_requests(std::time::Duration::from_millis(50), false);
        let table = Table::new(&base_uri).await?;
        let options = ReadOptions::new().with_filters([("no_such_field", "=", "1")])?;
        let plan_start = std::time::Instant::now();
        let err = table.get_file_slices(&options).await.unwrap_err();
        // Only reads that complete are recorded; the dropped ones are not.
        let plan: Vec<Request> = recording
            .log
            .requests()
            .into_iter()
            .filter(|r| r.start >= plan_start)
            .collect();
        drop(recording);

        assert!(err.to_string().contains("no_such_field"), "{err}");
        let rounds = sequential_rounds(&plan);
        assert_eq!(rounds, 1, "{plan:#?}");
        Ok(())
    }

    /// A plan that prunes with the metadata table's `column_stats` reads that
    /// partition without waiting for the `files` partition, since only looking
    /// the files up in it needs the files.
    #[tokio::test]
    async fn a_pruning_plan_reads_column_stats_with_the_files_partition() -> Result<()> {
        use crate::storage::recording::{Request, RequestKind, record_storage_requests};

        let base_uri = SampleTable::V9TxnsSimpleMeta.path_to_cow_fresh();
        let recording = record_storage_requests(std::time::Duration::from_millis(50), false);
        let table = Table::new(&base_uri).await?;
        let options = ReadOptions::new().with_filters([("txn_ts", ">=", "1700800000000")])?;
        let plan_start = std::time::Instant::now();
        let file_slices = table.get_file_slices(&options).await?;
        let plan: Vec<Request> = recording
            .log
            .requests()
            .into_iter()
            .filter(|r| r.start >= plan_start)
            .collect();
        drop(recording);

        let unfiltered = table.get_file_slices(&ReadOptions::new()).await?;
        assert!(
            !file_slices.is_empty() && file_slices.len() < unfiltered.len(),
            "the filter must prune some files but not all"
        );
        let reads = |dir: &str| -> Vec<&Request> {
            plan.iter()
                .filter(|r| r.kind == RequestKind::Get && r.path.contains(dir))
                .collect()
        };
        let files = reads("/.hoodie/metadata/files/");
        let column_stats = reads("/.hoodie/metadata/column_stats/");
        assert!(!files.is_empty() && !column_stats.is_empty(), "{plan:#?}");
        // The column_stats read does not wait for the files read: it starts
        // before any files read finishes. Its bases are read one at a time, so
        // a later base can start after a files read ends.
        let first_start = |reads: &[&Request]| reads.iter().map(|r| r.start).min();
        let first_end = |reads: &[&Request]| reads.iter().map(|r| r.end).min();
        assert!(first_start(&column_stats) < first_end(&files), "{plan:#?}");
        // The stats read pruned the plan: no data file footer was read for it.
        // Only the row-estimate sample reads one file's footer.
        let data_files_read: HashSet<&str> = plan
            .iter()
            .filter(|r| {
                r.kind == RequestKind::Get
                    && !r.path.contains("/.hoodie/")
                    && r.path.ends_with(".parquet")
            })
            .map(|r| r.path.as_str())
            .collect();
        assert!(
            unfiltered.len() > 2 && data_files_read.len() <= 1,
            "{data_files_read:?}: {plan:#?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn the_stats_read_is_dropped_when_no_file_is_kept() -> Result<()> {
        use futures::FutureExt;
        use futures::future::{pending, ready};

        let record = |name: &str| HashMap::from([(name.to_string(), 0u8)]);
        // Nothing kept: the stats read is not awaited.
        let (files, stats) = files_with_stats(
            ready(Ok(HashMap::<String, u8>::new())),
            pending::<Result<Option<u8>>>(),
        )
        .now_or_never()
        .expect("the stats read must not be awaited")?;
        assert!(files.is_empty() && stats.is_none());
        // Files kept: the stats read is awaited, whichever finishes first.
        let (files, stats) = files_with_stats(ready(Ok(record("p"))), ready(Ok(Some(1u8)))).await?;
        assert_eq!((files.len(), stats), (1, Some(1)));
        let slow_files = async {
            tokio::task::yield_now().await;
            Ok(record("p"))
        };
        let (_, stats) = files_with_stats(slow_files, ready(Ok(Some(2u8)))).await?;
        assert_eq!(stats, Some(2));
        // A failed files read fails without waiting on the stats read.
        let failed = files_with_stats(
            ready(Err::<HashMap<String, u8>, _>(CoreError::MetadataTable(
                "boom".into(),
            ))),
            pending::<Result<Option<u8>>>(),
        )
        .now_or_never()
        .expect("the stats read must not be awaited");
        assert!(failed.is_err());
        Ok(())
    }

    /// A read filtered on a record key fences its record index lookup with the
    /// plan's snapshot valid-instant set: after the plan, the lookup lists the
    /// `record_index` partition and the metadata timeline its bases are fenced
    /// by, and no data timeline. The read returns the key's row.
    #[tokio::test]
    async fn a_key_read_looks_up_the_record_index_without_listing_the_data_timeline() -> Result<()>
    {
        use crate::storage::recording::{RequestKind, record_storage_requests};
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        let recording = record_storage_requests(std::time::Duration::from_millis(1), false);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut table = Table::create(path)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_option("hoodie.parquet.small.file.limit", "0")
            .create()
            .await?;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        for group in 0..3 {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(
                        (0..10)
                            .map(|i| format!("k{:02}", group + 3 * i))
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(Int64Array::from_iter_values(0..10)),
                ],
            )
            .unwrap();
            table.append([batch]).await?;
        }

        let handle = Table::new(path).await?;
        let start = std::time::Instant::now();
        let batches = handle
            .read(&ReadOptions::new().with_filters([("id", "=", "k04")])?)
            .await?;
        let ids: Vec<String> = batches
            .iter()
            .flat_map(|b| {
                b.column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .iter()
                    .map(|v| v.unwrap().to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(ids, ["k04"]);

        let lists: Vec<_> = recording
            .log
            .requests()
            .into_iter()
            .filter(|r| r.kind == RequestKind::List && r.start >= start)
            .collect();
        let lookup_start = lists
            .iter()
            .filter(|r| r.path.ends_with(".hoodie/metadata/record_index"))
            .map(|r| r.start)
            .min()
            .expect("the read looks up the record index");
        let lookup_lists: Vec<&str> = lists
            .iter()
            .filter(|r| r.start >= lookup_start)
            .map(|r| r.path.as_str())
            .collect();
        assert_eq!(lookup_lists.len(), 2, "{lookup_lists:?}");
        assert!(
            lookup_lists.iter().all(|p| !p.ends_with(".hoodie/timeline")
                || p.ends_with(".hoodie/metadata/.hoodie/timeline")),
            "{lookup_lists:?}"
        );
        Ok(())
    }

    /// Without the `lance` feature a snapshot read of a Lance table fails naming
    /// the feature, rather than returning only the slices it could read.
    #[cfg(not(feature = "lance"))]
    #[tokio::test]
    async fn lance_table_snapshot_reads_fail_without_the_lance_feature() -> Result<()> {
        use futures::StreamExt;
        use hudi_test::TableFormat;

        let refused = |err: &CoreError| {
            err.to_string().contains("Unsupported base file format: lance (hudi-core was built without its `lance` feature")
        };
        for (sample, format) in [
            (SampleTable::V9LanceNonpartitioned, TableFormat::Cow),
            (SampleTable::V9LanceNonhivestyle, TableFormat::MorAvro),
        ] {
            // Without the format config each slice's reader resolves from its
            // extension, so a slice the table layer skipped would read as success.
            for strip_format in [false, true] {
                let path = sample.path_fresh(format);
                if strip_format {
                    let props = PathBuf::from(&path).join(".hoodie/hoodie.properties");
                    let text = std::fs::read_to_string(&props).unwrap();
                    assert!(text.contains("hoodie.table.base.file.format=LANCE"));
                    let kept: Vec<&str> = text
                        .lines()
                        .filter(|line| !line.starts_with("hoodie.table.base.file.format="))
                        .collect();
                    std::fs::write(&props, kept.join("\n")).unwrap();
                }
                let table = Table::new(&path).await?;
                let err = table
                    .read(&ReadOptions::new())
                    .await
                    .expect_err("read must not skip an unreadable Lance slice");
                assert!(refused(&err), "{path} strip={strip_format}: read: {err}");

                let streamed = match table.read_stream(&ReadOptions::new()).await {
                    Ok(stream) => stream.collect::<Vec<_>>().await,
                    Err(err) => vec![Err(err)],
                };
                assert!(
                    streamed
                        .iter()
                        .any(|item| item.as_ref().is_err_and(&refused)),
                    "{path} strip={strip_format}: read_stream must fail on an unreadable \
                     Lance slice, got {} items",
                    streamed.len()
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_incremental_read_v6_hollow_commit_fail_and_block() -> Result<()> {
        let path = SampleTable::V6Nonpartitioned.path_to_cow_fresh();
        let baseline = Table::new(&path).await?;
        assert!(
            !baseline.timeline.is_layout_two(),
            "fixture must use timeline layout v1"
        );
        let commits = &baseline.timeline.completed_commits;
        assert!(
            commits.len() >= 2,
            "fixture must have at least two completed commits"
        );
        let c0 = commits[0].requested_time.clone();
        let c1 = commits[1].requested_time.clone();

        // Baseline rows from only the first commit vs full incremental window.
        let first_only_rows: usize = baseline
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_end_timestamp(&c0),
            )
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        let full_rows: usize = baseline
            .read(&ReadOptions::new().with_query_type(QueryType::Incremental))
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert!(first_only_rows > 0 && full_rows > first_only_rows);

        // Insert a non-latest inflight commit strictly between c0 and c1.
        let hollow_ts = instant_time_minus_one(&c1);
        assert!(hollow_ts.as_str() > c0.as_str() && hollow_ts.as_str() < c1.as_str());
        std::fs::write(
            PathBuf::from(&path)
                .join(".hoodie")
                .join(format!("{hollow_ts}.commit.inflight")),
            b"",
        )
        .unwrap();

        let table = Table::new(&path).await?;

        // Default policy (FAIL) must fail rather than reading past the hollow commit.
        let err = table
            .read(&ReadOptions::new().with_query_type(QueryType::Incremental))
            .await
            .expect_err("default FAIL policy must reject non-latest inflight commit");
        assert!(
            matches!(err, CoreError::Timeline(_))
                && err.to_string().contains(&hollow_ts)
                && err
                    .to_string()
                    .contains("hoodie.read.timeline.holes.resolution.policy"),
            "unexpected error: {err}"
        );

        // BLOCK must return only commits strictly before the hollow commit.
        let blocked_rows: usize = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_hudi_option("hoodie.read.timeline.holes.resolution.policy", "BLOCK"),
            )
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(blocked_rows, first_only_rows);

        // BLOCK with start at c0 leaves no commits strictly before the hollow commit.
        let after_c0_opts = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp(&c0)
            .with_hudi_option(
                HudiReadConfig::TimelineHolesResolutionPolicy.as_ref(),
                "BLOCK",
            );
        assert!(table.read(&after_c0_opts).await?.is_empty());
        assert!(table.get_file_slices(&after_c0_opts).await?.is_empty());
        {
            use futures::TryStreamExt;
            let streamed: Vec<_> = table
                .get_file_slices_stream(&after_c0_opts)
                .await?
                .try_collect()
                .await?;
            assert!(streamed.is_empty());
        }

        // Table-level BLOCK succeeds, and per-read FAIL overrides it.
        let block_table = TableBuilder::from_base_uri(&path)
            .with_hudi_option(
                HudiReadConfig::TimelineHolesResolutionPolicy.as_ref(),
                "BLOCK",
            )
            .build()
            .await?;
        let table_level_rows: usize = block_table
            .read(&ReadOptions::new().with_query_type(QueryType::Incremental))
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(table_level_rows, first_only_rows);

        let override_err = block_table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_hudi_option(
                        HudiReadConfig::TimelineHolesResolutionPolicy.as_ref(),
                        "FAIL",
                    ),
            )
            .await
            .expect_err("per-read FAIL must override table-level BLOCK");
        assert!(matches!(override_err, CoreError::Timeline(_)));

        // Invalid policy fails with Config error (per-read and table-level).
        let invalid_err = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_hudi_option(
                        HudiReadConfig::TimelineHolesResolutionPolicy.as_ref(),
                        "USE_TRANSITION_TIME",
                    ),
            )
            .await
            .expect_err("unsupported policy must error");
        assert!(matches!(invalid_err, CoreError::Config(_)));

        let invalid_table = TableBuilder::from_base_uri(&path)
            .with_hudi_option(
                HudiReadConfig::TimelineHolesResolutionPolicy.as_ref(),
                "BOGUS",
            )
            .build()
            .await?;
        let invalid_table_err = invalid_table
            .read(&ReadOptions::new().with_query_type(QueryType::Incremental))
            .await
            .expect_err("invalid table-level policy must error");
        assert!(matches!(invalid_table_err, CoreError::Config(_)));

        Ok(())
    }

    #[tokio::test]
    async fn test_incremental_read_v6_hollow_commit_before_first_completed_and_latest_inflight()
    -> Result<()> {
        // 1. Latest inflight commit (after all completed commits) is NOT a hole.
        let latest_path = SampleTable::V6Nonpartitioned.path_to_cow_fresh();
        let baseline = Table::new(&latest_path).await?;
        let full_rows: usize = baseline
            .read(&ReadOptions::new().with_query_type(QueryType::Incremental))
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert!(full_rows > 0);
        std::fs::write(
            PathBuf::from(&latest_path)
                .join(".hoodie")
                .join("20990101000000000.commit.inflight"),
            b"",
        )
        .unwrap();
        let latest_table = Table::new(&latest_path).await?;
        let rows: usize = latest_table
            .read(&ReadOptions::new().with_query_type(QueryType::Incremental))
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, full_rows);

        // 2. Non-latest pending compaction is NOT a commit hole.
        let compaction_path = SampleTable::V6Nonpartitioned.path_to_cow_fresh();
        let c1 = baseline.timeline.completed_commits[1]
            .requested_time
            .clone();
        let compaction_ts = instant_time_minus_one(&c1);
        std::fs::write(
            PathBuf::from(&compaction_path)
                .join(".hoodie")
                .join(format!("{compaction_ts}.compaction.inflight")),
            b"",
        )
        .unwrap();
        let compaction_table = Table::new(&compaction_path).await?;
        let compaction_rows: usize = compaction_table
            .read(&ReadOptions::new().with_query_type(QueryType::Incremental))
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(compaction_rows, full_rows);

        // 3. Pending requested commit before the very first completed commit:
        //    FAIL errors and BLOCK returns empty rows and empty file slices.
        let earliest_path = SampleTable::V6Nonpartitioned.path_to_cow_fresh();
        let c0 = baseline.timeline.completed_commits[0]
            .requested_time
            .clone();
        let before_c0 = instant_time_minus_one(&c0);
        std::fs::write(
            PathBuf::from(&earliest_path)
                .join(".hoodie")
                .join(format!("{before_c0}.commit.requested")),
            b"",
        )
        .unwrap();
        let earliest_table = Table::new(&earliest_path).await?;
        assert!(matches!(
            earliest_table
                .read(&ReadOptions::new().with_query_type(QueryType::Incremental))
                .await
                .unwrap_err(),
            CoreError::Timeline(_)
        ));
        let block_opts = ReadOptions::new()
            .with_query_type(QueryType::Incremental)
            .with_hudi_option(
                HudiReadConfig::TimelineHolesResolutionPolicy.as_ref(),
                "BLOCK",
            );
        assert!(earliest_table.read(&block_opts).await?.is_empty());
        assert!(
            earliest_table
                .get_file_slices(&block_opts)
                .await?
                .is_empty()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_incremental_read_layout_v2_ignores_hollow_commit_policy() -> Result<()> {
        let path = SampleTable::V9TxnsNonpartMeta.path_to_cow_fresh();
        let baseline = Table::new(&path).await?;
        assert!(
            baseline.timeline.is_layout_two(),
            "fixture must use timeline layout v2"
        );
        let commits = &baseline.timeline.completed_commits;
        assert!(commits.len() >= 2);
        let c1 = commits[1].requested_time.clone();
        let full_rows: usize = baseline
            .read(&ReadOptions::new().with_query_type(QueryType::Incremental))
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert!(full_rows > 0);

        // Place a non-latest inflight commit in `.hoodie/timeline/` (layout v2).
        let inflight_ts = instant_time_minus_one(&c1);
        std::fs::write(
            PathBuf::from(&path)
                .join(".hoodie")
                .join("timeline")
                .join(format!("{inflight_ts}.commit.inflight")),
            b"",
        )
        .unwrap();

        let table = Table::new(&path).await?;
        // Default FAIL and explicit BLOCK are both no-ops on layout v2.
        for policy in [None, Some("FAIL"), Some("BLOCK")] {
            let mut opts = ReadOptions::new().with_query_type(QueryType::Incremental);
            if let Some(p) = policy {
                opts = opts
                    .with_hudi_option(HudiReadConfig::TimelineHolesResolutionPolicy.as_ref(), p);
            }
            let rows: usize = table
                .read(&opts)
                .await?
                .iter()
                .map(RecordBatch::num_rows)
                .sum();
            assert_eq!(rows, full_rows, "policy={policy:?}");
        }

        // Invalid policy value still fails fast on layout v2.
        let err = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_hudi_option(
                        HudiReadConfig::TimelineHolesResolutionPolicy.as_ref(),
                        "BOGUS",
                    ),
            )
            .await
            .expect_err("invalid policy must still error on layout v2");
        assert!(matches!(err, CoreError::Config(_)));

        Ok(())
    }
}
