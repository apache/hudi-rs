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

//! [Apache DataFusion](https://datafusion.apache.org) integration for Apache Hudi tables.
//!
//! [`HudiDataSource`] is a DataFusion `TableProvider` to register with a `SessionContext`;
//! [`HudiTableFactory`] serves `CREATE EXTERNAL TABLE ... STORED AS HUDI`. Both read through
//! `hudi-core` and accept the same table options, and both run `INSERT INTO` and
//! `INSERT OVERWRITE` (see [`HudiDataSource`]).
//!
//! The declared schema leads with the `_hoodie_*` meta fields only when the table populates them
//! (`hoodie.populate.meta.fields`), which is when a `hudi-core` read returns them.
//!
//! Top-level string and binary columns are declared as `Utf8View` and `BinaryView`, following
//! [`SCHEMA_FORCE_VIEW_TYPES`] (on by default, as in DataFusion). Setting it to `false` keeps the
//! table's own string and binary types, which code that downcasts to `StringArray` or compares
//! against the `hudi-core` table schema needs. A table created through
//! [`HudiTableFactory`] takes it from the session or the `OPTIONS` clause; a provider built
//! directly takes it only as an option to [`HudiDataSource::new_with_options`], since it cannot
//! see the session it is registered with.
//!
//! Applications usually reach this crate through the [`hudi`](https://docs.rs/hudi) crate's
//! `datafusion` feature. The [Python and Rust quick start guide][quick start guide] shows
//! DataFusion queries on a hudi-rs table, and the [`hudi`](https://docs.rs/hudi) crate docs list
//! every resource (API references, quick starts, examples, specs).
//!
//! [quick start guide]: https://hudi.apache.org/docs/python-rust-quick-start-guide

#![warn(missing_docs)]
// The INSERT sink awaits a table write inside a `Send` future, and proving
// that write future `Send` nests deeper than the default limit allows.
#![recursion_limit = "256"]

mod footer_cache;
pub(crate) mod hudi_exec;
mod sink;
pub(crate) mod util;
pub mod variant;

use std::collections::{HashMap, VecDeque};
use std::error::Error;
use std::fmt::Debug;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::{DataType, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProviderFactory};
use datafusion::datasource::TableProvider;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::FileGroup;
use datafusion::datasource::physical_plan::FileScanConfigBuilder;
use datafusion::datasource::physical_plan::parquet::source::ParquetSource;
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::logical_expr::Operator;
use datafusion::object_store::ObjectMeta;
use datafusion::object_store::path::Path;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::DataFusionError::Execution;
use datafusion_common::config::TableParquetOptions;
use datafusion_common::stats::Precision;
use datafusion_common::{ColumnStatistics, DataFusionError, ScalarValue, Statistics};
use datafusion_expr::dml::InsertOp;
use datafusion_expr::utils::split_conjunction;
use datafusion_expr::{CreateExternalTable, Expr, TableProviderFilterPushDown, TableType};
use log::warn;

use crate::footer_cache::FooterCachingReaderFactory;
use crate::hudi_exec::HudiScanExec;
use crate::util::expr::{exprs_to_filters, literal_survives_text};
use hudi_core::config::read::HudiReadConfig::{
    FileSliceReadConcurrency, InputPartitions, UseReadOptimizedMode,
};
use hudi_core::config::table::{BaseFileFormatValue, HudiTableConfig};
use hudi_core::config::util::empty_options;
use hudi_core::config::{ConfigParser, HudiConfigs};
use hudi_core::expr::variant::VariantScan;
use hudi_core::file_group::file_slice::FileSlice;
use hudi_core::statistics::BaseFileColumnStats;
use hudi_core::storage::util::{get_scheme_authority, join_url_segments};
use hudi_core::table::{ReadOptions, Table as HudiTable};

/// DataFusion's switch for reading strings and binaries as view types. The
/// table factory forwards it from the session; otherwise it comes from the
/// options the provider is built with, defaulting to on as in DataFusion.
pub const SCHEMA_FORCE_VIEW_TYPES: &str = "datafusion.execution.parquet.schema_force_view_types";

/// The view type a string or binary storage type is read as, or `None` for
/// every other type.
pub(crate) fn view_type(data_type: &DataType) -> Option<DataType> {
    match data_type {
        DataType::Utf8 | DataType::LargeUtf8 => Some(DataType::Utf8View),
        DataType::Binary | DataType::LargeBinary => Some(DataType::BinaryView),
        _ => None,
    }
}

/// The schema with every top-level string and binary column as its view type,
/// which is what [`SCHEMA_FORCE_VIEW_TYPES`] does to an inferred parquet schema.
fn schema_with_view_types(schema: &Schema) -> Schema {
    let fields: Vec<arrow_schema::FieldRef> = schema
        .fields()
        .iter()
        .map(|field| match view_type(field.data_type()) {
            Some(view) => Arc::new(field.as_ref().clone().with_data_type(view)),
            None => field.clone(),
        })
        .collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

fn default_file_slice_read_concurrency() -> usize {
    match FileSliceReadConcurrency.default_value() {
        Some(value) => value.into(),
        None => unreachable!("FileSliceReadConcurrency has a default value defined in hudi-core"),
    }
}

fn slices_per_partition(num_slices: usize, input_partitions: usize) -> usize {
    num_slices.div_ceil(input_partitions.max(1)).max(1)
}

pub(crate) fn inexact_usize_from_u64(value: u64) -> Precision<usize> {
    match usize::try_from(value) {
        Ok(value) => Precision::Inexact(value),
        Err(_) => Precision::Absent,
    }
}

/// A base file's statistics for the parquet scan from the metadata table's
/// `column_stats` records of the file, or `None` when no record gives its row
/// count.
///
/// Every value is inexact: the records are written beside the file, not read
/// from it, and their bounds can be loose (see
/// [`HudiTable::base_file_column_stats`]). DataFusion prunes a file on its
/// statistics only when the bounds are exact, so these inform planning, such
/// as filter selectivity, join order and the order files are read in, and never
/// decide which rows a query returns.
fn base_file_statistics(
    schema: &Schema,
    columns: &HashMap<String, BaseFileColumnStats>,
) -> Option<Statistics> {
    // A top-level column holds one value per row.
    let num_rows = schema
        .fields()
        .iter()
        .find_map(|field| columns.get(field.name()))
        .and_then(|stats| usize::try_from(stats.value_count).ok())?;
    let column_statistics = schema
        .fields()
        .iter()
        .map(|field| {
            let fixed_size = field
                .data_type()
                .primitive_width()
                .map(|width| Precision::Inexact(width.saturating_mul(num_rows)));
            let Some(stats) = columns.get(field.name()) else {
                return ColumnStatistics {
                    byte_size: fixed_size.unwrap_or(Precision::Absent),
                    ..ColumnStatistics::new_unknown()
                };
            };
            let bound = |value: &Option<ArrayRef>| {
                value
                    .as_ref()
                    .and_then(|value| ScalarValue::try_from_array(value, 0).ok())
                    .and_then(|value| value.cast_to(field.data_type()).ok())
                    .map_or(Precision::Absent, Precision::Inexact)
            };
            ColumnStatistics {
                null_count: inexact_usize_from_u64(stats.null_count),
                min_value: bound(&stats.min_value),
                max_value: bound(&stats.max_value),
                byte_size: fixed_size
                    .unwrap_or_else(|| inexact_usize_from_u64(stats.total_uncompressed_size)),
                ..ColumnStatistics::new_unknown()
            }
        })
        .collect();
    Some(Statistics {
        num_rows: Precision::Inexact(num_rows),
        // A size over every column cannot be narrowed to a scan's projection,
        // which DataFusion sizes from the row count and the column sizes.
        total_byte_size: Precision::Absent,
        column_statistics,
    })
}

pub(crate) fn external_error<E>(context: impl Into<String>, error: E) -> DataFusionError
where
    E: Error + Send + Sync + 'static,
{
    DataFusionError::External(Box::new(error)).context(context)
}

fn filter_field_matches_partition_column(filter_field: &str, partition_column: &str) -> bool {
    filter_field == partition_column
        || filter_field
            .rsplit_once('.')
            .is_some_and(|(_, name)| name == partition_column)
}

/// A DataFusion table provider for Apache Hudi tables.
///
/// The provider reads the table as of its creation or of its latest `INSERT INTO` or
/// `INSERT OVERWRITE`, including its schema and statistics; create a new provider to see commits
/// made by other writers. A write that may have committed without reloading the table, because
/// the reload failed or the write failed or was cancelled after it started, marks the provider
/// stale: its next scan reloads the table first, and fails if the reload does. Until then the
/// schema and statistics are the ones loaded before the write.
///
/// `INSERT INTO` writes its rows into new file groups with
/// [`Table::append`](hudi_core::table::Table::append), with no index lookup or deduplication, and
/// `INSERT OVERWRITE` replaces every row of the table with
/// [`Table::overwrite`](hudi_core::table::Table::overwrite), each as one commit. A write holds its
/// whole input in memory, charged to the session's memory pool, so an input larger than the
/// pool's limit fails with `ResourcesExhausted` before anything is committed. Writes through
/// every provider for one table in this process run one at a time; writers in other processes
/// are not yet coordinated. DataFusion matches an `INSERT` without a column list against every
/// column of the provider's schema, the `_hoodie_*` meta columns included, so name the data
/// columns (`INSERT INTO t (id, city) VALUES ...`); the writer assigns the meta columns.
///
/// Copy-on-write and read-optimized scans of parquet base files whose sizes are known go through
/// DataFusion's parquet source, so the session's `datafusion.execution.parquet.*` options apply as they do to a plain
/// parquet table. In particular, filters are evaluated during decoding (late materialization)
/// only when `datafusion.execution.parquet.pushdown_filters` is set.
///
/// Those scans take their statistics from the metadata table's `column_stats` partition when the
/// table maintains it and `datafusion.execution.collect_statistics` is set, and report them as
/// inexact. Without either, a scan reports an estimated row count and size only.
///
/// # Examples
///
/// ```rust,no_run
/// use std::sync::Arc;
///
/// use datafusion::error::Result;
/// use datafusion::prelude::{DataFrame, SessionContext};
/// use hudi_datafusion::HudiDataSource;
///
/// #[tokio::main]
/// async fn main() -> Result<()> {
///     // Initialize a new DataFusion session context
///     let ctx = SessionContext::new();
///
///     // Create a new HudiDataSource with specific read options
///     let hudi = HudiDataSource::new_with_options(
///         "/tmp/trips_table",
///         [("hoodie.read.input.partitions", "5")]).await?;
///
///     // Register the Hudi table with the session context
///     ctx.register_table("trips_table", Arc::new(hudi))?;
///     let df: DataFrame = ctx.sql("SELECT * from trips_table where city = 'san_francisco'").await?;
///     df.show().await?;
///     Ok(())
/// }
/// ```
#[derive(Clone)]
pub struct HudiDataSource {
    /// The snapshot scans read, replaced after each write through this
    /// provider. Clones share it, so each clone sees the same commits.
    snapshot: Arc<std::sync::RwLock<Arc<TableSnapshot>>>,
    /// Set when a write may have committed without reloading the table: its
    /// reload failed, or it failed or was cancelled after its verb started.
    /// The next scan reloads the table first.
    stale: Arc<std::sync::atomic::AtomicBool>,
    options: HashMap<String, String>,
}

/// The table as of one point on its timeline, with what scans cache for it.
#[derive(Clone)]
struct TableSnapshot {
    table: Arc<HudiTable>,
    /// Cached table schema for synchronous access in `TableProvider::schema()`, with meta fields
    /// when the table populates them.
    /// It is the schema as of this snapshot; a later commit shows only in a
    /// later snapshot.
    schema: SchemaRef,
    /// Cached partition schema for determining partition columns.
    /// This is cached at construction since partition schema rarely changes
    /// and is needed synchronously in `supports_filters_pushdown`.
    partition_schema: Schema,
    /// Cached table-level statistics for join ordering and broadcast decisions.
    ///
    /// Consumed in two places:
    /// 1. `TableProvider::statistics()` - returned to the optimizer (note:
    ///    DataFusion's main planner does not currently consult this method;
    ///    see the trait docs).
    /// 2. `scan_parquet` - passed to `FileScanConfigBuilder::with_statistics(...)`,
    ///    which IS consumed by the optimizer for join planning on the
    ///    Parquet/COW fast path.
    ///
    /// The `HudiScanExec` path (Lance and MOR snapshot) derives statistics
    /// per-execution from `FileSlice` metadata via `aggregate_partitions`
    /// rather than reusing this table-level cache, since per-partition stats
    /// are more useful for that path.
    cached_stats: Option<Statistics>,
    /// Number of input partitions for scan planning, extracted from read options.
    input_partitions: usize,
    /// Read-optimized mode requested when constructing the provider.
    read_optimized_mode: bool,
    /// Maximum number of file-slice streams polled concurrently within a scan partition.
    file_slice_read_concurrency: usize,
    /// Explicit base file format from table config, if present.
    base_file_format: Option<BaseFileFormatValue>,
    /// Resolved file slices per pushdown filter set.
    ///
    /// Resolving file slices walks the table's file-system view and metadata
    /// table on every `scan()`, a fixed planning cost repeated per query on
    /// object storage. A snapshot is fixed on the timeline (see `schema`), so
    /// identical scans resolve identical slices and reuse is sound. Clones
    /// share the cache, like the snapshot they share.
    ///
    /// Every distinct pushed-down literal set is its own entry, so the cache
    /// holds at most [`FILE_SLICE_CACHE_CAPACITY`] entries and drops the
    /// oldest beyond that. An unfiltered scan's entry is the table's full
    /// listing, so a long-lived provider can hold that many full listings.
    file_slice_cache: Arc<tokio::sync::Mutex<FileSliceCache>>,
    /// Statistics of base files for the parquet scan, read from the metadata
    /// table's `column_stats` partition. See [`BaseFileStatisticsCache`].
    base_file_statistics: Arc<tokio::sync::Mutex<BaseFileStatisticsCache>>,
}

/// Pushdown filter triples, the one per-scan input that determines which file
/// slices a scan resolves.
type FileSliceCacheKey = Vec<(String, String, String)>;

const FILE_SLICE_CACHE_CAPACITY: usize = 16;

#[derive(Default)]
struct FileSliceCache {
    entries: HashMap<FileSliceCacheKey, Arc<Vec<FileSlice>>>,
    insertion_order: VecDeque<FileSliceCacheKey>,
}

impl FileSliceCache {
    fn insert(&mut self, key: FileSliceCacheKey, slices: Arc<Vec<FileSlice>>) {
        // Concurrent scans with the same filters can both miss and resolve;
        // the first to finish keeps its entry.
        if self.entries.contains_key(&key) {
            return;
        }
        if self.entries.len() >= FILE_SLICE_CACHE_CAPACITY
            && let Some(oldest) = self.insertion_order.pop_front()
        {
            self.entries.remove(&oldest);
        }
        self.insertion_order.push_back(key.clone());
        self.entries.insert(key, slices);
    }
}

/// Parquet scan statistics of base files, keyed by the base file's path
/// relative to the table.
///
/// Kept per file rather than per resolved slice set, so a scan with a new
/// pushdown filter set reads the metadata table only for base files no
/// earlier scan has seen. Each snapshot has its own cache, so a base file's
/// statistics never change and the cache holds at most one entry per base
/// file of the snapshot. A failed read is not cached: the next scan retries.
struct BaseFileStatisticsCache {
    /// Whether the provider's snapshot is configured to supply Parquet statistics.
    configured: bool,
    /// Once a scan finds statistics unavailable for this snapshot, skip later lookups.
    unavailable: bool,
    /// `None` for a base file the metadata table gives no row count for.
    files: HashMap<String, Option<Arc<Statistics>>>,
}

impl std::fmt::Debug for HudiDataSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.snapshot().fmt(f)
    }
}

impl std::fmt::Debug for TableSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HudiDataSource")
            .field("table", &self.table)
            .field(
                "partition_columns",
                &self
                    .partition_schema
                    .fields()
                    .iter()
                    .map(|field| field.name())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

impl HudiDataSource {
    /// Creates a provider for the table at `base_uri` with default options.
    pub async fn new(base_uri: &str) -> Result<Self> {
        Self::new_with_options(base_uri, empty_options()).await
    }

    /// Creates a provider for the table at `base_uri` with options, which are passed on to
    /// [`Table::new_with_options`](hudi_core::table::Table::new_with_options).
    ///
    /// The provider also reads `hoodie.read.input.partitions` (default `0`, which defers to
    /// DataFusion's `target_partitions`), `hoodie.read.use.read_optimized.mode`,
    /// `hoodie.read.file.slice.read.concurrency`, and [`SCHEMA_FORCE_VIEW_TYPES`] (default
    /// `true`) from these options.
    ///
    /// # Errors
    ///
    /// Fails when one of those options has an invalid value, the table cannot be opened, or the
    /// table's base file format is HFile.
    pub async fn new_with_options<I, K, V>(base_uri: &str, options: I) -> Result<Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let options: Vec<(String, String)> = options
            .into_iter()
            .map(|(k, v)| (k.as_ref().to_string(), v.into()))
            .collect();
        let snapshot = TableSnapshot::new_with_options(base_uri, options.iter().cloned()).await?;
        Ok(Self {
            snapshot: Arc::new(std::sync::RwLock::new(Arc::new(snapshot))),
            stale: Arc::default(),
            options: options.into_iter().collect(),
        })
    }

    /// Returns the table location needed to reconstruct this provider.
    pub fn base_uri(&self) -> String {
        self.snapshot().table.base_url().to_string()
    }

    /// Returns the caller-supplied options needed to reconstruct this provider.
    pub fn options(&self) -> &HashMap<String, String> {
        &self.options
    }

    fn snapshot(&self) -> Arc<TableSnapshot> {
        Arc::clone(
            &self
                .snapshot
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }
}

impl TableSnapshot {
    async fn new_with_options<I, K, V>(base_uri: &str, options: I) -> Result<Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        Self::open(base_uri, options, false).await
    }

    /// Opens the table again after a write. A failed schema read fails the
    /// reopen rather than declaring an empty schema, since the table has a
    /// commit and the failure is a read that can be retried.
    pub(crate) async fn reopen(base_uri: &str, options: HashMap<String, String>) -> Result<Self> {
        Self::open(base_uri, options, true).await
    }

    async fn open<I, K, V>(base_uri: &str, options: I, schema_required: bool) -> Result<Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let all_options: Vec<(String, String)> = options
            .into_iter()
            .map(|(k, v)| (k.as_ref().to_string(), v.into()))
            .collect();
        let input_partitions: usize = match all_options
            .iter()
            .find(|(k, _)| k == InputPartitions.as_ref())
        {
            Some((_, v)) => v.parse().map_err(|_| {
                Execution(format!(
                    "Invalid value '{v}' for {}: expected a non-negative integer",
                    InputPartitions.as_ref()
                ))
            })?,
            None => 0,
        };
        let read_optimized_mode: bool = match all_options
            .iter()
            .find(|(k, _)| k == UseReadOptimizedMode.as_ref())
        {
            Some((_, v)) => v.parse().map_err(|e| {
                Execution(format!(
                    "Invalid value '{v}' for {}: {e}",
                    UseReadOptimizedMode.as_ref()
                ))
            })?,
            None => false,
        };
        let file_slice_read_concurrency: usize = match all_options
            .iter()
            .find(|(k, _)| k == FileSliceReadConcurrency.as_ref())
        {
            Some((_, v)) => {
                let parsed = v.parse().map_err(|_| {
                    Execution(format!(
                        "Invalid value '{v}' for {}: expected a positive integer",
                        FileSliceReadConcurrency.as_ref()
                    ))
                })?;
                if parsed == 0 {
                    return Err(Execution(format!(
                        "Invalid value '0' for {}: expected a positive integer",
                        FileSliceReadConcurrency.as_ref()
                    )));
                }
                parsed
            }
            None => default_file_slice_read_concurrency(),
        };
        let view_types = match all_options
            .iter()
            .find(|(k, _)| k == SCHEMA_FORCE_VIEW_TYPES)
        {
            Some((_, v)) => v.to_ascii_lowercase().parse().map_err(|e| {
                Execution(format!(
                    "Invalid value '{v}' for {SCHEMA_FORCE_VIEW_TYPES}: {e}"
                ))
            })?,
            None => true,
        };
        let table = HudiTable::new_with_options(base_uri, all_options)
            .await
            .map_err(|e| external_error("Failed to create Hudi table", e))?;

        let base_file_format =
            BaseFileFormatValue::from_configs(&table.hudi_configs).map_err(|e| {
                external_error(
                    format!(
                        "Invalid {} config",
                        HudiTableConfig::BaseFileFormat.as_ref()
                    ),
                    e,
                )
            })?;
        if matches!(base_file_format, Some(BaseFileFormatValue::HFile)) {
            return Err(Execution(
                "HFile is only supported for Hudi metadata tables, not regular DataFusion scans"
                    .to_string(),
            ));
        }

        // Cache the schema at construction for synchronous access. Reads of a
        // table that does not populate meta fields return no meta fields.
        let populates_meta_fields: bool = table
            .hudi_configs
            .get_or_default(HudiTableConfig::PopulatesMetaFields)
            .into();
        let schema = if populates_meta_fields {
            table.get_schema_with_meta_fields().await
        } else {
            table.get_schema().await
        };
        let schema = match schema {
            Ok(schema) => SchemaRef::from(schema),
            Err(e) if schema_required => {
                return Err(external_error("Failed to read the Hudi table schema", e));
            }
            Err(e) => {
                warn!("Failed to get table schema, using empty schema: {e}");
                SchemaRef::from(Schema::empty())
            }
        };
        let schema = if view_types {
            Arc::new(schema_with_view_types(&schema))
        } else {
            schema
        };

        // Cache partition schema at construction for use in supports_filters_pushdown
        let partition_schema = match table.get_partition_schema().await {
            Ok(s) => s,
            Err(e) if schema_required => {
                return Err(external_error(
                    "Failed to read the Hudi table partition schema",
                    e,
                ));
            }
            Err(e) => {
                warn!("Failed to get partition schema, using empty schema: {e}");
                Schema::empty()
            }
        };

        // Compute table-level statistics for join ordering and broadcast decisions.
        // Uses MDT files partition for base-file sizes and, for Parquet tables, one
        // sampled footer to infer row counts and byte sizes without loading all file groups.
        // Falls back to None if statistics cannot be derived.
        let cached_stats = match table.compute_table_stats(None).await {
            Some((num_rows, total_byte_size)) => {
                let num_fields = schema.fields().len();
                Some(Statistics {
                    num_rows: inexact_usize_from_u64(num_rows),
                    total_byte_size: inexact_usize_from_u64(total_byte_size),
                    column_statistics: vec![ColumnStatistics::new_unknown(); num_fields],
                })
            }
            None => None,
        };
        let column_stats_configured = table.base_file_column_stats_configured().map_err(|e| {
            external_error(
                "Failed to check base file column statistics configuration",
                e,
            )
        })?;

        Ok(Self {
            table: Arc::new(table),
            schema,
            partition_schema,
            cached_stats,
            input_partitions,
            read_optimized_mode,
            file_slice_read_concurrency,
            base_file_format,
            file_slice_cache: Arc::default(),
            base_file_statistics: Arc::new(tokio::sync::Mutex::new(BaseFileStatisticsCache {
                configured: column_stats_configured,
                unavailable: false,
                files: HashMap::new(),
            })),
        })
    }

    /// Resolve file slices through the per-snapshot cache; see
    /// [`Self::file_slice_cache`] for why reuse is sound.
    ///
    /// The lock covers only the lookup and the insert, so scans with
    /// different filters list concurrently.
    async fn get_file_slices_cached(
        &self,
        pushdown_filters: &[(String, String, String)],
    ) -> Result<Arc<Vec<FileSlice>>> {
        if let Some(slices) = self
            .file_slice_cache
            .lock()
            .await
            .entries
            .get(pushdown_filters)
        {
            return Ok(Arc::clone(slices));
        }
        let read_options =
            self.scan_read_options(pushdown_filters.to_vec(), self.effective_read_optimized())?;
        let slices = self
            .table
            .get_file_slices(&read_options)
            .await
            .map_err(|e| external_error("Failed to get file slices from Hudi table", e))?;
        let shared = Arc::new(slices);
        self.file_slice_cache
            .lock()
            .await
            .insert(pushdown_filters.to_vec(), Arc::clone(&shared));
        Ok(shared)
    }

    /// Statistics of each slice's base file for the parquet scan, in slice
    /// order, read from the metadata table's `column_stats` partition for base
    /// files not already in [`Self::base_file_statistics`].
    ///
    /// `None` when the partition does not give the row count of every base
    /// file, so a scan never mixes files with and without statistics, and
    /// when the read fails. A slice without a base file has no statistics.
    async fn base_file_statistics_cached(
        &self,
        slices: &[FileSlice],
    ) -> Option<Vec<Option<Arc<Statistics>>>> {
        let mut cache = self.base_file_statistics.lock().await;
        if cache.unavailable {
            return None;
        }
        if !cache.configured {
            // A scan with no base files needs no lookup and must not inherit
            // the table-wide estimate on an empty cache.
            if slices.iter().all(|slice| slice.base_file.is_none()) {
                return Some(vec![None; slices.len()]);
            }
            cache.unavailable = true;
            return None;
        }

        let keys = slices
            .iter()
            .map(|slice| slice.base_file_relative_path().ok())
            .collect::<Option<Vec<Option<String>>>>()?;
        let missing: Vec<(FileSlice, String)> = slices
            .iter()
            .zip(&keys)
            .filter_map(|(slice, key)| {
                let key = key.as_ref()?;
                (!cache.files.contains_key(key)).then(|| (slice.clone(), key.clone()))
            })
            .collect();
        if !missing.is_empty() {
            // A scan of cached files can continue while another scan reads metadata.
            drop(cache);
            let missing_slices: Vec<FileSlice> =
                missing.iter().map(|(slice, _)| slice.clone()).collect();
            let column_stats = match self.table.base_file_column_stats(&missing_slices).await {
                Ok(column_stats) => column_stats,
                Err(e) => {
                    warn!("Failed to read base file column statistics: {e}");
                    return None;
                }
            };
            cache = self.base_file_statistics.lock().await;
            if cache.unavailable {
                return None;
            }
            let Some(column_stats) = column_stats else {
                cache.unavailable = true;
                return None;
            };
            for ((_, key), columns) in missing.into_iter().zip(&column_stats) {
                let statistics = base_file_statistics(&self.schema, columns).map(Arc::new);
                cache.files.insert(key, statistics);
            }
        }
        keys.iter()
            .map(|key| match key {
                Some(key) => cache.files.get(key).cloned().flatten().map(Some),
                None => Some(None),
            })
            .collect()
    }

    #[cfg(test)]
    async fn file_slice_cache_len(&self) -> usize {
        self.file_slice_cache.lock().await.entries.len()
    }

    fn get_input_partitions(&self) -> usize {
        self.input_partitions
    }

    #[cfg(test)]
    fn get_file_slice_read_concurrency(&self) -> usize {
        self.file_slice_read_concurrency
    }

    /// Returns the effective `UseReadOptimizedMode` value cached from the
    /// table options at construction time. Used by [`Self::use_parquet_source`]
    /// to decide whether MOR snapshot semantics are required.
    fn effective_read_optimized(&self) -> bool {
        self.read_optimized_mode
    }

    fn scan_read_options(
        &self,
        pushdown_filters: Vec<(String, String, String)>,
        read_optimized: bool,
    ) -> Result<ReadOptions> {
        let mut read_options = ReadOptions::new()
            .with_filters(pushdown_filters)
            .map_err(|e| external_error("Invalid pushdown filter", e))?;
        if read_optimized {
            read_options = read_options.with_hudi_option(UseReadOptimizedMode.as_ref(), "true");
        }
        Ok(read_options)
    }

    /// Build the [`ReadOptions`] passed to `HudiScanExec` for per-slice reads.
    ///
    /// Hudi table-level planning has already applied partition filters. When
    /// partition fields are dropped from data files, passing those filters to
    /// `FileGroupReader` would fail its strict batch-schema validation.
    fn read_options_for_hudi_exec(
        hudi_configs: &HudiConfigs,
        options: &ReadOptions,
    ) -> ReadOptions {
        let drops_partition_columns: bool = hudi_configs
            .get_or_default(HudiTableConfig::DropsPartitionFields)
            .into();
        if !drops_partition_columns || options.filters.is_empty() {
            return options.clone();
        }

        let partition_columns: Vec<String> = hudi_configs
            .get_or_default(HudiTableConfig::PartitionFields)
            .into();
        let mut applicable = options.clone();
        applicable.filters = options
            .filters
            .iter()
            .filter(|filter| {
                !partition_columns
                    .iter()
                    .any(|p| filter_field_matches_partition_column(&filter.field, p))
            })
            .cloned()
            .collect();
        applicable
    }

    /// Returns true iff every file slice has a `.parquet` base file.
    /// Empty input returns `false` so the scan is routed to `HudiScanExec`,
    /// which handles the empty case via `RecordBatchStreamAdapter::new(.., empty())`.
    fn file_slices_are_parquet(file_slices: &[FileSlice]) -> Result<bool> {
        if file_slices.is_empty() {
            return Ok(false);
        }
        for file_slice in file_slices {
            let relative_path = file_slice.base_file_relative_path().map_err(|e| {
                external_error(
                    format!("Failed to get base file relative path for {file_slice:?}"),
                    e,
                )
            })?;
            // No base file: nothing with a parquet footer to prune on.
            let Some(relative_path) = relative_path else {
                return Ok(true);
            };
            if !BaseFileFormatValue::Parquet.matches_extension(&relative_path) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Decides whether a scan can be served by DataFusion's native
    /// `ParquetSource` (cheap row-group / page pruning) or must go through
    /// [`HudiScanExec`].
    ///
    /// Routing matrix:
    /// - Variant columns at any nesting depth → `HudiScanExec` (schema handling),
    ///   decided by [`Self::use_parquet_source_without_file_slices`]
    /// - Parquet COW → `ParquetSource`
    /// - Parquet MOR read-optimized → `ParquetSource`
    /// - Parquet MOR snapshot → `HudiScanExec` (base + log merging)
    /// - Lance and any other base format → `HudiScanExec`
    fn use_parquet_source(
        &self,
        read_options: &ReadOptions,
        file_slices: &[FileSlice],
    ) -> Result<bool> {
        let parquet_base_files = match &self.base_file_format {
            Some(format) => matches!(format, BaseFileFormatValue::Parquet),
            None => Self::file_slices_are_parquet(file_slices)?,
        };
        if !parquet_base_files || !Self::file_slices_have_sizes(file_slices) {
            return Ok(false);
        }
        if !self.table.is_mor() {
            return Ok(true);
        }
        read_options
            .is_read_optimized()
            .map_err(|e| external_error("Invalid read-optimized option", e))
    }

    /// The scan's routing once the file slices are known: a table whose
    /// persisted format already settled on parquet still needs every base file
    /// sized, and a table without a persisted format decides from the slices.
    fn scan_uses_parquet_source(
        &self,
        format_decision: Option<bool>,
        read_options: &ReadOptions,
        file_slices: &[FileSlice],
    ) -> Result<bool> {
        match format_decision {
            Some(false) => Ok(false),
            Some(true) => Ok(Self::file_slices_have_sizes(file_slices)),
            None => self.use_parquet_source(read_options, file_slices),
        }
    }

    /// Whether every base file carries its size. The parquet source needs it:
    /// DataFusion reads the footer at the size it is given, and its file-group
    /// repartitioner assigns a zero-length file to no partition at all, so a
    /// slice without one goes through `HudiScanExec`, which looks the size up.
    fn file_slices_have_sizes(file_slices: &[FileSlice]) -> bool {
        file_slices.iter().all(|slice| {
            slice
                .base_file
                .as_ref()
                .is_none_or(|base_file| base_file.file_metadata.is_some())
        })
    }

    /// Check if the given expression can be pushed down to the Hudi table.
    ///
    /// The expression can be pushed down if it is:
    /// - A binary expression with a supported operator and operands
    /// - A NOT expression wrapping a pushable expression
    /// - An AND compound expression where at least one side can be pushed down
    /// - A BETWEEN expression with column and literals
    fn can_push_down_expr(schema: &Schema, expr: &Expr) -> bool {
        match expr {
            Expr::BinaryExpr(binary_expr) => {
                let left = &binary_expr.left;
                let op = &binary_expr.op;
                let right = &binary_expr.right;

                match op {
                    Operator::And => {
                        // AND is pushable if at least one side is pushable
                        Self::can_push_down_expr(schema, left)
                            || Self::can_push_down_expr(schema, right)
                    }
                    Operator::Or => {
                        // OR cannot be pushed down with current filter model
                        false
                    }
                    _ => {
                        Self::is_supported_operator(op)
                            && Self::is_supported_operand(schema, left)
                            && Self::is_supported_operand(schema, right)
                    }
                }
            }
            Expr::Not(inner_expr) => {
                // Recursively check if the inner expression can be pushed down
                Self::can_push_down_expr(schema, inner_expr)
            }
            Expr::Between(between) => {
                // BETWEEN can be pushed if expr is a column and bounds are literals
                !between.negated
                    && matches!(&*between.expr, Expr::Column(_))
                    && Self::is_supported_operand(schema, &between.expr)
                    && matches!(&*between.low, Expr::Literal(lit, _) if literal_survives_text(lit))
                    && matches!(&*between.high, Expr::Literal(lit, _) if literal_survives_text(lit))
            }
            Expr::InList(in_list) => {
                !in_list.list.is_empty()
                    && matches!(in_list.expr.as_ref(), Expr::Column(_))
                    && Self::is_supported_operand(schema, &in_list.expr)
                    && in_list.list.iter().all(
                        |expr| matches!(expr, Expr::Literal(lit, _) if literal_survives_text(lit)),
                    )
            }
            _ => false,
        }
    }

    fn is_supported_operator(op: &Operator) -> bool {
        matches!(
            op,
            Operator::Eq
                | Operator::NotEq
                | Operator::Gt
                | Operator::Lt
                | Operator::GtEq
                | Operator::LtEq
        )
    }

    fn is_supported_operand(schema: &Schema, expr: &Expr) -> bool {
        match expr {
            Expr::Column(col) => schema
                .column_with_name(&col.name)
                .is_some_and(|(_, f)| !hudi_core::schema::variant::contains_variant(f)),
            Expr::Literal(lit, _) => literal_survives_text(lit),
            _ => false,
        }
    }

    /// Returns partition column names from partition schema.
    fn get_partition_columns(&self) -> Vec<String> {
        self.partition_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    /// Checks if expression filters only on a partition column.
    ///
    /// Partition filters are safe to push into Hudi file listing for every
    /// scan path. For Parquet scans, non-partition predicates are left to
    /// DataFusion's `ParquetSource` so Hudi doesn't read Parquet footers for
    /// stats pruning before DataFusion reads the same files.
    fn is_partition_column_filter(expr: &Expr, partition_cols: &[String]) -> bool {
        match expr {
            Expr::BinaryExpr(binary_expr) => match binary_expr.op {
                Operator::And => {
                    Self::is_partition_column_filter(&binary_expr.left, partition_cols)
                        && Self::is_partition_column_filter(&binary_expr.right, partition_cols)
                }
                Operator::Or => false,
                _ => match (&*binary_expr.left, &*binary_expr.right) {
                    (Expr::Column(col), Expr::Literal(..))
                    | (Expr::Literal(..), Expr::Column(col)) => partition_cols.contains(&col.name),
                    _ => false,
                },
            },
            Expr::Not(inner) => Self::is_partition_column_filter(inner, partition_cols),
            Expr::Between(between) => {
                !between.negated
                    && matches!(&*between.expr, Expr::Column(col) if partition_cols.contains(&col.name))
                    && matches!(&*between.low, Expr::Literal(..))
                    && matches!(&*between.high, Expr::Literal(..))
            }
            Expr::InList(in_list) => {
                !in_list.list.is_empty()
                    && matches!(in_list.expr.as_ref(), Expr::Column(col) if partition_cols.contains(&col.name))
                    && in_list
                        .list
                        .iter()
                        .all(|expr| matches!(expr, Expr::Literal(..)))
            }
            _ => false,
        }
    }

    fn is_exact_partition_equality_filter(expr: &Expr, partition_cols: &[String]) -> bool {
        match expr {
            Expr::BinaryExpr(binary_expr) if binary_expr.op == Operator::Eq => {
                match (&*binary_expr.left, &*binary_expr.right) {
                    (Expr::Column(col), Expr::Literal(..))
                    | (Expr::Literal(..), Expr::Column(col)) => partition_cols.contains(&col.name),
                    _ => false,
                }
            }
            _ => false,
        }
    }

    fn filter_pushdown_support(
        table_schema: &Schema,
        exact_partition_cols: &[String],
        expr: &Expr,
    ) -> TableProviderFilterPushDown {
        let mut support = TableProviderFilterPushDown::Exact;
        let mut any_pushable = false;
        for conjunct in split_conjunction(expr) {
            if let Some((_, exact)) = variant::predicate(table_schema, conjunct) {
                any_pushable = true;
                if !exact {
                    support = TableProviderFilterPushDown::Inexact;
                }
            } else if Self::can_push_down_expr(table_schema, conjunct) {
                any_pushable = true;
                if !Self::is_exact_partition_equality_filter(conjunct, exact_partition_cols) {
                    support = TableProviderFilterPushDown::Inexact;
                }
            } else {
                support = TableProviderFilterPushDown::Inexact;
            }
        }
        if any_pushable {
            support
        } else {
            TableProviderFilterPushDown::Unsupported
        }
    }

    /// Returns `(partition_pushdown_exprs, all_pushdown_exprs)`.
    fn split_scan_pushdown_exprs(&self, filters: &[Expr]) -> (Vec<Expr>, Vec<Expr>) {
        let partition_cols = self.get_partition_columns();
        Self::split_scan_pushdown_exprs_for_schema(self.schema.as_ref(), &partition_cols, filters)
    }

    fn split_scan_pushdown_exprs_for_schema(
        table_schema: &Schema,
        partition_cols: &[String],
        filters: &[Expr],
    ) -> (Vec<Expr>, Vec<Expr>) {
        let all_pushdown_exprs: Vec<Expr> = filters
            .iter()
            .flat_map(|expr| split_conjunction(expr).into_iter())
            .filter(|expr| Self::can_push_down_expr(table_schema, expr))
            .cloned()
            .collect();
        let partition_pushdown_exprs = all_pushdown_exprs
            .iter()
            .filter(|expr| Self::is_partition_column_filter(expr, partition_cols))
            .cloned()
            .collect();

        (partition_pushdown_exprs, all_pushdown_exprs)
    }

    fn use_parquet_source_without_file_slices(
        &self,
        read_options: &ReadOptions,
    ) -> Result<Option<bool>> {
        // The native Parquet schema adapter can discard typed_value before Hudi
        // can reject or reconstruct a shredded Variant.
        if self
            .schema
            .fields()
            .iter()
            .any(|f| hudi_core::schema::variant::contains_variant(f))
        {
            return Ok(Some(false));
        }
        if self.table.is_mor()
            && !read_options
                .is_read_optimized()
                .map_err(|e| external_error("Invalid read-optimized option", e))?
        {
            return Ok(Some(false));
        }

        match &self.base_file_format {
            Some(BaseFileFormatValue::Parquet) => Ok(Some(true)),
            Some(_) => Ok(Some(false)),
            None => Ok(None),
        }
    }

    async fn scan_parquet(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        limit: Option<usize>,
        flat_slices: &[FileSlice],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input_partitions = self.get_input_partitions_for_scan(state);
        // The session's switch for collecting file statistics covers reading
        // them from the metadata table as well.
        let base_file_statistics = if state.config_options().execution.collect_statistics {
            self.base_file_statistics_cached(flat_slices).await
        } else {
            None
        };
        let slices_per_group = slices_per_partition(flat_slices.len(), input_partitions);
        let base_url = self.table.base_url();
        let mut parquet_file_groups: Vec<Vec<PartitionedFile>> = Vec::new();
        for (group_idx, file_slice_vec) in flat_slices.chunks(slices_per_group).enumerate() {
            let mut parquet_file_group_vec = Vec::new();
            for (idx_in_group, f) in file_slice_vec.iter().enumerate() {
                let relative_path = f.base_file_relative_path().map_err(|e| {
                    external_error(
                        format!("Failed to get base file relative path for {f:?}"),
                        e,
                    )
                })?;
                // A slice with no base file contributes no parquet file here;
                // its records come from log files, which this path does not read.
                let Some(relative_path) = relative_path else {
                    continue;
                };
                let url = join_url_segments(&base_url, &[relative_path.as_str()])
                    .map_err(|e| external_error("Failed to join URL segments", e))?;
                let size = f
                    .base_file
                    .as_ref()
                    .and_then(|b| b.file_metadata.as_ref())
                    .map(|m| m.size)
                    .ok_or_else(|| {
                        DataFusionError::Internal(format!(
                            "Base file {relative_path} has no known size"
                        ))
                    })?;
                // The URL's path is percent-encoded. `PartitionedFile::new` would
                // encode it again, so decode it into the object's location.
                let location = Path::from_url_path(url.path())
                    .map_err(|e| external_error("Failed to parse base file path", e))?;
                let mut partitioned_file = PartitionedFile::new_from_meta(ObjectMeta {
                    location,
                    last_modified: Default::default(),
                    size,
                    e_tag: None,
                    version: None,
                });
                let statistics = base_file_statistics.as_ref().and_then(|statistics| {
                    statistics[group_idx * slices_per_group + idx_in_group].clone()
                });
                if let Some(statistics) = statistics {
                    partitioned_file = partitioned_file.with_statistics(statistics);
                }
                parquet_file_group_vec.push(partitioned_file);
            }
            parquet_file_groups.push(parquet_file_group_vec)
        }

        let url = ObjectStoreUrl::parse(get_scheme_authority(&base_url))?;
        let parquet_opts = TableParquetOptions {
            global: state.config_options().execution.parquet.clone(),
            column_specific_options: Default::default(),
            key_value_metadata: Default::default(),
            crypto: Default::default(),
        };
        let table_schema = self.schema();
        // Row-filter pushdown, filter reordering, and page-index use follow
        // the session's parquet options, the same knobs a plain parquet
        // registration of these files obeys.
        // Filters reach the source through DataFusion's filter-pushdown rule;
        // installing them here as well would AND a second copy of each
        // conjunct into the scan predicate.
        //
        // Footers are read through the session's file metadata cache, so a
        // base file's footer is fetched once per session and not once per scan
        // partition of every query. The cache is keyed by the object store's
        // URL and the file's path within the store, and an entry is reused only
        // for a file of the same size. Base file names carry a file id and an
        // instant time, and a base file is never rewritten in place.
        let metadata_size_hint = parquet_opts.global.metadata_size_hint;
        let reader_factory = FooterCachingReaderFactory::new(
            url.clone(),
            state.runtime_env().object_store(&url)?,
            state.runtime_env().cache_manager.get_file_metadata_cache(),
        );
        let mut parquet_source = ParquetSource::new(table_schema.clone())
            .with_table_parquet_options(parquet_opts)
            .with_parquet_file_reader_factory(Arc::new(reader_factory));
        if let Some(metadata_size_hint) = metadata_size_hint {
            parquet_source = parquet_source.with_metadata_size_hint(metadata_size_hint);
        }

        // With statistics on every file, the groups and the scan carry what
        // the files add up to, as a listing of the same parquet files would.
        let with_statistics = base_file_statistics.is_some();
        let file_groups = parquet_file_groups
            .into_iter()
            .map(|files| {
                let file_group = FileGroup::from(files);
                // A group of log-only slices in read-optimized mode has no
                // files: it gets no statistics, which would otherwise merge as
                // unknown and erase the scan's.
                if !with_statistics || file_group.is_empty() {
                    return Ok(file_group);
                }
                let merged = Statistics::try_merge_iter(
                    file_group
                        .iter()
                        .filter_map(|file| file.statistics.as_deref()),
                    &table_schema,
                )?;
                Ok(file_group.with_statistics(Arc::new(merged)))
            })
            .collect::<Result<Vec<FileGroup>>>()?;
        let statistics = if with_statistics {
            Some(Statistics::try_merge_iter(
                file_groups
                    .iter()
                    .filter_map(|file_group| file_group.file_statistics(None)),
                &table_schema,
            )?)
        } else {
            self.cached_stats.clone()
        };

        let mut fsc_builder = FileScanConfigBuilder::new(url, Arc::new(parquet_source))
            .with_file_groups(file_groups)
            .with_projection_indices(projection.cloned())?
            .with_limit(limit);

        if let Some(statistics) = statistics {
            // DataFusion's FileScanConfig stores unprojected table statistics
            // and applies the source projection inside partition_statistics().
            fsc_builder = fsc_builder.with_statistics(statistics);
        }

        let fsc = fsc_builder.build();
        Ok(Arc::new(DataSourceExec::new(Arc::new(fsc))))
    }

    async fn scan_hudi(
        &self,
        projection: Option<&Vec<usize>>,
        limit: Option<usize>,
        input_partitions: usize,
        flat_slices: Arc<Vec<FileSlice>>,
        read_options: ReadOptions,
        scan: VariantScan,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Derive the fan-out from the scan's memory budget when one is set. The
        // concurrency knob alone cannot express the peak: it multiplies by the
        // partitions running at once, and nothing multiplies them. Sharing one
        // budget across partitions is what keeps the product inside it.
        let slice_log_bytes: Vec<Option<u64>> =
            flat_slices.iter().map(FileSlice::log_size_bytes).collect();
        let file_slice_read_concurrency = hudi_core::file_group::admission::slices_in_flight(
            self.scan_max_memory_size(),
            input_partitions,
            &slice_log_bytes,
            self.file_slice_read_concurrency,
        );
        // The reader is built with the caller's full options so table-level
        // setup sees the same query context. Dropped partition filters are only
        // stripped from the per-slice options passed into HudiScanExec below,
        // before FileGroupReader validates base-file batch schemas.
        let file_group_reader = Arc::new(
            self.table
                .create_file_group_reader_with_options(Some(&read_options), empty_options())
                .await
                .map_err(|e| external_error("Failed to create FileGroupReader", e))?
                .with_variant_scan(scan),
        );

        let mut hudi_read_options =
            Self::read_options_for_hudi_exec(&self.table.hudi_configs, &read_options);
        if let Some(proj) = projection {
            let col_names: Vec<String> = proj
                .iter()
                .map(|&i| self.schema.field(i).name().clone())
                .collect();
            hudi_read_options = hudi_read_options.with_projection(col_names);
        }

        Ok(Arc::new(HudiScanExec::new(
            flat_slices,
            file_group_reader,
            hudi_read_options,
            input_partitions,
            file_slice_read_concurrency,
            self.schema.clone(),
            projection.cloned(),
            limit,
        )))
    }

    /// The scan's memory budget, when the table or read set one.
    ///
    /// Absent means the concurrency knob stands on its own, which is the
    /// behaviour every existing table keeps.
    fn scan_max_memory_size(&self) -> Option<u64> {
        self.table
            .hudi_configs
            .try_get(hudi_core::config::read::HudiReadConfig::ScanMaxMemorySize)
            .ok()
            .flatten()
            .map(|v| -> usize { v.into() })
            .map(|v| v as u64)
    }

    fn get_input_partitions_for_scan(&self, state: &dyn Session) -> usize {
        match self.get_input_partitions() {
            0 => state.config_options().execution.target_partitions,
            n => n,
        }
    }
}

#[async_trait]
impl TableProvider for TableSnapshot {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn statistics(&self) -> Option<Statistics> {
        self.cached_stats.clone()
    }

    /// Builds the scan `ExecutionPlan` for this Hudi table.
    ///
    /// Per DataFusion's [custom table provider guide], `scan()` should avoid
    /// data-reading I/O (work proportional to row count). Catalog I/O — the
    /// listing needed to decide what files exist and which ones the query
    /// touches — is expected; it is what DataFusion's own `ListingTable` does.
    ///
    /// `Table::get_file_slices(&read_options)` is catalog I/O: it loads the
    /// timeline, resolves file groups, and applies partition pruning. Its cost
    /// is proportional to partition count, not row count. When the metadata
    /// table is enabled, partition discovery reads a few HFile blocks instead
    /// of doing recursive object-store listing, so MDT is strictly cheaper
    /// than the generic `ListingTable` path.
    ///
    /// Resolved file slices are cached per pushdown filter set, so repeated
    /// `scan()` calls with the same pushdown filters list once;
    /// see [`Self::file_slice_cache`].
    ///
    /// We implement the legacy `scan()` rather than `scan_with_args()`. The
    /// default `scan_with_args()` impl delegates to `scan()`, so today's
    /// behavior is identical. Revisit if a future DataFusion version adds
    /// optimization hints to `scan_with_args()` that we'd want to consume.
    ///
    /// [custom table provider guide]: https://datafusion.apache.org/library-user-guide/custom-table-providers.html
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // Idempotent: registers our object store with the session's runtime
        // so the Parquet path (DataSourceExec) can resolve `s3://`/`gs://`/`az://`
        // URIs. Per-scan invocation is intentional: `TableProvider` has no
        // registration hook called by the SessionContext, and direct callers
        // (`HudiDataSource::new`) wouldn't have a chance to call it otherwise.
        self.table.register_storage(state.runtime_env().clone());

        let input_partitions = self.get_input_partitions_for_scan(state);

        let (partition_pushdown_exprs, all_pushdown_exprs) =
            self.split_scan_pushdown_exprs(filters);
        let partition_pushdown_filters = exprs_to_filters(&partition_pushdown_exprs);
        let all_pushdown_filters = exprs_to_filters(&all_pushdown_exprs);
        let all_filters_are_partition_filters = all_pushdown_filters == partition_pushdown_filters;

        let read_optimized = self.effective_read_optimized();
        let partition_read_options =
            self.scan_read_options(partition_pushdown_filters.clone(), read_optimized)?;
        let all_read_options = if all_filters_are_partition_filters {
            partition_read_options.clone()
        } else {
            self.scan_read_options(all_pushdown_filters.clone(), read_optimized)?
        };

        let mut scan = VariantScan::default();
        for (predicate, _) in filters
            .iter()
            .flat_map(split_conjunction)
            .filter_map(|expr| variant::predicate(&self.schema, expr))
        {
            scan = scan.with_predicate(predicate);
        }

        let format_decision =
            self.use_parquet_source_without_file_slices(&partition_read_options)?;
        match format_decision {
            Some(false) => {
                let flat_slices = self.get_file_slices_cached(&all_pushdown_filters).await?;
                self.scan_hudi(
                    projection,
                    limit,
                    input_partitions,
                    flat_slices,
                    all_read_options,
                    scan,
                )
                .await
            }
            _ => {
                let partition_flat_slices = self
                    .get_file_slices_cached(&partition_pushdown_filters)
                    .await?;

                if self.scan_uses_parquet_source(
                    format_decision,
                    &partition_read_options,
                    &partition_flat_slices,
                )? {
                    self.scan_parquet(state, projection, limit, &partition_flat_slices)
                        .await
                } else {
                    let flat_slices = if all_filters_are_partition_filters {
                        partition_flat_slices
                    } else {
                        self.get_file_slices_cached(&all_pushdown_filters).await?
                    };
                    self.scan_hudi(
                        projection,
                        limit,
                        input_partitions,
                        flat_slices,
                        all_read_options,
                        scan,
                    )
                    .await
                }
            }
        }
    }

    /// Reports pushed filters as `Inexact` so DataFusion retains a residual
    /// `FilterExec`: partition pruning keeps any partition it cannot rule out,
    /// such as the default partition that holds both NULL and `''`. A table
    /// that drops partition columns from its data files has nothing to filter
    /// those columns on per row, so its partition equality stays `Exact`.
    /// `scan()` splits conjunctions before converting them to Hudi filters, so
    /// pushable atoms inside mixed `AND` predicates still help pruning.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let drops_partition_columns: bool = self
            .table
            .hudi_configs
            .get_or_default(HudiTableConfig::DropsPartitionFields)
            .into();
        let exact_partition_cols = if drops_partition_columns {
            self.get_partition_columns()
        } else {
            Vec::new()
        };

        filters
            .iter()
            .map(|expr| {
                Ok(Self::filter_pushdown_support(
                    self.schema.as_ref(),
                    &exact_partition_cols,
                    expr,
                ))
            })
            .collect()
    }
}

#[async_trait]
impl TableProvider for HudiDataSource {
    fn schema(&self) -> SchemaRef {
        self.snapshot().schema()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn statistics(&self) -> Option<Statistics> {
        self.snapshot().statistics()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.current_snapshot()
            .await?
            .scan(state, projection, filters, limit)
            .await
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        self.snapshot().supports_filters_pushdown(filters)
    }

    /// Writes the input as one commit. `INSERT INTO` appends with
    /// `Table::append`, which writes new file groups with no index lookup and
    /// no deduplication, like Hudi's bulk insert; its rows match Spark SQL
    /// `INSERT INTO`, whose `insert` operation additionally fills small file
    /// groups.
    /// `INSERT OVERWRITE` replaces every row of the table. The input carries
    /// the table's columns, with or without the `_hoodie_*` meta columns,
    /// whose values the writer assigns.
    async fn insert_into(
        &self,
        _state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        sink::insert_into(self, input, insert_op)
    }
}

/// `HudiTableFactory` is responsible for creating and configuring Hudi tables.
///
/// This factory handles the initialization of Hudi tables by creating configuration
/// options from both session state and table creation commands.
///
/// # Examples
///
/// Creating a new `HudiTableFactory` instance:
///
/// ```rust,no_run
/// use datafusion::prelude::SessionContext;
/// use datafusion::catalog::TableProviderFactory;
/// use datafusion::sql::parser::CreateExternalTable;
/// use hudi_datafusion::HudiTableFactory;
///
/// #[tokio::main]
/// async fn main() -> datafusion::error::Result<()> {
///     // Initialize a new HudiTableFactory
///     let factory = HudiTableFactory::new();
///     
///     // Initialize a new DataFusion session context
///     let ctx = SessionContext::new();
///     
///     // Register table using SQL command
///     let create_table_sql =
///         "CREATE EXTERNAL TABLE trips_table STORED AS HUDI LOCATION '/tmp/trips_table'";
///     ctx.sql(create_table_sql).await?;
///     
///     Ok(())
/// }
/// ```
#[derive(Debug)]
pub struct HudiTableFactory {}

impl HudiTableFactory {
    /// Creates a factory.
    pub fn new() -> Self {
        Self {}
    }

    fn resolve_options(
        state: &dyn Session,
        cmd: &CreateExternalTable,
    ) -> Result<HashMap<String, String>> {
        let mut options: HashMap<_, _> = state
            .config_options()
            .entries()
            .iter()
            .filter_map(|e| {
                let value = e.value.as_ref().filter(|v| !v.is_empty())?;
                Some((e.key.clone(), value.clone()))
            })
            .collect();

        // options from the command take precedence; the SQL planner adds `format.` to keys
        // without a dot, such as the storage option `aws_region`
        options.extend(cmd.options.iter().map(|(k, v)| {
            let key = k.strip_prefix("format.").unwrap_or(k);
            (key.to_string(), v.clone())
        }));

        Ok(options)
    }
}

impl Default for HudiTableFactory {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl TableProviderFactory for HudiTableFactory {
    async fn create(
        &self,
        state: &dyn Session,
        cmd: &CreateExternalTable,
    ) -> Result<Arc<dyn TableProvider>> {
        let options = HudiTableFactory::resolve_options(state, cmd)?;
        let base_uri = match cmd.locations.as_slice() {
            [location] => location.as_str(),
            locations => {
                return Err(DataFusionError::Plan(format!(
                    "A Hudi table has exactly one location, got {}",
                    locations.len()
                )));
            }
        };
        let table_provider = HudiDataSource::new_with_options(base_uri, options).await?;
        Ok(Arc::new(table_provider))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};
    use datafusion_common::{Column, ScalarValue};
    use hudi_core::config::internal::HudiInternalConfig;
    use hudi_core::config::table::{BaseFileFormatValue, HudiTableConfig};
    use std::fs::canonicalize;
    use std::path::Path;
    use url::Url;

    use datafusion::logical_expr::BinaryExpr;
    use datafusion::prelude::SessionContext;
    use hudi_test::QuickstartTripsTable;
    #[cfg(feature = "lance")]
    use hudi_test::SampleTable::V9LanceTxnsSimple;
    use hudi_test::SampleTable::{V6Nonpartitioned, V6SimplekeygenNonhivestyle};

    use crate::TableSnapshot;

    #[tokio::test]
    async fn get_default_input_partitions() {
        let base_url =
            Url::from_file_path(canonicalize(Path::new("tests/data/table_props_valid")).unwrap())
                .unwrap();
        let hudi = TableSnapshot::new_with_options(base_url.as_str(), empty_options())
            .await
            .unwrap();
        assert_eq!(hudi.get_input_partitions(), 0);
        assert_eq!(
            hudi.get_file_slice_read_concurrency(),
            default_file_slice_read_concurrency()
        );
        assert_eq!(hudi.table_type(), TableType::Base);
        assert_eq!(hudi.statistics(), None);
    }

    #[tokio::test]
    async fn test_new_with_options_sets_file_slice_read_concurrency() {
        let hudi = TableSnapshot::new_with_options(
            V6Nonpartitioned.path_to_cow().as_str(),
            [(FileSliceReadConcurrency.as_ref(), "2")],
        )
        .await
        .unwrap();

        assert_eq!(hudi.get_file_slice_read_concurrency(), 2);
    }

    #[tokio::test]
    async fn test_new_with_options_rejects_invalid_file_slice_read_concurrency() {
        for invalid in ["0", "abc"] {
            let result = TableSnapshot::new_with_options(
                V6Nonpartitioned.path_to_cow().as_str(),
                [(FileSliceReadConcurrency.as_ref(), invalid)],
            )
            .await;

            assert!(result.is_err());
            let error = result.unwrap_err().to_string();
            assert!(error.contains(FileSliceReadConcurrency.as_ref()));
            assert!(error.contains(invalid));
        }
    }

    #[test]
    fn test_file_slices_are_parquet_empty_is_false() {
        assert!(!TableSnapshot::file_slices_are_parquet(&[]).unwrap());
    }

    #[test]
    fn test_file_slices_have_sizes_requires_metadata_on_every_base_file() {
        use hudi_core::file_group::base_file::BaseFile;
        use hudi_core::storage::file_metadata::FileMetadata;
        use std::str::FromStr;

        let name = "0832997e-30d8-4a42-a52d-e2c540816593-0_0-43-78_20261016221427272.parquet";
        let sized = {
            let mut base_file = BaseFile::from_str(name).unwrap();
            base_file.file_metadata = Some(FileMetadata::new(name.to_string(), 4096));
            FileSlice::new(base_file, "city=sf".to_string())
        };
        let without_size = FileSlice::new(BaseFile::from_str(name).unwrap(), "city=sf".to_string());

        assert!(TableSnapshot::file_slices_have_sizes(&[]));
        assert!(TableSnapshot::file_slices_have_sizes(std::slice::from_ref(
            &sized
        )));
        assert!(!TableSnapshot::file_slices_have_sizes(&[
            sized,
            without_size
        ]));
    }

    #[tokio::test]
    async fn test_scan_routing_requires_sizes_even_when_the_table_persists_parquet() {
        // This fixture persists `hoodie.table.base.file.format=PARQUET`, so a
        // read-optimized read settles on the parquet source before any slice is
        // read.
        let base_uri = QuickstartTripsTable::MorDeleteOrdInt.path_to_mor_avro();
        let hudi = TableSnapshot::new_with_options(base_uri.as_str(), empty_options())
            .await
            .unwrap();
        let read_options = hudi.scan_read_options(Vec::new(), true).unwrap();
        let decision = hudi
            .use_parquet_source_without_file_slices(&read_options)
            .unwrap();
        assert_eq!(
            decision,
            Some(true),
            "the persisted format settles on parquet"
        );

        let mut slices = hudi.table.get_file_slices(&read_options).await.unwrap();
        assert!(!slices.is_empty());
        assert!(
            hudi.scan_uses_parquet_source(decision, &read_options, &slices)
                .unwrap()
        );

        slices[0].base_file.as_mut().unwrap().file_metadata = None;
        assert!(
            !hudi
                .scan_uses_parquet_source(decision, &read_options, &slices)
                .unwrap(),
            "a base file without a size must leave the parquet source"
        );
    }

    #[tokio::test]
    async fn test_scan_parquet_rejects_a_base_file_without_size() {
        let base_uri = V6Nonpartitioned.path_to_cow();
        let hudi = TableSnapshot::new_with_options(base_uri.as_str(), empty_options())
            .await
            .unwrap();
        let read_options = hudi.scan_read_options(Vec::new(), false).unwrap();
        let mut slices = hudi.table.get_file_slices(&read_options).await.unwrap();
        assert!(!slices.is_empty());
        slices[0].base_file.as_mut().unwrap().file_metadata = None;

        let ctx = SessionContext::new();
        let state = ctx.state();
        let err = hudi
            .scan_parquet(&state, None, None, &slices)
            .await
            .expect_err("a sizeless base file must not reach DataFusion as zero bytes");
        assert!(err.to_string().contains("has no known size"), "{err}");
    }

    #[tokio::test]
    async fn test_new_with_options_rejects_hfile_format_for_regular_scan() {
        let result = TableSnapshot::new_with_options(
            V6Nonpartitioned.path_to_cow().as_str(),
            [
                (
                    HudiTableConfig::BaseFileFormat.as_ref(),
                    BaseFileFormatValue::HFile.as_ref(),
                ),
                (HudiInternalConfig::SkipConfigValidation.as_ref(), "true"),
            ],
        )
        .await;

        assert!(
            result.is_err(),
            "HFile format should be rejected for regular DataFusion scans"
        );
        assert!(result.unwrap_err().to_string().contains("HFile"));
    }

    #[tokio::test]
    async fn test_new_with_options_rejects_invalid_base_file_format_config() {
        let result = TableSnapshot::new_with_options(
            V6Nonpartitioned.path_to_cow().as_str(),
            [
                (HudiTableConfig::BaseFileFormat.as_ref(), "orc"),
                (HudiInternalConfig::SkipConfigValidation.as_ref(), "true"),
            ],
        )
        .await;

        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("orc"));
    }

    fn pushdown_test_schema() -> Schema {
        Schema::new(vec![
            Field::new("byteField", DataType::Int8, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("intField", DataType::Int32, true),
        ])
    }

    fn partition_cols() -> Vec<String> {
        vec!["byteField".to_string()]
    }

    fn col_lit(name: &str, op: Operator, lit: ScalarValue) -> Expr {
        Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::from_name(name.to_string()))),
            op,
            right: Box::new(Expr::Literal(lit, None)),
        })
    }

    fn pushdown_support(
        schema: &Schema,
        partition_cols: &[String],
        expr: &Expr,
    ) -> TableProviderFilterPushDown {
        TableSnapshot::filter_pushdown_support(schema, partition_cols, expr)
    }

    async fn scan_hudi_exec_filter_triplets(
        hudi: &TableSnapshot,
        filters: &[Expr],
    ) -> Vec<(String, String, Vec<String>)> {
        let ctx = SessionContext::new();
        let state = ctx.state();
        let plan = hudi.scan(&state, None, filters, None).await.unwrap();
        let exec = plan
            .downcast_ref::<HudiScanExec>()
            .expect("scan should route to HudiScanExec");

        exec.read_options()
            .filters
            .iter()
            .map(|filter| {
                (
                    filter.field.clone(),
                    filter.operator.to_string(),
                    filter.values.clone(),
                )
            })
            .collect()
    }

    fn assert_scan_filter(
        filters: &[(String, String, Vec<String>)],
        field: &str,
        operator: &str,
        values: &[&str],
    ) {
        assert!(
            filters
                .iter()
                .any(|(actual_field, actual_operator, actual_values)| {
                    actual_field == field
                        && actual_operator == operator
                        && actual_values
                            .iter()
                            .map(String::as_str)
                            .eq(values.iter().copied())
                }),
            "expected filter ({field}, {operator}, {values:?}) in {filters:?}"
        );
    }

    #[test]
    fn test_filter_pushdown_support_for_non_partitioned_schema() {
        let schema = pushdown_test_schema();
        let partition_cols = vec![];
        let filters = [
            col_lit(
                "name",
                Operator::Eq,
                ScalarValue::Utf8(Some("Alice".to_string())),
            ),
            col_lit("intField", Operator::Gt, ScalarValue::Int32(Some(20000))),
            col_lit(
                "nonexistent_column",
                Operator::Eq,
                ScalarValue::Int32(Some(1)),
            ),
            col_lit(
                "name",
                Operator::NotEq,
                ScalarValue::Utf8(Some("Diana".to_string())),
            ),
            Expr::Literal(ScalarValue::Int32(Some(10)), None),
            Expr::Not(Box::new(col_lit(
                "intField",
                Operator::Gt,
                ScalarValue::Int32(Some(20000)),
            ))),
        ];

        let result = filters
            .iter()
            .map(|expr| pushdown_support(&schema, &partition_cols, expr))
            .collect::<Vec<_>>();

        assert_eq!(
            result,
            vec![
                TableProviderFilterPushDown::Inexact,
                TableProviderFilterPushDown::Inexact,
                TableProviderFilterPushDown::Unsupported,
                TableProviderFilterPushDown::Inexact,
                TableProviderFilterPushDown::Unsupported,
                TableProviderFilterPushDown::Inexact,
            ]
        );
    }

    #[test]
    fn test_filter_pushdown_exact_only_for_partition_equality() {
        let schema = pushdown_test_schema();
        let partition_cols = partition_cols();

        let partition_eq = col_lit("byteField", Operator::Eq, ScalarValue::Int8(Some(1)));
        let partition_gt = col_lit("byteField", Operator::Gt, ScalarValue::Int8(Some(1)));
        let non_partition_eq = col_lit(
            "name",
            Operator::Eq,
            ScalarValue::Utf8(Some("Alice".to_string())),
        );

        assert_eq!(
            pushdown_support(&schema, &partition_cols, &partition_eq),
            TableProviderFilterPushDown::Exact
        );
        assert_eq!(
            pushdown_support(&schema, &partition_cols, &partition_gt),
            TableProviderFilterPushDown::Inexact
        );
        assert_eq!(
            pushdown_support(&schema, &partition_cols, &non_partition_eq),
            TableProviderFilterPushDown::Inexact
        );
    }

    #[test]
    fn test_filter_pushdown_splits_conjunctions_for_classification() {
        let schema = pushdown_test_schema();
        let partition_cols = partition_cols();

        let partition_eq = col_lit("byteField", Operator::Eq, ScalarValue::Int8(Some(1)));
        let second_partition_eq = col_lit("byteField", Operator::Eq, ScalarValue::Int8(Some(2)));
        let non_partition_eq = col_lit(
            "name",
            Operator::Eq,
            ScalarValue::Utf8(Some("Alice".to_string())),
        );
        let unsupported = Expr::Literal(ScalarValue::Boolean(Some(true)), None);

        assert_eq!(
            pushdown_support(
                &schema,
                &partition_cols,
                &partition_eq.clone().and(second_partition_eq)
            ),
            TableProviderFilterPushDown::Exact
        );
        assert_eq!(
            pushdown_support(
                &schema,
                &partition_cols,
                &partition_eq.clone().and(non_partition_eq)
            ),
            TableProviderFilterPushDown::Inexact
        );
        assert_eq!(
            pushdown_support(&schema, &partition_cols, &partition_eq.and(unsupported)),
            TableProviderFilterPushDown::Inexact
        );
    }

    #[test]
    fn test_filter_pushdown_between_in_list_and_or() {
        let schema = pushdown_test_schema();
        let partition_cols = partition_cols();

        let partition_between = Expr::Between(datafusion_expr::Between::new(
            Box::new(Expr::Column(Column::from_name("byteField".to_string()))),
            false,
            Box::new(Expr::Literal(ScalarValue::Int8(Some(1)), None)),
            Box::new(Expr::Literal(ScalarValue::Int8(Some(3)), None)),
        ));
        let partition_in = Expr::InList(datafusion_expr::expr::InList::new(
            Box::new(Expr::Column(Column::from_name("byteField".to_string()))),
            vec![
                Expr::Literal(ScalarValue::Int8(Some(1)), None),
                Expr::Literal(ScalarValue::Int8(Some(2)), None),
            ],
            false,
        ));
        let or_expr = col_lit(
            "name",
            Operator::Eq,
            ScalarValue::Utf8(Some("Alice".to_string())),
        )
        .or(col_lit(
            "name",
            Operator::Eq,
            ScalarValue::Utf8(Some("Bob".to_string())),
        ));

        assert_eq!(
            pushdown_support(&schema, &partition_cols, &partition_between),
            TableProviderFilterPushDown::Inexact
        );
        assert_eq!(
            pushdown_support(&schema, &partition_cols, &partition_in),
            TableProviderFilterPushDown::Inexact
        );
        assert_eq!(
            pushdown_support(&schema, &partition_cols, &or_expr),
            TableProviderFilterPushDown::Unsupported
        );
    }

    #[test]
    fn test_scan_pushdown_exprs_separates_partition_filters_for_listing() {
        let schema = pushdown_test_schema();
        let partition_cols = partition_cols();
        let partition_eq = col_lit("byteField", Operator::Eq, ScalarValue::Int8(Some(1)));
        let non_partition_eq = col_lit(
            "name",
            Operator::Eq,
            ScalarValue::Utf8(Some("Alice".to_string())),
        );
        let partition_in = Expr::InList(datafusion_expr::expr::InList::new(
            Box::new(Expr::Column(Column::from_name("byteField".to_string()))),
            vec![
                Expr::Literal(ScalarValue::Int8(Some(1)), None),
                Expr::Literal(ScalarValue::Int8(Some(2)), None),
            ],
            false,
        ));

        let (partition_exprs, all_exprs) = TableSnapshot::split_scan_pushdown_exprs_for_schema(
            &schema,
            &partition_cols,
            &[partition_eq.and(non_partition_eq), partition_in],
        );
        let partition_filters = exprs_to_filters(&partition_exprs);
        let all_filters = exprs_to_filters(&all_exprs);

        let partition_fields = partition_filters
            .iter()
            .map(|(field, _, _)| field.as_str())
            .collect::<Vec<_>>();
        let all_fields = all_filters
            .iter()
            .map(|(field, _, _)| field.as_str())
            .collect::<Vec<_>>();

        assert_eq!(partition_fields, ["byteField", "byteField"]);
        assert_eq!(all_fields, ["byteField", "name", "byteField"]);
    }

    #[test]
    fn test_read_options_for_hudi_exec_strips_dropped_partition_filters() {
        let hudi_configs = HudiConfigs::new([
            (HudiTableConfig::DropsPartitionFields, "true"),
            (HudiTableConfig::PartitionFields, "region,country"),
        ]);
        let read_options = ReadOptions::new()
            .with_filters([
                ("region", "=", "us"),
                ("amount", ">", "10"),
                ("txns.country", "=", "ca"),
            ])
            .unwrap()
            .with_projection(["txn_id", "amount"]);

        let actual = TableSnapshot::read_options_for_hudi_exec(&hudi_configs, &read_options);

        assert_eq!(actual.filters.len(), 1);
        assert_eq!(actual.filters[0].field, "amount");
        assert_eq!(actual.projection, read_options.projection);
        assert_eq!(actual.hudi_options, read_options.hudi_options);
    }

    /// Repeated scans with the same pushdown filters reuse the resolved file
    /// slices and produce the same plan; a different filter set resolves and
    /// caches its own entry.
    #[tokio::test]
    async fn test_scan_reuses_cached_file_slices_per_filter_set() {
        use datafusion::physical_plan::displayable;

        let hudi = TableSnapshot::new_with_options(
            V6SimplekeygenNonhivestyle.url_to_mor_parquet().as_str(),
            empty_options(),
        )
        .await
        .unwrap();
        let ctx = SessionContext::new();
        let state = ctx.state();

        assert_eq!(hudi.file_slice_cache_len().await, 0);
        let first = hudi.scan(&state, None, &[], None).await.unwrap();
        assert_eq!(hudi.file_slice_cache_len().await, 1);

        let second = hudi.scan(&state, None, &[], None).await.unwrap();
        let cached = hudi.get_file_slices_cached(&[]).await.unwrap();
        for plan in [&first, &second] {
            let exec = plan.downcast_ref::<HudiScanExec>().unwrap();
            assert!(Arc::ptr_eq(exec.file_slices(), &cached));
        }
        assert_eq!(
            hudi.file_slice_cache_len().await,
            1,
            "an identical scan must reuse the cached slices"
        );
        let first_plan = displayable(first.as_ref()).indent(true).to_string();
        assert_eq!(
            first_plan,
            displayable(second.as_ref()).indent(true).to_string(),
            "cached slices must produce the same plan as freshly resolved ones"
        );

        let filter = col_lit("id", Operator::Gt, ScalarValue::Int32(Some(1)));
        hudi.scan(&state, None, &[filter], None).await.unwrap();
        assert_eq!(
            hudi.file_slice_cache_len().await,
            2,
            "a different pushdown filter set is its own cache entry"
        );

        // The scan must actually consume the cached entry, not just insert
        // under the same key: replace the unfiltered entry with an empty
        // sentinel and the planned scan must change shape.
        hudi.file_slice_cache
            .lock()
            .await
            .entries
            .insert(vec![], Arc::new(vec![]));
        let seeded = hudi.scan(&state, None, &[], None).await.unwrap();
        assert_ne!(
            first_plan,
            displayable(seeded.as_ref()).indent(true).to_string(),
            "a scan must plan from the cached slices"
        );
    }

    /// A table that does not populate meta fields declares no meta fields, so an
    /// unprojected scan of its base-only slices yields the declared schema on
    /// both scan paths, although its base files carry the meta fields.
    #[tokio::test]
    async fn test_unprojected_scan_of_a_table_without_meta_fields_yields_the_declared_schema() {
        use datafusion::physical_plan::collect;
        use hudi_test::SampleTable::V6SimplekeygenHivestyleNoMetafields;

        let table = V6SimplekeygenHivestyleNoMetafields;
        for (url, through_hudi_exec) in [
            (table.url_to_mor_parquet(), true),
            (table.url_to_cow(), false),
        ] {
            let hudi = HudiDataSource::new(url.as_str()).await.unwrap();
            let slices = hudi.snapshot().get_file_slices_cached(&[]).await.unwrap();
            assert!(slices.iter().all(|s| !s.has_log_file()), "{url}");

            let declared = hudi.schema();
            let ctx = SessionContext::new();
            let plan = hudi.scan(&ctx.state(), None, &[], None).await.unwrap();
            assert_eq!(
                plan.downcast_ref::<HudiScanExec>().is_some(),
                through_hudi_exec,
                "{url}"
            );
            let batches = collect(plan, ctx.task_ctx()).await.unwrap();
            for batch in &batches {
                assert_eq!(batch.schema().fields(), declared.fields(), "{url}");
            }
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(rows, 4, "{url}");
            assert!(
                !declared
                    .fields()
                    .iter()
                    .any(|f| f.name().starts_with("_hoodie_")),
                "{url}"
            );
        }
    }

    #[tokio::test]
    async fn test_file_slice_cache_drops_oldest_entry_at_capacity() {
        let hudi = TableSnapshot::new_with_options(
            V6SimplekeygenNonhivestyle.url_to_mor_parquet().as_str(),
            empty_options(),
        )
        .await
        .unwrap();
        let id_gt = |i: usize| vec![("id".to_string(), ">".to_string(), i.to_string())];

        hudi.get_file_slices_cached(&[]).await.unwrap();
        for i in 0..FILE_SLICE_CACHE_CAPACITY {
            hudi.get_file_slices_cached(&id_gt(i)).await.unwrap();
        }

        let cache = hudi.file_slice_cache.lock().await;
        assert_eq!(cache.entries.len(), FILE_SLICE_CACHE_CAPACITY);
        assert_eq!(cache.insertion_order.len(), FILE_SLICE_CACHE_CAPACITY);
        assert!(
            !cache.entries.contains_key(&vec![]),
            "the oldest entry is dropped once the cache is full"
        );
        assert!(
            cache
                .entries
                .contains_key(&id_gt(FILE_SLICE_CACHE_CAPACITY - 1))
        );
    }

    #[tokio::test]
    async fn test_scan_hudi_keeps_inexact_non_partition_filters() {
        let hudi = TableSnapshot::new_with_options(
            V6SimplekeygenNonhivestyle.url_to_mor_parquet().as_str(),
            empty_options(),
        )
        .await
        .unwrap();
        let read_options = hudi
            .scan_read_options(
                vec![("id".to_string(), ">".to_string(), "1".to_string())],
                false,
            )
            .unwrap();
        let flat_slices = hudi.table.get_file_slices(&read_options).await.unwrap();

        let plan = hudi
            .scan_hudi(
                None,
                None,
                1,
                Arc::new(flat_slices),
                read_options,
                VariantScan::default(),
            )
            .await
            .unwrap();
        let exec = plan
            .downcast_ref::<HudiScanExec>()
            .expect("MOR snapshot scan should use HudiScanExec");

        assert_eq!(exec.read_options().filters.len(), 1);
        let filter = &exec.read_options().filters[0];
        assert_eq!(filter.field, "id");
        assert_eq!(filter.values, vec!["1".to_string()]);
    }

    /// A scan memory budget lowers the plan's slice concurrency; without one the
    /// configured ceiling stands.
    ///
    /// This asserts the wiring, not the arithmetic — `slices_in_flight` has its
    /// own tests. The wiring is what needs a test of its own: it is one call in
    /// `scan_hudi`, it compiles fine when absent, and the derivation it feeds
    /// looks correct in isolation either way. It went missing once already.
    ///
    /// `HudiScanExec`'s verbose display carries the value, so this reads the
    /// plan the planner actually built rather than a field.
    #[tokio::test]
    async fn a_scan_memory_budget_lowers_the_planned_slice_concurrency() {
        use datafusion::physical_plan::displayable;

        async fn planned_concurrency(options: Vec<(&str, &str)>) -> String {
            let hudi = TableSnapshot::new_with_options(
                V6SimplekeygenNonhivestyle.url_to_mor_parquet().as_str(),
                options,
            )
            .await
            .unwrap();
            let ctx = SessionContext::new();
            let state = ctx.state();
            let plan = hudi.scan(&state, None, &[], None).await.unwrap();
            displayable(plan.as_ref())
                .set_show_schema(false)
                .indent(true)
                .to_string()
        }

        let unbounded = planned_concurrency(vec![]).await;
        assert!(
            unbounded.contains("file_slice_read_concurrency=4"),
            "the default ceiling should stand with no budget: {unbounded}"
        );

        // 1 MiB cannot fit even one slice's estimate, so admission floors at 1.
        let bounded =
            planned_concurrency(vec![("hoodie.read.scan.max.memory.size", "1048576")]).await;
        assert!(
            bounded.contains("file_slice_read_concurrency=1"),
            "a 1 MiB budget must lower the fan-out to 1: {bounded}"
        );
    }

    /// Row-filter pushdown on the parquet scan is governed by the session's
    /// parquet options: off by default (the filter stays a `FilterExec` above
    /// the scan), swallowed into the scan when the session enables it, and in
    /// both modes the scan predicate carries each conjunct once.
    ///
    /// `reorder_filters` and `enable_page_index` ride the same
    /// `TableParquetOptions` and are not plan-visible, so only the pushdown
    /// flag is pinned here.
    #[tokio::test]
    async fn test_scan_parquet_row_filter_pushdown_follows_session_config() {
        use datafusion::physical_plan::displayable;
        use datafusion::prelude::SessionConfig;

        async fn filtered_cow_plan(pushdown_filters: Option<bool>) -> String {
            let mut config = SessionConfig::new();
            if let Some(enabled) = pushdown_filters {
                config.options_mut().execution.parquet.pushdown_filters = enabled;
                config.options_mut().execution.parquet.reorder_filters = enabled;
            }
            let ctx = SessionContext::new_with_config(config);
            let hudi = HudiDataSource::new(V6Nonpartitioned.path_to_cow().as_str())
                .await
                .unwrap();
            ctx.register_table("t", Arc::new(hudi)).unwrap();
            let df = ctx.sql("SELECT id FROM t WHERE id > 1").await.unwrap();
            let plan = df.create_physical_plan().await.unwrap();
            displayable(plan.as_ref())
                .set_show_schema(false)
                .indent(true)
                .to_string()
        }

        fn scan_predicate(plan: &str) -> Option<&str> {
            plan.split(", predicate=")
                .nth(1)?
                .split(", pruning_predicate=")
                .next()
        }

        let default_plan = filtered_cow_plan(None).await;
        assert!(
            default_plan.contains("FilterExec"),
            "with default session config the filter must stay above the scan: {default_plan}"
        );
        assert_eq!(
            scan_predicate(&default_plan),
            Some("id@5 > 1"),
            "the scan predicate must carry the conjunct once for stats pruning: {default_plan}"
        );

        let pushdown_plan = filtered_cow_plan(Some(true)).await;
        assert!(
            !pushdown_plan.contains("FilterExec"),
            "with pushdown_filters=true the filter must move into the scan: {pushdown_plan}"
        );
        assert_eq!(
            scan_predicate(&pushdown_plan),
            Some("id@5 > 1"),
            "the scan predicate must carry the conjunct once: {pushdown_plan}"
        );
    }

    fn scan_statistics(plan: &Arc<dyn ExecutionPlan>) -> Arc<Statistics> {
        use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

        StatisticsContext::new()
            .compute(plan.as_ref(), &StatisticsArgs::new())
            .unwrap()
    }

    /// The scan's statistics against the table's own data: what the metadata
    /// table records must hold for the rows a query reads.
    #[tokio::test]
    async fn test_scan_parquet_statistics_come_from_column_stats_and_stay_inexact() {
        use hudi_test::SampleTable::V9TxnsSimpleMeta;

        let ctx = SessionContext::new();
        let hudi = TableSnapshot::new_with_options(
            V9TxnsSimpleMeta.url_to_cow().as_str(),
            empty_options(),
        )
        .await
        .unwrap();
        let schema = hudi.schema();
        ctx.register_table("t", Arc::new(hudi)).unwrap();

        let plan = ctx
            .sql("SELECT * FROM t")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let statistics = scan_statistics(&plan);

        let count = ctx.sql("SELECT count(*) FROM t").await.unwrap();
        let count = count.collect().await.unwrap();
        let count = ScalarValue::try_from_array(count[0].column(0), 0).unwrap();
        assert_eq!(
            ScalarValue::from(*statistics.num_rows.get_value().unwrap() as i64),
            count
        );
        assert!(matches!(statistics.num_rows, Precision::Inexact(_)));

        let mut bounded_columns = 0;
        for (field, column) in schema.fields().iter().zip(&statistics.column_statistics) {
            assert!(!matches!(column.min_value, Precision::Exact(_)));
            assert!(!matches!(column.max_value, Precision::Exact(_)));
            assert!(!matches!(column.null_count, Precision::Exact(_)));
            let (Some(min), Some(max)) =
                (column.min_value.get_value(), column.max_value.get_value())
            else {
                continue;
            };
            let name = field.name();
            let actual = ctx
                .sql(&format!(
                    "SELECT min(\"{name}\"), max(\"{name}\"), count(*) - count(\"{name}\") FROM t"
                ))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let scalar = |i: usize| ScalarValue::try_from_array(actual[0].column(i), 0).unwrap();
            assert_eq!(min, &scalar(0), "min of {name}");
            assert_eq!(max, &scalar(1), "max of {name}");
            assert_eq!(
                ScalarValue::from(*column.null_count.get_value().unwrap() as i64),
                scalar(2),
                "null count of {name}"
            );
            assert!(
                column.byte_size.get_value().is_some(),
                "byte size of {name}"
            );
            bounded_columns += 1;
        }
        assert!(bounded_columns > 0);
    }

    /// The rows `sql` returns in `ctx`, formatted for comparison.
    async fn query_rows(ctx: &SessionContext, sql: &str) -> String {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        datafusion::arrow::util::pretty::pretty_format_batches(&batches)
            .unwrap()
            .to_string()
    }

    /// A session that reads no statistics, so its scans filter every row.
    fn session_without_statistics() -> SessionContext {
        use datafusion::prelude::SessionConfig;

        SessionContext::new_with_config(SessionConfig::new().with_collect_statistics(false))
    }

    /// The statistics are inexact, so results must not depend on them even when
    /// they are wrong. Seeds bounds that rule out every row: a change that
    /// prunes on them, by marking them exact or through a DataFusion version
    /// that prunes on inexact bounds, drops rows here.
    #[tokio::test]
    async fn test_scan_parquet_results_do_not_depend_on_inexact_file_statistics() {
        use hudi_test::SampleTable::V9TxnsSimpleMeta;

        let url = V9TxnsSimpleMeta.url_to_cow();
        let hudi = TableSnapshot::new_with_options(url.as_str(), empty_options())
            .await
            .unwrap();
        let schema = hudi.schema();
        let txn_ts = schema.index_of("txn_ts").unwrap();
        let txn_id = schema.index_of("txn_id").unwrap();
        let above_every_txn_id = ScalarValue::Utf8(Some("~~~~".to_string()))
            .cast_to(schema.field(txn_id).data_type())
            .unwrap();
        let slices = hudi.get_file_slices_cached(&[]).await.unwrap();
        {
            let mut cache = hudi.base_file_statistics.lock().await;
            for slice in slices.iter() {
                let mut statistics = Statistics::new_unknown(&schema);
                statistics.num_rows = Precision::Inexact(1);
                statistics.column_statistics[txn_ts] = ColumnStatistics {
                    null_count: Precision::Inexact(0),
                    min_value: Precision::Inexact(ScalarValue::Int64(Some(i64::MAX - 1))),
                    max_value: Precision::Inexact(ScalarValue::Int64(Some(i64::MAX))),
                    ..ColumnStatistics::new_unknown()
                };
                statistics.column_statistics[txn_id] = ColumnStatistics {
                    null_count: Precision::Inexact(0),
                    min_value: Precision::Inexact(above_every_txn_id.clone()),
                    max_value: Precision::Inexact(above_every_txn_id.clone()),
                    ..ColumnStatistics::new_unknown()
                };
                let path = slice.base_file_relative_path().unwrap().unwrap();
                cache.files.insert(path, Some(Arc::new(statistics)));
            }
        }
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(hudi)).unwrap();
        let plan = ctx
            .sql("SELECT * FROM t")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        assert_eq!(
            scan_statistics(&plan).column_statistics[txn_ts].min_value,
            Precision::Inexact(ScalarValue::Int64(Some(i64::MAX - 1))),
            "the scan must carry the seeded statistics"
        );

        let unseeded = session_without_statistics();
        let provider = TableSnapshot::new_with_options(url.as_str(), empty_options())
            .await
            .unwrap();
        unseeded.register_table("t", Arc::new(provider)).unwrap();
        for sql in [
            "SELECT count(*) FROM t",
            "SELECT txn_id FROM t WHERE txn_ts >= 1700800000000 ORDER BY txn_id",
            "SELECT txn_id FROM t WHERE txn_ts < 1800000000000 ORDER BY txn_id",
            "SELECT txn_id FROM t WHERE txn_id = 'TXN-001'",
            "SELECT txn_id FROM t WHERE txn_id < 'TXN-003' ORDER BY txn_id",
            "SELECT count(*) FROM t WHERE txn_id IS NOT NULL",
        ] {
            let expected = query_rows(&unseeded, sql).await;
            assert!(expected.lines().count() > 4, "{sql} must return rows");
            assert_eq!(query_rows(&ctx, sql).await, expected, "{sql}");
        }
    }

    /// Long string values that the parquet writer truncates in its statistics.
    fn long_notes() -> [String; 3] {
        [
            format!("{}1", "b".repeat(100)),
            format!("{}z", "m".repeat(80)),
            format!("{}9", "y".repeat(70)),
        ]
    }

    /// Creates a COW table partitioned by `city` and appends `rows` of
    /// (id, city, note) to it.
    async fn create_city_table(base_uri: &str, rows: &[(&str, &str, &str)]) {
        let mut table = hudi_core::table::Table::create(base_uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table.append([city_batch(rows)]).await.unwrap();
    }

    fn city_batch(rows: &[(&str, &str, &str)]) -> arrow_array::RecordBatch {
        use arrow_array::StringArray;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("note", DataType::Utf8, false),
        ]));
        let column = |i: usize| -> ArrayRef {
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|row| [row.0, row.1, row.2][i])
                    .collect::<Vec<_>>(),
            ))
        };
        arrow_array::RecordBatch::try_new(schema, vec![column(0), column(1), column(2)]).unwrap()
    }

    /// The `SELECT *` plan of the table registered as `t` in `ctx`, filtered by
    /// `predicate` when given.
    async fn scan_plan(ctx: &SessionContext, predicate: Option<&str>) -> Arc<dyn ExecutionPlan> {
        let sql = match predicate {
            Some(predicate) => format!("SELECT * FROM t WHERE {predicate}"),
            None => "SELECT * FROM t".to_string(),
        };
        let plan = ctx
            .sql(&sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        // The statistics of the scan itself, not of a filter above it.
        let mut node = plan;
        while node.downcast_ref::<DataSourceExec>().is_none() {
            let child = Arc::clone(node.children()[0]);
            node = child;
        }
        node
    }

    /// A table written by this crate truncates the bounds of long strings: the
    /// scan's bounds then differ from the values, and every predicate on the
    /// column still returns the matching rows.
    #[tokio::test]
    async fn test_scan_parquet_with_truncated_string_bounds_returns_the_same_rows() {
        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let notes = long_notes();
        create_city_table(
            base_uri,
            &[
                ("a", "sf", &notes[0]),
                ("b", "sf", &notes[1]),
                ("c", "sf", &notes[2]),
            ],
        )
        .await;
        let ctx = SessionContext::new();
        let hudi = TableSnapshot::new_with_options(base_uri, empty_options())
            .await
            .unwrap();
        let note = hudi.schema().index_of("note").unwrap();
        ctx.register_table("t", Arc::new(hudi)).unwrap();
        let statistics = scan_statistics(&scan_plan(&ctx, None).await);
        let max = statistics.column_statistics[note].max_value.get_value();
        let max = max
            .expect("note has bounds")
            .cast_to(&DataType::Utf8)
            .unwrap();
        assert_ne!(max, ScalarValue::Utf8(Some(notes[2].clone())), "truncated");

        let unfiltered = session_without_statistics();
        let provider = TableSnapshot::new_with_options(base_uri, empty_options())
            .await
            .unwrap();
        unfiltered.register_table("t", Arc::new(provider)).unwrap();
        for predicate in [
            format!("note = '{}'", notes[2]),
            format!("note >= '{}'", notes[2]),
            format!("note <= '{}'", notes[0]),
            format!("note > '{}'", &notes[2][..64]),
        ] {
            let sql = format!("SELECT id FROM t WHERE {predicate} ORDER BY id");
            let expected = query_rows(&unfiltered, &sql).await;
            assert!(expected.lines().count() > 4, "{predicate} must return rows");
            assert_eq!(query_rows(&ctx, &sql).await, expected, "{predicate}");
        }
    }

    /// Overwrites the data files of the metadata table's `column_stats`
    /// partition, which fails every read of base file statistics, and returns
    /// what to restore.
    fn break_column_stats(base_uri: &str) -> Vec<(std::path::PathBuf, Vec<u8>)> {
        let dir = Path::new(base_uri).join(".hoodie/metadata/column_stats");
        let mut originals = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            if name.contains(".log.") || name.ends_with(".hfile") {
                originals.push((path.clone(), std::fs::read(&path).unwrap()));
                std::fs::write(&path, b"not a metadata table file").unwrap();
            }
        }
        assert!(!originals.is_empty());
        originals
    }

    /// A scan with a new pushdown filter set takes the statistics of base
    /// files an earlier scan read from the cache, without reading the metadata
    /// table again.
    #[tokio::test]
    async fn test_scan_parquet_reads_base_file_statistics_once_per_file() {
        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        create_city_table(base_uri, &[("a", "sf", "x"), ("b", "ny", "y")]).await;
        let ctx = SessionContext::new();
        let hudi = Arc::new(
            TableSnapshot::new_with_options(base_uri, empty_options())
                .await
                .unwrap(),
        );
        ctx.register_table("t", hudi.clone()).unwrap();
        assert!(!has_no_bounds(&scan_statistics(
            &scan_plan(&ctx, None).await
        )));
        assert_eq!(hudi.base_file_statistics.lock().await.files.len(), 2);

        break_column_stats(base_uri);
        let statistics = scan_statistics(&scan_plan(&ctx, Some("city = 'sf'")).await);
        assert_eq!(statistics.num_rows, Precision::Inexact(1));
        assert!(!has_no_bounds(&statistics));
    }

    /// A failed read of the metadata table leaves the scan without statistics
    /// and is not remembered: the next scan reads again.
    #[tokio::test]
    async fn test_scan_parquet_retries_base_file_statistics_after_a_failed_read() {
        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        create_city_table(base_uri, &[("a", "sf", "x"), ("b", "ny", "y")]).await;
        let ctx = SessionContext::new();
        let hudi = Arc::new(
            TableSnapshot::new_with_options(base_uri, empty_options())
                .await
                .unwrap(),
        );
        ctx.register_table("t", hudi.clone()).unwrap();

        let originals = break_column_stats(base_uri);
        assert!(has_no_bounds(&scan_statistics(
            &scan_plan(&ctx, None).await
        )));
        assert_eq!(
            query_rows(&ctx, "SELECT count(*) AS n FROM t")
                .await
                .lines()
                .nth(3),
            Some("| 2 |")
        );
        {
            let cache = hudi.base_file_statistics.lock().await;
            assert!(!cache.unavailable);
            assert!(cache.files.is_empty());
        }

        for (path, original) in originals {
            std::fs::write(path, original).unwrap();
        }
        assert!(!has_no_bounds(&scan_statistics(
            &scan_plan(&ctx, None).await
        )));
    }

    /// A metadata table compacted past the provider's snapshot cannot be read
    /// as of it: the scan falls back to no statistics and reads the snapshot's
    /// rows.
    #[tokio::test]
    async fn test_scan_parquet_without_statistics_once_the_metadata_table_moved_past_the_snapshot()
    {
        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        create_city_table(base_uri, &[("a", "sf", "x")]).await;
        let ctx = SessionContext::new();
        let hudi = Arc::new(
            TableSnapshot::new_with_options(base_uri, empty_options())
                .await
                .unwrap(),
        );
        // Listed before the metadata table moves, as by an earlier query.
        let slices = hudi.get_file_slices_cached(&[]).await.unwrap();
        ctx.register_table("t", hudi.clone()).unwrap();

        let mut writer = hudi_core::table::Table::new_with_options(
            base_uri,
            [("hoodie.metadata.compact.max.delta.commits", "1")],
        )
        .await
        .unwrap();
        writer
            .append([city_batch(&[("b", "ny", "y")])])
            .await
            .unwrap();
        writer
            .append([city_batch(&[("c", "la", "z")])])
            .await
            .unwrap();

        assert!(has_no_bounds(&scan_statistics(
            &scan_plan(&ctx, None).await
        )));
        assert!(hudi.table.base_file_column_stats_configured().unwrap());
        assert!(hudi.base_file_statistics.lock().await.unavailable);
        assert!(hudi.base_file_statistics_cached(&slices).await.is_none());
        assert_eq!(
            query_rows(&ctx, "SELECT id FROM t").await,
            query_rows(&session_with_rows(&[("a", "sf", "x")]), "SELECT id FROM t").await
        );
    }

    /// Each base file carries its own statistics, whichever scan group it
    /// lands in: partitions of different sizes and bounds, planned in one group
    /// and in uneven groups.
    #[tokio::test]
    async fn test_scan_parquet_attaches_statistics_to_their_own_base_file() {
        use datafusion::datasource::physical_plan::FileScanConfig;

        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        create_city_table(
            base_uri,
            &[
                ("a", "la", "a1"),
                ("b", "ny", "b1"),
                ("c", "ny", "b2"),
                ("d", "sf", "c1"),
                ("e", "sf", "c2"),
                ("f", "sf", "c3"),
            ],
        )
        .await;
        for input_partitions in ["1", "2"] {
            let hudi = TableSnapshot::new_with_options(
                base_uri,
                [(InputPartitions.as_ref(), input_partitions)],
            )
            .await
            .unwrap();
            let note = hudi.schema().index_of("note").unwrap();
            let ctx = SessionContext::new();
            ctx.register_table("t", Arc::new(hudi)).unwrap();
            let plan = scan_plan(&ctx, None).await;
            let config = plan
                .downcast_ref::<DataSourceExec>()
                .unwrap()
                .data_source()
                .downcast_ref::<FileScanConfig>()
                .unwrap();
            let mut seen = Vec::new();
            for file in config.file_groups.iter().flat_map(|group| group.iter()) {
                let path = file.object_meta.location.as_ref();
                let city = ["la", "ny", "sf"]
                    .into_iter()
                    .find(|city| path.contains(&format!("city={city}/")))
                    .unwrap();
                let (rows, min, max) = match city {
                    "la" => (1, "a1", "a1"),
                    "ny" => (2, "b1", "b2"),
                    _ => (3, "c1", "c3"),
                };
                let statistics = file.statistics.as_ref().expect("every file has statistics");
                let bound = |value: &Precision<ScalarValue>| {
                    value.get_value().unwrap().cast_to(&DataType::Utf8).unwrap()
                };
                let column = &statistics.column_statistics[note];
                assert_eq!(statistics.num_rows, Precision::Inexact(rows), "{city}");
                assert_eq!(bound(&column.min_value), ScalarValue::from(min), "{city}");
                assert_eq!(bound(&column.max_value), ScalarValue::from(max), "{city}");
                seen.push(city);
            }
            seen.sort_unstable();
            assert_eq!(
                seen,
                ["la", "ny", "sf"],
                "{input_partitions} input partitions"
            );
        }
    }

    /// A session with `rows` registered as the in-memory table `t`.
    fn session_with_rows(rows: &[(&str, &str, &str)]) -> SessionContext {
        let ctx = SessionContext::new();
        ctx.register_batch("t", city_batch(rows)).unwrap();
        ctx
    }

    /// In read-optimized mode a scan group can hold only log-only slices, and
    /// so no files: the scan's statistics still add up the other groups.
    #[tokio::test]
    async fn test_scan_parquet_statistics_skip_groups_without_base_files() {
        use hudi_test::SampleTable::V9TxnsSimpleMeta;

        let url = V9TxnsSimpleMeta.url_to_cow();
        let mut slices = TableSnapshot::new_with_options(url.as_str(), empty_options())
            .await
            .unwrap()
            .get_file_slices_cached(&[])
            .await
            .unwrap()
            .to_vec();
        let base_files = slices.len();
        slices.insert(
            0,
            FileSlice::new_log_only(
                "log-only".to_string(),
                "20260101000000000".to_string(),
                slices[0].partition_path.clone(),
            ),
        );
        // One slice per group, so the log-only slice is a group of its own.
        let input_partitions = slices.len().to_string();
        let hudi = TableSnapshot::new_with_options(
            url.as_str(),
            [(InputPartitions.as_ref(), input_partitions.as_str())],
        )
        .await
        .unwrap();
        let state = SessionContext::new().state();
        let mut statistics = Vec::new();
        for slices in [&slices[..], &slices[1..]] {
            let plan = hudi.scan_parquet(&state, None, None, slices).await;
            statistics.push(scan_statistics(&plan.unwrap()));
        }
        assert!(base_files > 1);
        assert!(matches!(statistics[0].num_rows, Precision::Inexact(n) if n > 0));
        assert!(!has_no_bounds(&statistics[0]));
        assert_eq!(
            statistics[0], statistics[1],
            "the log-only slice adds nothing"
        );
    }

    /// A column added after the base files were written has no record for
    /// them: the scan claims nothing about it and keeps the other columns'.
    #[tokio::test]
    async fn test_scan_parquet_statistics_of_a_column_added_after_the_base_files() {
        let url = QuickstartTripsTable::MorEvoAddCol.url_to_mor_avro();
        let hudi = TableSnapshot::new_with_options(
            url.as_str(),
            [(UseReadOptimizedMode.as_ref(), "true")],
        )
        .await
        .unwrap();
        let schema = hudi.schema();
        let extra = schema.index_of("extra").unwrap();
        let key = schema.index_of("key").unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(hudi)).unwrap();
        let statistics = scan_statistics(&scan_plan(&ctx, None).await);
        assert_eq!(statistics.num_rows, Precision::Inexact(4));
        assert_eq!(
            statistics.column_statistics[extra].min_value,
            Precision::Absent
        );
        assert_eq!(
            statistics.column_statistics[extra].max_value,
            Precision::Absent
        );
        assert!(
            statistics.column_statistics[key]
                .min_value
                .get_value()
                .is_some()
        );
        assert_eq!(
            query_rows(&ctx, "SELECT count(*) AS n FROM t WHERE extra IS NULL")
                .await
                .lines()
                .nth(3),
            Some("| 4 |")
        );
    }

    /// The scan's statistics for `SELECT *` over the COW table at `url`.
    async fn cow_scan_statistics(ctx: &SessionContext, url: &Url) -> Arc<Statistics> {
        let hudi = TableSnapshot::new_with_options(url.as_str(), empty_options())
            .await
            .unwrap();
        ctx.register_table("t", Arc::new(hudi)).unwrap();
        let plan = ctx
            .sql("SELECT * FROM t")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        scan_statistics(&plan)
    }

    fn has_no_bounds(statistics: &Statistics) -> bool {
        statistics.column_statistics.iter().all(|column| {
            column.min_value == Precision::Absent && column.max_value == Precision::Absent
        })
    }

    #[tokio::test]
    async fn test_scan_parquet_without_column_stats_keeps_the_table_estimate() {
        let ctx = SessionContext::new();
        let statistics = cow_scan_statistics(&ctx, &V6Nonpartitioned.url_to_cow()).await;
        assert!(has_no_bounds(&statistics));
    }

    #[tokio::test]
    async fn test_scan_parquet_with_column_stats_disabled_uses_the_table_estimate() {
        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let mut table = HudiTable::create(base_uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_column_stats_enabled(false)
            .create()
            .await
            .unwrap();
        table
            .append([city_batch(&[("a", "sf", "x")])])
            .await
            .unwrap();

        let hudi = TableSnapshot::new_with_options(base_uri, empty_options())
            .await
            .unwrap();
        assert!(hudi.table.is_metadata_table_enabled());
        assert!(!hudi.table.base_file_column_stats_configured().unwrap());
        let estimate = hudi.cached_stats.as_ref().unwrap();
        let slices = hudi.get_file_slices_cached(&[]).await.unwrap();
        let state = SessionContext::new().state();
        hudi.table.register_storage(state.runtime_env().clone());
        // An empty first scan does not need a lookup or a table-wide estimate.
        assert!(matches!(
            hudi.base_file_statistics_cached(&[]).await,
            Some(stats) if stats.is_empty()
        ));
        for _ in 0..2 {
            let plan = hudi
                .scan_parquet(&state, None, None, &slices)
                .await
                .unwrap();
            let statistics = scan_statistics(&plan);
            assert_eq!(statistics.num_rows, estimate.num_rows);
            assert!(has_no_bounds(&statistics));
        }
        let cache = hudi.base_file_statistics.lock().await;
        assert!(cache.unavailable);
        assert!(cache.files.is_empty());
    }

    #[tokio::test]
    async fn test_scan_parquet_column_stats_follow_the_session_collect_statistics() {
        use datafusion::prelude::SessionConfig;
        use hudi_test::SampleTable::V9TxnsSimpleMeta;

        let url = V9TxnsSimpleMeta.url_to_cow();
        let collecting = SessionContext::new();
        let statistics = cow_scan_statistics(&collecting, &url).await;
        assert!(!has_no_bounds(&statistics));

        let not_collecting =
            SessionContext::new_with_config(SessionConfig::new().with_collect_statistics(false));
        let statistics = cow_scan_statistics(&not_collecting, &url).await;
        assert!(has_no_bounds(&statistics));
        assert!(statistics.num_rows.get_value().is_some());
    }

    #[test]
    fn test_base_file_statistics_needs_a_row_count() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8View, true),
        ]);
        assert!(base_file_statistics(&schema, &HashMap::new()).is_none());

        // Only `name` is indexed: `id` is sized from its width, and nothing
        // is claimed about its values.
        let name = BaseFileColumnStats {
            min_value: Some(Arc::new(arrow_array::StringArray::from(vec!["a"]))),
            max_value: None,
            value_count: 10,
            null_count: 2,
            total_uncompressed_size: 123,
        };
        let columns = HashMap::from([("name".to_string(), name)]);
        let statistics = base_file_statistics(&schema, &columns).unwrap();
        assert_eq!(statistics.num_rows, Precision::Inexact(10));
        assert_eq!(statistics.total_byte_size, Precision::Absent);
        let id = &statistics.column_statistics[0];
        assert_eq!(id.byte_size, Precision::Inexact(80));
        assert_eq!(id.min_value, Precision::Absent);
        assert_eq!(id.null_count, Precision::Absent);
        let name = &statistics.column_statistics[1];
        assert_eq!(
            name.min_value,
            Precision::Inexact(ScalarValue::Utf8View(Some("a".to_string())))
        );
        assert_eq!(name.max_value, Precision::Absent);
        assert_eq!(name.null_count, Precision::Inexact(2));
        assert_eq!(name.byte_size, Precision::Inexact(123));
    }

    #[tokio::test]
    async fn test_scan_parquet_reads_footers_through_the_session_metadata_cache() {
        let ctx = SessionContext::new();
        let hudi = TableSnapshot::new_with_options(
            V6Nonpartitioned.url_to_cow().as_str(),
            empty_options(),
        )
        .await
        .unwrap();
        let base_files = hudi.get_file_slices_cached(&[]).await.unwrap().len();
        ctx.register_table("t", Arc::new(hudi)).unwrap();
        let metadata_cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
        assert!(metadata_cache.is_empty());

        let mut rows = Vec::new();
        for _ in 0..2 {
            let batches = ctx
                .sql("SELECT id FROM t WHERE id > 2")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            rows.push(batches.iter().map(|b| b.num_rows()).sum::<usize>());
            assert_eq!(
                metadata_cache.len(),
                base_files,
                "each base file's footer is cached once"
            );
        }
        let hits: usize = metadata_cache
            .list_entries()
            .values()
            .map(|entry| entry.hits)
            .sum();
        assert!(hits >= base_files, "the second scan reads cached footers");
        assert!(rows[0] > 0);
        assert_eq!(rows[0], rows[1], "a cached footer reads the same rows");
    }

    /// The cached footer leaves out the bloom filter and the page index, and
    /// keeps everything else the base file's footer holds.
    #[tokio::test]
    async fn test_scan_parquet_caches_footers_without_bloom_filter_or_page_index() {
        use crate::footer_cache::{BLOOM_FILTER_FOOTER_KEY, footer_cache_key};
        use datafusion::datasource::physical_plan::parquet::metadata::CachedParquetMetaData;
        use datafusion::object_store::path::Path as ObjectPath;
        use datafusion::parquet::file::metadata::KeyValue;
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
        use datafusion::prelude::SessionConfig;

        let mut config = SessionConfig::new();
        config.options_mut().execution.parquet.enable_page_index = true;
        let ctx = SessionContext::new_with_config(config);
        let hudi = TableSnapshot::new_with_options(
            V6Nonpartitioned.url_to_cow().as_str(),
            empty_options(),
        )
        .await
        .unwrap();
        let base_url = hudi.table.base_url();
        let store_url = ObjectStoreUrl::parse(get_scheme_authority(&base_url)).unwrap();
        let slices = hudi.get_file_slices_cached(&[]).await.unwrap();
        ctx.register_table("t", Arc::new(hudi)).unwrap();
        ctx.sql("SELECT id FROM t WHERE id > 2")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let metadata_cache = ctx.runtime_env().cache_manager.get_file_metadata_cache();
        assert!(!slices.is_empty());
        for slice in slices.iter() {
            let relative_path = slice.base_file_relative_path().unwrap().unwrap();
            let url = join_url_segments(&base_url, &[relative_path.as_str()]).unwrap();
            let key = footer_cache_key(&store_url, &ObjectPath::from(url.path()));
            let entry = metadata_cache.get(&key).unwrap();
            let cached = entry
                .file_metadata
                .as_any()
                .downcast_ref::<CachedParquetMetaData>()
                .unwrap()
                .parquet_metadata();
            let file = std::fs::File::open(url.to_file_path().unwrap()).unwrap();
            let footer = SerializedFileReader::new(file).unwrap().metadata().clone();

            let keys = |key_values: Option<&Vec<KeyValue>>| {
                key_values
                    .unwrap()
                    .iter()
                    .map(|key_value| key_value.key.clone())
                    .collect::<Vec<_>>()
            };
            let mut expected_keys = keys(footer.file_metadata().key_value_metadata());
            assert!(
                expected_keys
                    .iter()
                    .any(|key| key == BLOOM_FILTER_FOOTER_KEY)
            );
            expected_keys.retain(|key| key != BLOOM_FILTER_FOOTER_KEY);
            assert_eq!(
                keys(cached.file_metadata().key_value_metadata()),
                expected_keys
            );
            assert!(cached.column_index().is_none() && cached.offset_index().is_none());
            assert_eq!(cached.row_groups(), footer.row_groups());
            assert_eq!(
                cached.file_metadata().schema_descr(),
                footer.file_metadata().schema_descr()
            );
            assert!(cached.memory_size() < footer.memory_size() / 2);
        }
    }

    #[tokio::test]
    async fn test_scan_mor_snapshot_keeps_partition_and_non_partition_filters_for_hudi_exec() {
        let hudi = TableSnapshot::new_with_options(
            V6SimplekeygenNonhivestyle.url_to_mor_parquet().as_str(),
            empty_options(),
        )
        .await
        .unwrap();
        let partition_filter = col_lit("byteField", Operator::Eq, ScalarValue::Int32(Some(10)));
        let non_partition_filter = col_lit("id", Operator::Gt, ScalarValue::Int32(Some(1)));

        let filters =
            scan_hudi_exec_filter_triplets(&hudi, &[partition_filter, non_partition_filter]).await;

        assert_scan_filter(&filters, "byteField", "=", &["10"]);
        assert_scan_filter(&filters, "id", ">", &["1"]);
    }

    #[cfg(feature = "lance")]
    #[tokio::test]
    async fn test_scan_lance_keeps_partition_and_non_partition_filters_for_hudi_exec() {
        let hudi = TableSnapshot::new_with_options(
            V9LanceTxnsSimple.url_to_cow().as_str(),
            empty_options(),
        )
        .await
        .unwrap();
        let partition_filter = col_lit(
            "region",
            Operator::Eq,
            ScalarValue::Utf8(Some("us".to_string())),
        );
        let non_partition_filter = col_lit(
            "txn_id",
            Operator::Eq,
            ScalarValue::Utf8(Some("TXN-001".to_string())),
        );

        let filters =
            scan_hudi_exec_filter_triplets(&hudi, &[partition_filter, non_partition_filter]).await;

        assert_scan_filter(&filters, "region", "=", &["us"]);
        assert_scan_filter(&filters, "txn_id", "=", &["TXN-001"]);
    }

    /// Strings are view types by default and stay `Utf8` when the option or the
    /// session turns view types off.
    #[tokio::test]
    async fn string_columns_follow_the_sessions_view_type_setting() {
        let path = V6Nonpartitioned.path_to_cow();
        let by_default = HudiDataSource::new(&path).await.unwrap();
        assert_eq!(
            by_default
                .schema()
                .field_with_name("name")
                .unwrap()
                .data_type(),
            &DataType::Utf8View
        );
        assert_eq!(
            by_default
                .schema()
                .field_with_name("_hoodie_record_key")
                .unwrap()
                .data_type(),
            &DataType::Utf8View
        );

        let off = HudiDataSource::new_with_options(&path, [(SCHEMA_FORCE_VIEW_TYPES, "false")])
            .await
            .unwrap();
        assert_eq!(
            off.schema().field_with_name("name").unwrap().data_type(),
            &DataType::Utf8
        );
        let upper = HudiDataSource::new_with_options(&path, [(SCHEMA_FORCE_VIEW_TYPES, "TRUE")])
            .await
            .unwrap();
        assert_eq!(
            upper.schema().field_with_name("name").unwrap().data_type(),
            &DataType::Utf8View
        );
        let invalid =
            HudiDataSource::new_with_options(&path, [(SCHEMA_FORCE_VIEW_TYPES, "maybe")]).await;
        assert!(invalid.is_err());

        for (setting, expected) in [("true", DataType::Utf8View), ("false", DataType::Utf8)] {
            let factory: Arc<dyn TableProviderFactory> = Arc::new(HudiTableFactory::new());
            let state = datafusion::execution::session_state::SessionStateBuilder::new()
                .with_default_features()
                .with_table_factories(HashMap::from([("HUDI".to_string(), factory)]))
                .build();
            let ctx = SessionContext::new_with_state(state);
            ctx.sql(&format!("SET {SCHEMA_FORCE_VIEW_TYPES} = {setting}"))
                .await
                .unwrap();
            ctx.sql(&format!(
                "CREATE EXTERNAL TABLE t STORED AS HUDI LOCATION '{path}'"
            ))
            .await
            .unwrap();
            let df = ctx.sql("SELECT name FROM t").await.unwrap();
            assert_eq!(
                df.schema().field(0).data_type(),
                &expected,
                "session setting {setting}"
            );
        }
    }

    #[tokio::test]
    async fn test_create_external_table_passes_options_under_their_own_keys() {
        let factory: Arc<dyn TableProviderFactory> = Arc::new(HudiTableFactory::new());
        let state = datafusion::execution::session_state::SessionStateBuilder::new()
            .with_default_features()
            .with_table_factories(HashMap::from([("HUDI".to_string(), factory)]))
            .build();
        let ctx = SessionContext::new_with_state(state);
        ctx.sql(&format!(
            "CREATE EXTERNAL TABLE t STORED AS HUDI LOCATION '{}' OPTIONS (\
             'aws_region' 'region-from-options', \
             'hoodie.read.input.partitions' '3', \
             '{SCHEMA_FORCE_VIEW_TYPES}' 'false')",
            V6Nonpartitioned.path_to_cow()
        ))
        .await
        .unwrap();

        let provider = ctx.table_provider("t").await.unwrap();
        let snapshot = provider
            .downcast_ref::<HudiDataSource>()
            .unwrap()
            .snapshot();
        assert_eq!(
            snapshot
                .table
                .storage_options()
                .get("aws_region")
                .map(String::as_str),
            Some("region-from-options")
        );
        assert_eq!(snapshot.get_input_partitions(), 3);
        assert_eq!(
            snapshot.schema.field_with_name("name").unwrap().data_type(),
            &DataType::Utf8
        );
    }

    /// Every column reads the same values with view types on and off, on the
    /// full scan and on the partition-filter path, whose `Exact` equality
    /// filter arrives as a view-typed literal.
    #[tokio::test]
    async fn view_types_return_the_same_rows_as_utf8() {
        use hudi_test::SampleTable::V9TxnsSimpleMeta;
        async fn render(path: &str, view: bool, sql: &str) -> String {
            let ctx = SessionContext::new();
            let ds = HudiDataSource::new_with_options(
                path,
                [(SCHEMA_FORCE_VIEW_TYPES, if view { "true" } else { "false" })],
            )
            .await
            .unwrap();
            ctx.register_table("t", Arc::new(ds)).unwrap();
            let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
            arrow::util::pretty::pretty_format_batches(&batches)
                .unwrap()
                .to_string()
        }
        let queries = [
            "SELECT * FROM t ORDER BY _hoodie_record_key",
            "SELECT * FROM t WHERE region = 'us' ORDER BY _hoodie_record_key",
        ];
        for path in [
            V9TxnsSimpleMeta.path_to_cow(),
            V9TxnsSimpleMeta.path_to_mor_avro(),
        ] {
            for sql in queries {
                let view = render(&path, true, sql).await;
                assert!(view.lines().count() > 4, "{path} {sql}: no rows");
                assert_eq!(view, render(&path, false, sql).await, "{path} {sql}");
            }
        }
    }

    /// The merge-on-read scan goes through `HudiScanExec`, whose batches come
    /// from the reader in storage types; they must arrive in the declared view
    /// types with the same values the `Utf8` configuration returns.
    #[tokio::test]
    async fn merge_on_read_scan_returns_the_declared_view_types() {
        use hudi_test::SampleTable::V6SimplekeygenNonhivestyle;
        async fn names(view: bool) -> (DataType, Vec<String>) {
            let path = V6SimplekeygenNonhivestyle.path_to_mor_parquet();
            let ctx = SessionContext::new();
            let ds = HudiDataSource::new_with_options(
                &path,
                [(SCHEMA_FORCE_VIEW_TYPES, if view { "true" } else { "false" })],
            )
            .await
            .unwrap();
            ctx.register_table("t", Arc::new(ds)).unwrap();
            let batches = ctx
                .sql("SELECT name FROM t ORDER BY id")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let data_type = batches[0].schema().field(0).data_type().clone();
            let values = batches
                .iter()
                .flat_map(|b| {
                    hudi_test::util::get_str_column(b, "name")
                        .into_iter()
                        .map(str::to_string)
                        .collect::<Vec<_>>()
                })
                .collect();
            (data_type, values)
        }
        let (view_type, view_values) = names(true).await;
        let (utf8_type, utf8_values) = names(false).await;
        assert_eq!(view_type, DataType::Utf8View);
        assert_eq!(utf8_type, DataType::Utf8);
        assert!(!view_values.is_empty());
        assert_eq!(view_values, utf8_values);

        let ds = HudiDataSource::new(&V6SimplekeygenNonhivestyle.path_to_mor_parquet())
            .await
            .unwrap();
        let declared = ds.schema();
        assert_eq!(
            declared.field_with_name("binaryField").unwrap().data_type(),
            &DataType::BinaryView
        );
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(ds)).unwrap();
        let batches = ctx
            .sql("SELECT * FROM t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert!(!batches.is_empty());
        for batch in &batches {
            let types: Vec<_> = batch
                .schema()
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect();
            let expected: Vec<_> = declared
                .fields()
                .iter()
                .map(|f| f.data_type().clone())
                .collect();
            assert_eq!(types, expected);
        }
    }

    /// Reads through the version-1 reader return the declared types with view
    /// types on or off.
    #[tokio::test]
    async fn merge_on_read_scan_with_reader_v1_reads_under_either_view_setting() {
        use hudi_test::SampleTable::V6SimplekeygenNonhivestyle;
        for view in ["true", "false"] {
            let ds = TableSnapshot::new_with_options(
                &V6SimplekeygenNonhivestyle.path_to_mor_parquet(),
                [
                    ("hoodie.read.file.group.reader.version", "1"),
                    (SCHEMA_FORCE_VIEW_TYPES, view),
                ],
            )
            .await
            .unwrap();
            let declared = ds.schema();
            let ctx = SessionContext::new();
            ctx.register_table("t", Arc::new(ds)).unwrap();
            let batches = ctx
                .sql("SELECT * FROM t ORDER BY id")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            for batch in &batches {
                for (field, declared) in batch.schema().fields().iter().zip(declared.fields()) {
                    assert_eq!(
                        field.data_type(),
                        declared.data_type(),
                        "view types {view}: {}",
                        field.name()
                    );
                }
            }
            let names: Vec<String> = batches
                .iter()
                .flat_map(|b| hudi_test::util::get_str_column(b, "name"))
                .map(str::to_string)
                .collect();
            assert!(!names.is_empty(), "view types {view}");
        }
    }
}
