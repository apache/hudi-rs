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
//! [`FileGroupReader`] reads and merges the records of one file slice.

mod changelog;

use crate::Result;
use crate::config::HudiConfigs;
use crate::config::internal::HudiInternalConfig;
use crate::config::read::{FileGroupReaderVersion, HudiReadConfig};
use crate::config::table::{BaseFileFormatValue, HudiTableConfig};
use crate::error::CoreError;
use crate::error::CoreError::ReadFileSliceError;
use crate::expr::filter::{
    Filter, SchemableFilter, filters_to_row_mask, validate_fields_against_schemas,
};
use crate::expr::variant::VariantScan;
use crate::file_group::base_file::reader::{
    BaseFileReadOptions, BaseFileReader, create_base_file_reader,
};
use crate::file_group::file_slice::FileSlice;
use crate::file_group::incremental::{exact_instant_range, require_commit_metadata, set_instants};
use crate::file_group::log_file::reader::{LogFileReader, error_at};
use crate::file_group::log_file::scanner::{LogFileScanner, ScanResult};
use crate::file_group::log_file::summary::LogBlockSummary;
use crate::file_group::reader_v2::delete_context::DeleteContext;
use crate::file_group::reader_v2::metadata_merger::resolve_custom_merger;
use crate::file_group::reader_v2::reader_context::{
    CONFIG_MERGE_TYPE, CompletionGateInputs, skips_merge,
};
use crate::file_group::record_batches::RecordBatches;
use crate::merge::record_merger::RecordMerger;
use crate::metadata::meta_field::MetaField;
use crate::schema::resolver::avro_json_to_arrow_schema;
use crate::storage::Storage;
use crate::storage::util::absolute_base_uri;

use crate::file_group::base_file::BaseFile;
use crate::table::builder::OptionResolver;
use crate::table::validation::validate_configs;
use crate::table::{BOOTSTRAP_BASE_PATH, ReadOptions, is_bootstrap_skeleton};
use crate::timeline::selector::InstantRange;
use crate::timeline::util::{format_timestamp, parse_timeline_format};
use crate::util::arrow::project_batch_by_names;
use crate::util::boxed;
use arrow::compute::and;
use arrow::compute::filter_record_batch;
use arrow_array::{BooleanArray, RecordBatch};
use futures::stream::BoxStream;
use futures::{StreamExt, TryFutureExt, TryStreamExt};
use object_store::ObjectStore;
use std::collections::HashMap;
use std::convert::TryFrom;
use std::str::FromStr;
use std::sync::Arc;
use url::Url;

/// The reader that handles all read operations against a file group.
#[derive(Clone)]
pub struct FileGroupReader {
    emit_delete: bool,
    /// Keep every base row, whatever commit wrote it. A CDC image needs this: its
    /// end timestamp selects log blocks, not base rows.
    whole_base_file: bool,
    variant_scan: VariantScan,
    hudi_configs: Arc<HudiConfigs>,
    storage: Arc<Storage>,
    base_file_format: BaseFileFormatValue,
    base_file_reader: Option<Arc<dyn BaseFileReader>>,
    /// The schema to read a slice with, when the caller knows the table's
    /// current one.
    ///
    /// The base file's own schema is stale whenever a later writer widened a
    /// column or added one: its values would be forced back into the narrower
    /// base types. A caller holding the timeline knows better, and so does one
    /// handed the schema with its paths ([`Self::with_data_schema`]); one
    /// reading from paths alone (the cxx bridge) falls back to the base file.
    data_schema_override: Option<arrow_schema::SchemaRef>,
    /// The committed/inflight sets the log-block scan gates on.
    ///
    /// A log file is admitted to a slice on its own instant, but its blocks
    /// carry theirs — including a writer still inflight when a later one
    /// committed. Without these the scan merges such a block, because it sorts
    /// below the latest instant and passes every other gate. Only a caller
    /// holding the timeline can supply them; one reading from paths alone (the
    /// cxx bridge, [`Self::new_with_resolved_options`]) leaves the gate off.
    completion_gate_inputs: Option<Arc<CompletionGateInputs>>,
}

impl std::fmt::Debug for FileGroupReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileGroupReader")
            .field("hudi_configs", &self.hudi_configs)
            .field("storage", &self.storage)
            .field("base_file_format", &self.base_file_format)
            .finish_non_exhaustive()
    }
}

/// Builds a file-group reader from configuration resolved by the caller.
pub struct FileGroupReaderBuilder {
    base_uri: String,
    hudi_options: HashMap<String, String>,
    storage_options: HashMap<String, String>,
    object_store: Option<Arc<dyn ObjectStore>>,
    data_schema: Option<arrow_schema::SchemaRef>,
}

impl FileGroupReaderBuilder {
    /// Set the resolved table and read options.
    ///
    /// See [`FileGroupReader::new_with_resolved_options`] for the required
    /// options and the caller's responsibility for selecting visible files.
    pub fn with_resolved_options<I, K, V>(mut self, options: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        self.hudi_options = options
            .into_iter()
            .map(|(k, v)| (k.as_ref().to_string(), v.into()))
            .collect();
        self
    }

    /// Set the options used to construct a storage backend.
    pub fn with_storage_options<I, K, V>(mut self, options: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        self.storage_options = options
            .into_iter()
            .map(|(k, v)| (k.as_ref().to_string(), v.into()))
            .collect();
        self
    }

    /// Use a caller-supplied store for all reads.
    ///
    /// The absolute base URI may use any scheme. The store receives the full URL
    /// path without the leading slash, as with
    /// [`TableBuilder::with_object_store`](crate::table::builder::TableBuilder::with_object_store).
    pub fn with_object_store(mut self, store: Arc<dyn ObjectStore>) -> Self {
        self.object_store = Some(store);
        self
    }

    /// Set the table's resolved physical schema for file slices.
    pub fn with_data_schema(mut self, schema: arrow_schema::SchemaRef) -> Self {
        self.data_schema = Some(schema);
        self
    }

    /// Creates the reader without opening a table or fetching its timeline.
    ///
    /// # Errors
    ///
    /// Returns an error if the base URI or resolved options are invalid.
    pub fn build(self) -> Result<FileGroupReader> {
        let base_uri = absolute_base_uri(&self.base_uri);
        let configs = FileGroupReader::resolved_hudi_configs(&base_uri, self.hudi_options)?;
        let storage = if let Some(store) = self.object_store {
            let base_url = Url::parse(&base_uri).map_err(|e| {
                CoreError::InvalidValue(format!("invalid table base URI '{base_uri}': {e}"))
            })?;
            Storage::new_with_object_store(base_url, store, configs.clone())
        } else {
            Storage::new(Arc::new(self.storage_options), configs.clone())?
        };
        let mut reader = FileGroupReader::from_storage(configs, storage)?;
        reader.data_schema_override = self.data_schema;
        Ok(reader)
    }
}

impl FileGroupReader {
    /// Start building a reader for an externally planned file slice.
    pub fn builder(base_uri: impl Into<String>) -> FileGroupReaderBuilder {
        FileGroupReaderBuilder {
            base_uri: base_uri.into(),
            hudi_options: HashMap::new(),
            storage_options: HashMap::new(),
            object_store: None,
            data_schema: None,
        }
    }

    /// Configure typed Variant expressions for slices read by this reader.
    pub fn with_variant_scan(mut self, scan: VariantScan) -> Self {
        self.variant_scan = scan;
        self
    }

    /// Typed Variant expressions configured on this reader.
    pub fn variant_scan(&self) -> &VariantScan {
        &self.variant_scan
    }

    /// Creates a new reader from base Hudi configs plus pre-split per-call
    /// overrides — Hudi configs and storage options live in separate maps so
    /// callers can't accidentally cross the streams.
    ///
    /// `extra_hudi_opts` extends `hudi_configs` (last-writer-wins). `storage_opts`
    /// is the full storage option set for this reader (table-level + any overrides
    /// the caller has already merged in).
    ///
    /// This API does **not** use [`OptionResolver`] that loads table properties
    /// from storage to resolve options — callers supply final configs.
    ///
    /// The reader's storage is derived from `shared` when given, reusing its
    /// object store if the options match.
    pub(crate) fn new_with_overrides(
        shared: Option<&Storage>,
        hudi_configs: Arc<HudiConfigs>,
        extra_hudi_opts: HashMap<String, String>,
        storage_opts: HashMap<String, String>,
    ) -> Result<Self> {
        let mut final_opts = hudi_configs.as_options();
        final_opts.extend(extra_hudi_opts);
        let hudi_configs = Arc::new(HudiConfigs::new(final_opts));
        let storage_opts = Arc::new(storage_opts);
        let storage = match shared {
            Some(shared) => shared.derive(storage_opts, hudi_configs.clone())?,
            None => Storage::new(storage_opts, hudi_configs.clone())?,
        };
        Self::from_storage(hudi_configs, storage)
    }

    pub(crate) fn from_storage(
        hudi_configs: Arc<HudiConfigs>,
        storage: Arc<Storage>,
    ) -> Result<Self> {
        crate::storage::reader::stream_window_size(&hudi_configs)?;
        // Checked here rather than when the table is opened, so a table that
        // stores half a custom delete marker can still be inspected; Java also
        // fails only once rows are read or written.
        DeleteContext::get_custom_delete_marker(hudi_configs.raw_options())?;
        let format = BaseFileFormatValue::resolve_from_configs(&hudi_configs, None)?;
        let base_file_reader = Self::create_optional_base_file_reader(&storage, &format)?;

        Ok(Self {
            emit_delete: false,
            whole_base_file: false,
            variant_scan: VariantScan::default(),
            hudi_configs,
            storage,
            base_file_format: format,
            base_file_reader,
            data_schema_override: None,
            completion_gate_inputs: None,
        })
    }

    /// Refuse a scan-wide memory budget on a reader that reads one file slice.
    ///
    /// `hoodie.read.scan.max.memory.size` bounds a scan by deciding how many slices
    /// may be open at once. This reader is handed one slice per call and has no
    /// fan-out for the budget to divide, so setting it here cannot do anything.
    ///
    /// It is refused rather than ignored because the caller who set it is asking to
    /// be bounded, and a config that is accepted and silently inert is worse than an
    /// absent one — the caller sees success and believes the bound applies. The C++
    /// bridge forwards arbitrary `key=value` pairs to this constructor
    /// (`cpp/src/lib.rs:77-83`), so it is reachable from outside Rust.
    ///
    /// `Table`'s own readers are built through [`Self::new_with_overrides`], which
    /// does not run this check: there the budget is honoured one level up, by the
    /// fan-out that decides how many of these readers run at once.
    fn reject_scan_budget(hudi_configs: &HudiConfigs) -> Result<()> {
        let key = HudiReadConfig::ScanMaxMemorySize.as_ref();
        if hudi_configs.as_options().contains_key(key) {
            return Err(CoreError::InvalidValue(format!(
                "{key} bounds how many file slices a scan opens at once, and a \
                 FileGroupReader reads one slice per call — there is no fan-out here \
                 for it to bound. Set it on the table read instead, or drop it."
            )));
        }
        Ok(())
    }

    /// Creates a new reader with the given base URI and options.
    ///
    /// # Arguments
    /// * `base_uri` - The base URI of the file group's residing table.
    /// * `options` - Additional options for the reader.
    ///
    /// # Notes
    /// This API uses [`OptionResolver`] that loads table properties from storage to resolve options.
    ///
    /// A reader built this way has no timeline, so it reads with the base file's schema (a slice
    /// with no base file, with its newest log data block's) and does not check whether a log
    /// block's instant has committed. Prefer
    /// [`Table::create_file_group_reader_with_options`](crate::table::Table::create_file_group_reader_with_options)
    /// when a [`Table`](crate::table::Table) is at hand.
    ///
    /// # Errors
    ///
    /// Fails when the table properties cannot be loaded, and with [`CoreError::InvalidValue`] when
    /// `hoodie.read.scan.max.memory.size` is set, since this reader reads one slice per call.
    pub async fn new_with_options<I, K, V>(base_uri: &str, options: I) -> Result<Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let mut resolver = OptionResolver::new_with_options(base_uri, options);
        let storage = boxed(resolver.resolve_options_with_storage(None)).await?;
        let hudi_configs = Arc::new(HudiConfigs::new(resolver.hudi_options));
        Self::reject_scan_budget(&hudi_configs)?;
        let storage = storage.derive(Arc::new(resolver.storage_options), hudi_configs.clone())?;
        Self::from_storage(hudi_configs, storage)
    }

    /// Creates a reader from table configuration the caller already holds,
    /// without reading anything from storage.
    ///
    /// `hudi_options` is the table's `hoodie.properties` plus every other
    /// `hoodie.*` option this read needs: the `hoodie.read.*` options and the
    /// merge settings (`hoodie.datasource.merge.type`,
    /// `hoodie.memory.merge.max.size`, `hoodie.memory.merge.max.peak.size`,
    /// `hoodie.memory.spillable.map.path`,
    /// `hoodie.common.spillable.diskmap.type`), which take their defaults on
    /// every task when left out, plus any write config the table was written
    /// with that the merge reads and `hoodie.properties` may not hold, such as
    /// a custom delete marker (`hoodie.payload.delete.field`,
    /// `hoodie.payload.delete.marker`) or `hoodie.datasource.write.payload.class`.
    /// `storage_options` is the full storage option
    /// set: nothing is read from environment variables or `hudi-defaults.conf`
    /// here. The options are validated the way [`Self::new_with_options`]
    /// validates what it loads. Pair it with [`Self::with_data_schema`] so an evolved
    /// table reads against its current schema rather than each base file's.
    ///
    /// Every `hoodie.read.*` option that steers the merge (the reader version,
    /// `hoodie.read.start.timestamp`, `hoodie.read.end.timestamp`) goes in
    /// `hudi_options`; the [`ReadOptions`] of a later read call contribute only
    /// the projection, filters, batch size and read-optimized mode.
    ///
    /// The start and end timestamps here bound *requested* instant times, the
    /// ones a file name, a log block header and `_hoodie_commit_time` carry,
    /// and nothing on this path translates them. That is exact on timeline
    /// layout v1. On layout v2 a [`Table`](crate::table::Table) takes them as
    /// completion times, and no requested-time range is exact for such a
    /// window: a commit requested inside the range can complete after the
    /// window ends, and its rows pass both bounds. Use
    /// [`Self::with_incremental_instant_times`] to apply the window's exact set to
    /// log blocks and result rows. A read pinned
    /// to an instant passes the instant's requested time as
    /// `hoodie.read.end.timestamp`: `hoodie.read.as.of.timestamp` is resolved
    /// against the timeline by [`Table`](crate::table::Table) and is rejected
    /// here, since nothing on this path would honour it. A snapshot read passes
    /// the latest completed instant the same way, as a `Table` read does;
    /// without an end bound the log scan admits blocks of a delta commit still
    /// being written. Both bounds accept the forms a `Table` read accepts and
    /// are converted to the instant format in the table's timeline timezone.
    ///
    /// Below table version 8 a reader built here can return rows of a delta
    /// commit that never completed: its log-block scan admits that commit's
    /// blocks, because the committed instant set that gates them comes from the
    /// timeline. From version 8 the file slice itself excludes such log files,
    /// so a caller that builds slices from a version 8 or later timeline loses
    /// nothing.
    ///
    /// # Errors
    ///
    /// Returns an error if the options fail validation (for example an
    /// unsupported table version), if they set `hoodie.read.as.of.timestamp` or
    /// a scan budget, if a start or end timestamp does not parse, or if the
    /// storage options cannot build a store for `base_uri`.
    pub fn new_with_resolved_options<I, K, V, S, SK, SV>(
        base_uri: &str,
        hudi_options: I,
        storage_options: S,
    ) -> Result<Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
        S: IntoIterator<Item = (SK, SV)>,
        SK: AsRef<str>,
        SV: Into<String>,
    {
        Self::builder(base_uri)
            .with_resolved_options(hudi_options)
            .with_storage_options(storage_options)
            .build()
    }

    fn resolved_hudi_configs(
        base_uri: &str,
        mut hudi_options: HashMap<String, String>,
    ) -> Result<Arc<HudiConfigs>> {
        hudi_options.insert(
            HudiTableConfig::BasePath.as_ref().to_string(),
            base_uri.to_string(),
        );
        // The bounds are compared against instant times as strings, so they
        // take the instant format whatever form the caller gave them in, as
        // they do on a `Table` read.
        let timezone: String = HudiConfigs::new(hudi_options.clone())
            .get_or_default(HudiTableConfig::TimelineTimezone)
            .into();
        for key in [HudiReadConfig::StartTimestamp, HudiReadConfig::EndTimestamp] {
            if let Some(value) = hudi_options.get_mut(key.as_ref()) {
                *value = format_timestamp(value, &timezone)?;
            }
        }
        let hudi_configs = Arc::new(HudiConfigs::new(hudi_options));
        validate_configs(&hudi_configs)?;
        Self::reject_scan_budget(&hudi_configs)?;
        let as_of = HudiReadConfig::AsOfTimestamp.as_ref();
        if hudi_configs.contains(as_of) {
            return Err(CoreError::InvalidValue(format!(
                "{as_of} is resolved against the timeline, which this reader does not \
                 hold. Pass the instant as {} instead.",
                HudiReadConfig::EndTimestamp.as_ref()
            )));
        }
        Ok(hudi_configs)
    }

    /// Returns only rows whose stored commit time matches a requested instant in `instants`.
    ///
    /// Use this when the caller has already resolved an incremental window and selected
    /// the file slices visible at its end. The instants select data and delete log
    /// blocks before merging, then filter the merged rows by commit time.
    /// Pass the 14- or 17-digit instant time exactly as stored. An empty set emits no rows.
    ///
    /// # Errors
    ///
    /// Returns an error if metadata fields are disabled or a value is not a Hudi instant time.
    pub fn with_incremental_instant_times<I, S>(mut self, instants: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let instants = instants
            .into_iter()
            .map(|instant| parse_timeline_format(instant.as_ref()))
            .collect::<Result<Vec<_>>>()?;
        let mut options = self.hudi_configs.as_options();
        set_instants(
            &self.hudi_configs,
            &mut options,
            instants.iter().map(String::as_str),
        )?;
        self.hudi_configs = Arc::new(HudiConfigs::new(options));
        Ok(self)
    }

    /// Emit deletes in merged [`Self::read_changelog_stream`] reads.
    ///
    /// A delete block without a row image yields its primary-key fields when
    /// all of them are present in the output projection.
    pub fn with_emit_delete(mut self, emit_delete: bool) -> Self {
        self.emit_delete = emit_delete;
        self
    }

    fn resolve_read_options(&self, options: &ReadOptions) -> Result<ReadOptions> {
        options.refuse_connector_keys()?;
        options.with_defaults_from(&self.hudi_configs)
    }

    fn create_optional_base_file_reader(
        storage: &Arc<Storage>,
        format: &BaseFileFormatValue,
    ) -> Result<Option<Arc<dyn BaseFileReader>>> {
        // Every format the factory knows now yields a reader, HFile included.
        // The Option remains because a caller may hold no base file at all.
        create_base_file_reader(storage, format)
            .map(Some)
            .map_err(Into::into)
    }

    /// Returns the base-file reader for a path, reusing the cached reader when
    /// the path resolves to the same format selected at construction time.
    pub(crate) fn reader_for_path(&self, relative_path: &str) -> Result<Arc<dyn BaseFileReader>> {
        let format =
            BaseFileFormatValue::resolve_from_configs(&self.hudi_configs, Some(relative_path))?;

        if format == self.base_file_format
            && let Some(reader) = &self.base_file_reader
        {
            return Ok(reader.clone());
        }

        create_base_file_reader(&self.storage, &format)
            .map_err(|e| ReadFileSliceError(format!("{e}")))
    }

    /// Internal: read base file + apply commit-time filter, no [`ReadOptions`] applied.
    /// Used by the merge path so options aren't applied prematurely before merging
    /// with log files.
    async fn read_base_file_eager(&self, relative_path: &str) -> Result<RecordBatch> {
        // A file slice whose records live entirely in log files has no base
        // file, and reports its path as empty.
        if relative_path.is_empty() {
            return Ok(RecordBatch::new_empty(MetaField::schema()));
        }
        let reader = self.reader_for_path(relative_path)?;
        let records: RecordBatch = reader
            .read_data(relative_path, BaseFileReadOptions::default())
            .map_err(|e| ReadFileSliceError(format!("Failed to read path {relative_path}: {e:?}")))
            .await?;
        let records = keep_rows_in_range(self.base_row_range(relative_path)?.as_ref(), records)?;
        apply_commit_time_filter(&self.hudi_configs, records)
    }

    /// See [`base_row_range`].
    fn base_row_range(&self, base_file_path: &str) -> Result<Option<InstantRange>> {
        if self.whole_base_file {
            return Ok(None);
        }
        let range = self.create_instant_range_for_log_file_scan()?;
        let commit_time =
            crate::file_group::reader_v2::adapter::base_file_commit_time(base_file_path);
        let populates_meta_fields = self
            .hudi_configs
            .get_or_default(HudiTableConfig::PopulatesMetaFields)
            .into();
        Ok(base_row_range(
            &range,
            commit_time.as_deref(),
            populates_meta_fields,
            self.is_metadata_table(),
        )
        .cloned())
    }

    pub(crate) fn create_instant_range_for_log_file_scan(&self) -> Result<InstantRange> {
        if let Some(range) = exact_instant_range(&self.hudi_configs)? {
            return Ok(range);
        }
        let timezone = self
            .hudi_configs
            .get_or_default(HudiTableConfig::TimelineTimezone)
            .into();
        let start_timestamp = self
            .hudi_configs
            .try_get(HudiReadConfig::StartTimestamp)?
            .map(|v| -> String { v.into() });
        let end_timestamp = self
            .hudi_configs
            .try_get(HudiReadConfig::EndTimestamp)?
            .map(|v| -> String { v.into() });
        Ok(InstantRange::new(
            timezone,
            start_timestamp,
            end_timestamp,
            false,
            true,
        ))
    }

    /// Whether this reader can gate the log scan on instant state.
    #[cfg(test)]
    pub(crate) fn has_completion_gate_inputs(&self) -> bool {
        self.completion_gate_inputs.is_some()
    }

    /// Gate the log-block scan on these committed/inflight sets.
    pub(crate) fn set_completion_gate_inputs(&mut self, inputs: CompletionGateInputs) {
        self.completion_gate_inputs = Some(Arc::new(inputs));
    }

    /// Read slices with `schema` rather than whatever the base file carries.
    pub(crate) fn set_data_schema(&mut self, schema: arrow_schema::SchemaRef) {
        self.data_schema_override = Some(schema);
    }

    /// Reads slices with `schema`, the table's current one, rather than whatever
    /// each base file carries: a column added after a base file was written is
    /// null-filled and a widened one is read at its current width. A reader from
    /// [`Table`](crate::table::Table) already carries it; one built with
    /// [`Self::new_with_resolved_options`] supplies it here.
    ///
    /// `schema` is the schema the slice's records carry: with the `_hoodie_*`
    /// meta fields in front when `hoodie.populate.meta.fields` is on (the
    /// default, and what [`Table::get_schema_with_meta_fields`](crate::table::Table::get_schema_with_meta_fields)
    /// returns), without them otherwise. The caller owns that shape, and the
    /// table-level checks a [`Table`](crate::table::Table) read runs, such as
    /// refusing schema-on-read renames, do not apply here.
    pub fn with_data_schema(mut self, schema: arrow_schema::SchemaRef) -> Self {
        self.set_data_schema(schema);
        self
    }

    /// The schema the merge-on-read reader needs up front.
    ///
    /// The table's own, whenever the caller could supply one — which is every
    /// caller that holds a timeline, including [`Table`](crate::table::Table),
    /// the DataFusion scan and the Python bindings. A base file's own schema is
    /// stale the moment a later writer widens a column or adds one, and reading
    /// with it forces the newer records back into the older shape: an i64 read as
    /// i32, an f64 as f32, an added column dropped. Wrong values, not an error.
    ///
    /// Only a caller reading from paths with no schema at all (the cxx bridge,
    /// [`Self::new_with_options`], or [`Self::new_with_resolved_options`] without
    /// [`Self::with_data_schema`]) falls back to the base file. Reading its footer
    /// costs one request; the engine reads it again when it opens the file, and
    /// collapsing the two into one request is not yet done. A slice with no base
    /// file falls back to its newest log data block's schema instead.
    async fn resolved_data_schema(
        &self,
        base_file_path: &str,
        log_file_paths: &[String],
    ) -> Result<arrow_schema::SchemaRef> {
        if let Some(schema) = &self.data_schema_override {
            return Ok(schema.clone());
        }
        if base_file_path.is_empty() {
            return self.newest_log_block_schema(log_file_paths).await;
        }
        let stream = self
            .reader_for_path(base_file_path)?
            .read_stream(base_file_path, BaseFileReadOptions::default())
            .await
            .map_err(|e| {
                ReadFileSliceError(format!(
                    "Failed to read base file schema '{base_file_path}': {e:?}"
                ))
            })?;
        Ok(stream.schema().clone())
    }

    /// The writer schema of the data block with the latest instant in
    /// `log_file_paths`, which is what a slice with no base file has in place of
    /// a footer. Walks every log file's block headers, without their content.
    async fn newest_log_block_schema(
        &self,
        log_file_paths: &[String],
    ) -> Result<arrow_schema::SchemaRef> {
        let mut newest: Option<(String, String)> = None;
        for path in log_file_paths {
            let mut reader =
                LogFileReader::new_streaming(self.hudi_configs.clone(), self.storage.clone(), path)
                    .await?;
            for block in reader.read_all_blocks_metadata_only(&mut 0).await? {
                if !block.is_data_block() {
                    continue;
                }
                let (instant, schema) = (block.instant_time()?, block.schema()?);
                if newest.as_ref().is_none_or(|(at, _)| instant >= at.as_str()) {
                    newest = Some((instant.to_string(), schema.to_string()));
                }
            }
        }
        let (_, schema) = newest.ok_or_else(|| {
            ReadFileSliceError(format!(
                "A file slice with no base file takes its schema from a log data block, \
                 and none of {log_file_paths:?} has one. Supply the table schema with \
                 with_data_schema."
            ))
        })?;
        Ok(Arc::new(avro_json_to_arrow_schema(&schema)?))
    }

    /// The schema a streamed base-file batch must be reconciled to, or `None`
    /// when there is nothing to reconcile.
    ///
    /// `None` for a caller that supplied no table schema (the cxx bridge, a
    /// paths-only reader without [`Self::with_data_schema`]), and
    /// for a base file whose columns already match it — the overwhelmingly common
    /// case, where reconciliation would be a per-batch no-op.
    ///
    /// With a projection the result keeps the projection's columns in the
    /// projection's order, so a column the base file lacks is null-filled rather
    /// than dropped. Without one it is the table's schema entire.
    fn stream_target_schema(
        &self,
        base_file_schema: Option<&arrow_schema::SchemaRef>,
        read_projection: &Option<Vec<String>>,
        physical_variant: Option<&str>,
    ) -> Option<arrow_schema::Schema> {
        let table_schema = self.data_schema_override.as_ref()?;
        let base_file_schema = base_file_schema?;

        let mut fields = match read_projection {
            None => table_schema.fields().to_vec(),
            Some(cols) => cols
                .iter()
                .filter_map(|name| {
                    table_schema
                        .column_with_name(name)
                        .map(|(i, _)| table_schema.fields()[i].clone())
                        .or_else(|| {
                            base_file_schema
                                .column_with_name(name)
                                .map(|(i, _)| base_file_schema.fields()[i].clone())
                        })
                })
                .collect(),
        };
        // Keep the physical Variant for scalar extraction in both all-column and subset scans.
        if let Some(name) = physical_variant
            && let Some((index, field)) = base_file_schema.column_with_name(name)
            && field.has_valid_extension_type::<parquet::variant::VariantType>()
            && let Some(target) = fields.iter_mut().find(|f| f.name() == name)
        {
            *target = base_file_schema.fields()[index].clone();
        }
        let target = arrow_schema::Schema::new(fields);

        // Nothing to do when the base file already presents these columns
        // exactly as the table declares them — skip the per-batch pass entirely.
        //
        // Nullability counts, not just the type: Hudi's meta fields are
        // non-nullable in the table schema and nullable in the file, and the
        // eager path returns the table's view of them. Comparing types alone
        // would leave the streamed batches labelled the file's way, so the two
        // paths would disagree — on a field a `RecordBatchReader` consumer is
        // entitled to trust, since it is what the scan declared up front. Metadata is
        // deliberately not compared: parquet files routinely carry writer
        // metadata the table schema does not, and reconciling over that would
        // cost a pass on every read while changing no value.
        let unchanged = target.fields().iter().all(|field| {
            base_file_schema
                .field_with_name(field.name())
                .is_ok_and(|base| {
                    base.data_type() == field.data_type()
                        && base.is_nullable() == field.is_nullable()
                        && (!field.has_valid_extension_type::<parquet::variant::VariantType>()
                            || base.extension_type_name() == field.extension_type_name())
                })
        });
        // An unprojected read returns every column the base file has, in the
        // file's order, so it needs the pass too unless the file's columns are
        // the table's in the table's order: a table with
        // `hoodie.populate.meta.fields=false` can still have the meta fields in
        // its base files.
        let base_columns_differ = read_projection.is_none()
            && !base_file_schema
                .fields()
                .iter()
                .map(|f| f.name())
                .eq(target.fields().iter().map(|f| f.name()));
        if unchanged && !base_columns_differ {
            None
        } else {
            Some(target)
        }
    }

    /// The caller's filters, compiled for the parquet reader: all of them for
    /// a slice read without log files, only the record key filters for one
    /// that `merges` them. The row-level mask applied afterwards still decides
    /// every row.
    fn filter_pushdown(
        &self,
        options: &ReadOptions,
        data_schema: &arrow_schema::Schema,
        merges: bool,
    ) -> Option<crate::file_group::pushdown::FilterPushdown> {
        let record_key_fields: Vec<String> = self
            .hudi_configs
            .try_get(HudiTableConfig::RecordKeyFields)
            .ok()
            .flatten()
            .map(Into::into)
            .unwrap_or_default();
        let ordinary = crate::file_group::pushdown::filter_pushdown(
            &options.filters,
            &record_key_fields,
            data_schema,
            merges,
        );
        if merges {
            return ordinary;
        }
        crate::file_group::pushdown::with_variant_predicates(
            ordinary,
            &self.variant_scan.predicates,
            data_schema,
        )
    }

    /// The columns a slice read has to produce before the caller's filters and
    /// projection run: the projection, plus any filter column it leaves out, plus
    /// `_hoodie_commit_time` when an incremental read narrows rows by commit time.
    /// `None` when the caller asked for every column.
    ///
    /// Partition filter fields are left out only when the table drops partition
    /// columns from its files; otherwise they are still in the parquet data (a
    /// timestamp-based key generator's source column, for one), and leaving them
    /// out would silently drop a legitimate row filter.
    fn read_projection(&self, options: &ReadOptions) -> Result<Option<Vec<String>>> {
        let Some(projection) = options.projection.as_ref() else {
            return Ok(None);
        };
        let drops_partition_columns: bool = self
            .hudi_configs
            .get_or_default(HudiTableConfig::DropsPartitionFields)
            .into();
        let dropped_partition_columns: Vec<String> = if drops_partition_columns {
            self.hudi_configs
                .get_or_default(HudiTableConfig::PartitionFields)
                .into()
        } else {
            Vec::new()
        };
        let needs_commit_time_col = commit_time_filter_applies(&self.hudi_configs)?;
        let mut combined: Vec<String> = projection.clone();
        for filter in &options.filters {
            let field = filter.field.as_str();
            if dropped_partition_columns.iter().any(|p| p == field) {
                continue;
            }
            if !combined.iter().any(|c| c == field) {
                combined.push(field.to_string());
            }
        }
        for predicate in &self.variant_scan.predicates {
            if !combined.iter().any(|c| c == predicate.column()) {
                combined.push(predicate.column().to_owned());
            }
        }
        if needs_commit_time_col {
            let commit_time = MetaField::CommitTime.as_ref().to_string();
            if !combined.iter().any(|c| c == &commit_time) {
                combined.push(commit_time);
            }
        }
        Ok(Some(combined))
    }

    /// The schema the merge-on-read reader is asked to produce: the table schema
    /// narrowed to [`Self::read_projection`]. The reader adds whatever the merge
    /// itself needs (record key, ordering and delete-marker fields) and reads
    /// only those columns from the base file. `None`, meaning every column, when
    /// the caller asked for every column or named one the table schema lacks, so
    /// such a read fails or succeeds exactly as an unprojected one does.
    fn v2_requested_schema(
        &self,
        options: &ReadOptions,
        data_schema: &arrow_schema::SchemaRef,
    ) -> Result<Option<arrow_schema::SchemaRef>> {
        let Some(columns) = self.read_projection(options)? else {
            return Ok(None);
        };
        let projection = options.projection.as_deref().unwrap_or_default();
        if projection
            .iter()
            .any(|name| data_schema.column_with_name(name).is_none())
        {
            return Ok(None);
        }
        let fields: Vec<_> = data_schema
            .fields()
            .iter()
            .filter(|f| columns.iter().any(|c| c == f.name()))
            .cloned()
            .collect();
        Ok(Some(Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            data_schema.metadata().clone(),
        ))))
    }

    /// The merge-on-read reader's config for this read: a batch size set on
    /// the read reaches it the way a configured one does. The eager and the
    /// streaming read both pass it, so a merge that reads the base in that
    /// batch size reads it in the same batches for both, and the two return
    /// the rows in the same order.
    fn v2_reader_configs(&self, options: &ReadOptions) -> Result<Arc<HudiConfigs>> {
        let batch_size = options.batch_size()?;
        let merge_type = options.hudi_options.get(CONFIG_MERGE_TYPE);
        if batch_size.is_none() && merge_type.is_none() {
            return Ok(self.hudi_configs.clone());
        }
        let mut configs = self.hudi_configs.as_options();
        if let Some(rows) = batch_size {
            configs.insert(
                HudiReadConfig::StreamBatchSize.as_ref().into(),
                rows.to_string(),
            );
        }
        if let Some(merge_type) = merge_type {
            configs.insert(CONFIG_MERGE_TYPE.into(), merge_type.clone());
        }
        Ok(Arc::new(HudiConfigs::new(configs)))
    }

    fn v2_parameters(&self) -> crate::file_group::reader_v2::reader_parameters::ReaderParameters {
        crate::file_group::reader_v2::reader_parameters::ReaderParameters {
            whole_base_file: self.whole_base_file,
            ..Default::default()
        }
    }

    fn merge_type<'a>(&'a self, options: &'a ReadOptions) -> Option<&'a str> {
        options
            .hudi_options
            .get(CONFIG_MERGE_TYPE)
            .map(String::as_str)
            .or_else(|| self.hudi_configs.get_raw(CONFIG_MERGE_TYPE))
    }

    async fn v2_slice_schema(
        &self,
        base_file_path: &str,
        log_file_paths: &[String],
        options: &ReadOptions,
    ) -> Result<Option<arrow_schema::SchemaRef>> {
        if base_file_path.is_empty() && skips_merge(self.merge_type(options)) {
            return Ok(self.data_schema_override.clone());
        }
        self.resolved_data_schema(base_file_path, log_file_paths)
            .await
            .map(Some)
    }

    /// Read one slice through the merge-on-read reader.
    ///
    /// The caller's filters reach the parquet reader as a pushdown (see
    /// [`Self::filter_pushdown`]); they are still applied, with the
    /// projection, by the caller's `apply_eager_options`, so the two engines
    /// cannot disagree about what a filter means.
    async fn read_via_v2(
        &self,
        base_file_path: &str,
        known_base_file_size: Option<u64>,
        log_file_paths: Vec<String>,
        options: &ReadOptions,
    ) -> Result<RecordBatch> {
        let data_schema = self
            .v2_slice_schema(base_file_path, &log_file_paths, options)
            .await?;
        if let Some(reason) = crate::file_group::reader_v2::adapter::refuse_reason(
            self.is_metadata_table(),
            data_schema.as_ref(),
        ) {
            return Err(reason);
        }

        // The partition a slice lives in is the directory its base file sits
        // in; a non-partitioned table yields an empty path, which is correct.
        let partition_path = std::path::Path::new(base_file_path)
            .parent()
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_default();

        // Per file slice, so debug: a wide read would repeat this once per
        // slice, and which reader served the table is not news N times over.
        log::debug!("reading '{base_file_path}' with file group reader version 2");
        let (pushdown, requested_schema) = if let Some(schema) = &data_schema {
            (
                self.filter_pushdown(options, schema, !log_file_paths.is_empty()),
                self.v2_requested_schema(options, schema)?,
            )
        } else {
            (None, None)
        };
        let merged = crate::file_group::reader_v2::adapter::read_file_slice(
            self.v2_reader_configs(options)?,
            self.storage.clone(),
            base_file_path,
            known_base_file_size,
            log_file_paths,
            partition_path,
            pushdown,
            data_schema,
            requested_schema,
            self.completion_gate_inputs.clone(),
            self.v2_parameters(),
        )
        .await?;

        // An incremental read wants the rows that changed in its window, and
        // the engine decides that per file rather than per row: a base file
        // written by compaction carries records from every commit it merged, so
        // admitting the file admits all of them. The same mask the existing
        // reader applies narrows it back to the window.
        //
        // Applied after the merge rather than before it, because a row's commit
        // time is whichever record won. A base row updated inside the window
        // keeps the update's time and stays; one updated outside it keeps the
        // base's time and goes.
        apply_commit_time_filter(&self.hudi_configs, merged)
    }

    /// Reads the data from the given file slice.
    ///
    /// See [`Self::read_file_slice_from_paths`] for how `options` is applied.
    pub async fn read_file_slice(
        &self,
        file_slice: &FileSlice,
        options: &ReadOptions,
    ) -> Result<RecordBatch> {
        let base_file_path = file_slice.base_file_relative_path()?;
        let log_file_paths = if file_slice.has_log_file() {
            file_slice
                .log_files
                .iter()
                .map(|log_file| file_slice.log_file_relative_path(log_file))
                .collect::<Result<Vec<String>>>()?
        } else {
            vec![]
        };
        // The size a listing recorded spares the reader asking the store.
        let known_base_file_size = file_slice
            .base_file
            .as_ref()
            .and_then(|f| f.file_metadata.as_ref())
            .map(|metadata| metadata.size);
        // A slice with no base file reads entirely from its logs; the engine
        // takes an empty base path for that.
        boxed(self.read_file_slice_from_paths_inner(
            base_file_path.as_deref().unwrap_or(""),
            log_file_paths,
            options,
            known_base_file_size,
        ))
        .await
    }

    /// Which merge implementation serves this read.
    ///
    /// A metadata table is always served by version 1 whatever the setting
    /// says. Not for want of HFile support — the version 2 engine reads HFile
    /// base files and log blocks — but because a metadata table's record key,
    /// merge rule and partition come from its own configuration rather than
    /// the data table's. The version 2 path for metadata tables is
    /// the dedicated [`MetadataTableV2Reader`], which reads through the same
    /// engine with that configuration in hand.
    ///
    /// [`MetadataTableV2Reader`]: crate::metadata::table::v2_reader::MetadataTableV2Reader
    ///
    /// The value is read raw rather than through `get_or_default`, which falls
    /// back to the default when a value fails to parse. A typo in the version
    /// would then silently read with the other version, leaving a caller
    /// convinced they had exercised it — the one outcome this switch must not
    /// produce.
    fn file_group_reader_version(&self) -> Result<FileGroupReaderVersion> {
        if self.is_metadata_table() {
            return Ok(FileGroupReaderVersion::One);
        }
        // `try_get` rather than `get_or_default`: the latter returns the default
        // when a value fails to parse, so a typo would silently read with the
        // other version and leave a caller convinced they had exercised the one
        // they asked for. Borrowing, so no copy of the config map per read.
        match self
            .hudi_configs
            .try_get(HudiReadConfig::FileGroupReaderVersion)?
        {
            Some(value) => {
                FileGroupReaderVersion::try_from(usize::from(value)).map_err(CoreError::Config)
            }
            None => Ok(FileGroupReaderVersion::default()),
        }
    }

    /// Why file group reader version 2 cannot serve this read, if it cannot.
    ///
    /// This is a capability check, decided from config and the slice's own path
    /// before any I/O — never a catch-all on error. Both inputs are known
    /// without touching storage, which is what lets the answer be settled before
    /// a read starts. A read that fails *inside* version 2 propagates:
    /// retrying it on version 1 would make a bug look like a success,
    /// make results depend on which reader happened to win, and leave the
    /// differential tests unable to see anything.
    ///
    /// Every reason here but one means version 1 serves the read instead, so
    /// selecting a version cannot turn a working read into a failing one. Each
    /// reason is logged, because a fallback nobody can observe is
    /// indistinguishable from a reader that is never used.
    ///
    /// The exception is a `CUSTOM` record merge mode with a merge to perform,
    /// which errors. That one *does* refuse a read version 1 would serve:
    /// version 2 is the default, so a merge-on-read table declaring `CUSTOM`
    /// errors instead of reading. It is deliberate — falling back would
    /// merge with version 1's own derivation, which drops deletes, and wrong
    /// rows are worse than a refusal — and the
    /// error names the way back.
    ///
    /// Refusals are the exception, not the fallthrough: version 2 is the reader
    /// the gold fixtures compare against Hudi's own output, so a read it has no
    /// stated reason to refuse is one it serves.
    fn version_two_unsupported_reason(&self, base_file_only: bool) -> Result<Option<&'static str>> {
        // Deliberately an error rather than a fallback: falling back would use
        // version 1's own merge derivation, which drops deletes on a
        // commit-time-ordered table. Wrong rows are worse than a refusal.
        //
        // Only when a merge actually happens, though. A slice with nothing to
        // merge — copy-on-write, or read-optimized — returns base rows without
        // consulting a merger at all, so refusing it would break reads that work
        // today over a mode they never reach.
        if !base_file_only
            // Read by raw key: this crate has no typed config for it yet, and
            // adding one belongs with the reader that acts on it. Borrowed, so
            // no copy of the option map per read.
            && let Some(mode) = self.hudi_configs.get_raw("hoodie.record.merge.mode")
            && mode.eq_ignore_ascii_case("CUSTOM")
            // Unless the table's payload class names a merger version 2
            // implements. The same resolution decides this gate and the four
            // inside the reader, so they admit or refuse together.
            && resolve_custom_merger(&self.hudi_configs.as_options()).is_none()
        {
            return Err(CoreError::Unsupported(
                "A table with a CUSTOM record merge mode needs its own merger, \
                 which no reader here implements for this table's payload class. \
                 Set hoodie.read.file.group.reader.version=1 to read it with the \
                 reader that served it before, which merges without that merger -- \
                 unless the base file is HFile, which that reader cannot read at all"
                    .to_string(),
            ));
        }

        // Unreachable while `file_group_reader_version` routes a metadata table
        // to version 1 above; kept so a future change to that routing fails
        // loudly here rather than merging metadata records under the data
        // table's key, merge rule and partition semantics.
        if self.is_metadata_table() {
            return Err(CoreError::Unsupported(
                "A metadata table is not read through the generic version 2 path: \
                 its record key, merge rule and partition come from its own \
                 configuration. Version 1 serves it here; MetadataTableV2Reader \
                 is the version 2 path for metadata tables"
                    .to_string(),
            ));
        }

        // No gate here for the base file format, deliberately. An HFile slice
        // used to fall back to version 1, which has no HFile base file reader and
        // whose log decoder refuses HFile blocks outright -- so the fallback
        // turned a readable slice into an error. `hfile_base_file_table` pins
        // that version 2 reads both on an ordinary table's records.

        // A table that drops its partition columns from the data files leaves
        // them knowable only from the partition path, and neither reader
        // reconstructs them. Version 1 fails the projection, which is the
        // honest answer; version 2 treats the column as one a later writer
        // added and null-fills it, which is a wrong value rather than a
        // refusal. Falling back keeps the refusal. (`Table` rejects this
        // configuration outright unless config validation is skipped, so this
        // guards the skipped case.)
        if self
            .hudi_configs
            .get_or_default(HudiTableConfig::DropsPartitionFields)
            .into()
        {
            return Ok(Some(
                "file group reader version 2 cannot reconstruct partition columns \
                 dropped from the data files",
            ));
        }

        Ok(None)
    }

    /// Whether version 2 serves this read, logging the reason when it does not.
    ///
    /// The one place the version and the capability check are combined, so the
    /// eager and streaming paths cannot come to different answers about which
    /// reader serves a slice.
    fn serve_with_version_two(&self, base_file_path: &str, base_file_only: bool) -> Result<bool> {
        if self.file_group_reader_version()? != FileGroupReaderVersion::Two {
            return Ok(false);
        }
        match self.version_two_unsupported_reason(base_file_only)? {
            None => Ok(true),
            Some(reason) => {
                log::debug!(
                    "reading '{base_file_path}' with file group reader version 1: {reason}"
                );
                Ok(false)
            }
        }
    }

    /// Reads a file slice from a base file and a list of log files.
    ///
    /// `options.filters` are applied as a row-level mask after reading;
    /// `options.projection` selects columns. Both apply to the merged result.
    /// Other fields (`as_of_timestamp`, `start_timestamp`, `end_timestamp`)
    /// are not meaningful for eager reads and are ignored. `batch_size` does
    /// not split the result; it reaches the merge as it does for
    /// [`Self::read_file_slice_from_paths_stream`], so the rows come back in
    /// the order that read emits them.
    ///
    /// An empty `base_file_path` merges the log files alone. A reader without
    /// the table's schema then takes it from the newest log block. Not every
    /// read checks that the commit of each log block completed. From table version 8, passing a file slice's
    /// log files leaves out those of a commit that never completed. Below
    /// version 8 the check is per block and needs the timeline, so it also
    /// needs a reader from the table, and a read that file group reader version 2
    /// serves, which a metadata table read or one of a table that drops its
    /// partition fields is not.
    pub async fn read_file_slice_from_paths<I, S>(
        &self,
        base_file_path: &str,
        log_file_paths: I,
        options: &ReadOptions,
    ) -> Result<RecordBatch>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let log_file_paths = owned_paths(log_file_paths);
        boxed(self.read_file_slice_from_paths_inner(base_file_path, log_file_paths, options, None))
            .await
    }

    async fn read_file_slice_from_paths_inner<I, S>(
        &self,
        base_file_path: &str,
        log_file_paths: I,
        options: &ReadOptions,
        known_base_file_size: Option<u64>,
    ) -> Result<RecordBatch>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.refuse_bootstrap_skeleton(base_file_path)?;
        let options = self.resolve_read_options(options)?;
        let log_file_paths: Vec<String> = log_file_paths
            .into_iter()
            .map(|s| s.as_ref().to_string())
            .collect();
        let base_file_only = log_file_paths.is_empty() || options.is_read_optimized()?;

        let unmerged = skips_merge(self.merge_type(&options));
        let use_v2 = self.serve_with_version_two(base_file_path, base_file_only || unmerged)?;
        if unmerged && !base_file_only && !use_v2 {
            return Err(CoreError::Unsupported(
                "skip_merge requires file group reader version 2".into(),
            ));
        }
        let merged = if use_v2 {
            // Read-optimized means the log files are not read at all, so hand the
            // engine none rather than letting it merge them. A slice with no log
            // files reduces to a base file read either way.
            let log_file_paths = if base_file_only {
                Vec::new()
            } else {
                log_file_paths
            };
            self.read_via_v2(
                base_file_path,
                known_base_file_size,
                log_file_paths,
                &options,
            )
            .await?
        } else if base_file_only {
            // Nothing to merge — a copy-on-write slice, or a read-optimized read
            // that ignores the log files. Served by the base file reader, not by
            // either file group reader, so the version above does not reach it.
            self.read_base_file_eager(base_file_path).await?
        } else {
            // A slice with no base file has no footer to take the columns from.
            let log_only_schema = if base_file_path.is_empty() {
                Some(
                    self.resolved_data_schema(base_file_path, &log_file_paths)
                        .await?,
                )
            } else {
                None
            };
            let instant_range = self.create_instant_range_for_log_file_scan()?;
            let scan_result = LogFileScanner::new(self.hudi_configs.clone(), self.storage.clone())
                .scan(log_file_paths, &instant_range)
                .await?;

            let mut log_batches = match scan_result {
                ScanResult::RecordBatches(batches) => batches,
                ScanResult::Empty => RecordBatches::new(),
                ScanResult::HFileRecords(_) => {
                    return Err(CoreError::LogBlockError(
                        "Unexpected HFile records in regular table log file".to_string(),
                    ));
                }
            };

            let base_batch = match log_only_schema {
                Some(schema) => {
                    for batch in &mut log_batches.data_batches {
                        *batch = crate::schema::batch_evolution::project_batch_to_schema(
                            batch, &schema,
                        )?;
                    }
                    RecordBatch::new_empty(schema)
                }
                None => self.read_base_file_eager(base_file_path).await?,
            };
            let schema = base_batch.schema();
            let num_data_batches = log_batches.num_data_batches() + 1;
            let num_delete_batches = log_batches.num_delete_batches();
            let mut all_batches =
                RecordBatches::new_with_capacity(num_data_batches, num_delete_batches);
            all_batches.push_data_batch(base_batch);
            all_batches.extend(log_batches);

            let merger = RecordMerger::new(schema.clone(), self.hudi_configs.clone());
            let merged = merger.merge_record_batches(all_batches)?;

            // Narrow to the read's window again, now that the merge has decided
            // which record won each key. `read_base_file_eager` above applied it
            // to the base file only, so a log record outside the window survived
            // into the result — the log batches are admitted by instant range at
            // scan time, which is a per-block decision, not a per-row one.
            //
            // Idempotent for the base rows, which already passed it, and it is
            // where version 2 applies the same filter.
            apply_commit_time_filter(&self.hudi_configs, merged)?
        };

        // The v1 merger rebuilds its output fields from their storage types, dropping
        // the Variant extension. Restore the table's declared layout before extraction.
        let merged = if !use_v2
            && (self.variant_scan.scalar.is_some() || !self.variant_scan.predicates.is_empty())
            && let Some(target) = self.stream_target_schema(
                Some(&merged.schema()),
                &self.read_projection(&options)?,
                None,
            ) {
            crate::schema::batch_evolution::project_batch_to_schema(&merged, &Arc::new(target))?
        } else {
            merged
        };
        let batch = apply_eager_options(&options, &self.variant_scan.predicates, merged)?;
        match &self.variant_scan.scalar {
            Some(scalar) => scalar.finish_batch(batch),
            None => Ok(batch),
        }
    }

    // =========================================================================
    // Streaming Read APIs
    // =========================================================================

    /// Reads a file slice as a stream of record batches.
    ///
    /// This is the streaming version of [FileGroupReader::read_file_slice].
    /// It returns a stream that yields record batches as they are read.
    ///
    /// For COW tables or read-optimized mode (base file only), this returns a true
    /// streaming iterator from the underlying base file (Parquet or Lance), yielding
    /// batches as they are read without loading all data into memory.
    ///
    /// For MOR tables with log files, file group reader version 2 streams the merge
    /// too: the base file is decoded one row group at a time. Version 1 sorts and
    /// dedups whole batches at once and has no incremental form, so it still
    /// collects the merge and yields it as a single batch.
    ///
    /// # Arguments
    /// * `file_slice` - The file slice to read.
    /// * `options` - Read options for configuring the read operation.
    ///
    /// # Returns
    /// A stream of record batches. The stream owns all necessary data and is `'static`.
    ///
    /// # Example
    /// ```no_run
    /// # use hudi_core::table::Table;
    /// # #[tokio::main]
    /// # async fn main() -> hudi_core::error::Result<()> {
    /// # let table = Table::new("/tmp/hudi/trips").await?;
    /// # let reader = table
    /// #     .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
    /// #     .await?;
    /// # let file_slice = table.get_file_slices(&ReadOptions::new()).await?.remove(0);
    /// use futures::StreamExt;
    /// use hudi_core::table::ReadOptions;
    ///
    /// let options = ReadOptions::new().with_batch_size(4096)?;
    /// let mut stream = reader.read_file_slice_stream(&file_slice, &options).await?;
    ///
    /// while let Some(result) = stream.next().await {
    ///     let batch = result?;
    ///     // Process batch...
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn read_file_slice_stream(
        &self,
        file_slice: &FileSlice,
        options: &ReadOptions,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let base_file_path = file_slice.base_file_relative_path()?;
        let known_base_file_size = file_slice
            .base_file
            .as_ref()
            .and_then(|f| f.file_metadata.as_ref())
            .map(|metadata| metadata.size);
        let log_file_paths: Vec<String> = if file_slice.has_log_file() {
            file_slice
                .log_files
                .iter()
                .map(|log_file| file_slice.log_file_relative_path(log_file))
                .collect::<Result<Vec<String>>>()?
        } else {
            vec![]
        };

        boxed(self.read_file_slice_from_paths_stream_inner(
            base_file_path.as_deref().unwrap_or(""),
            log_file_paths,
            options,
            known_base_file_size,
        ))
        .await
    }

    /// Reads a file slice from paths as a stream of record batches.
    ///
    /// This is the streaming version of [FileGroupReader::read_file_slice_from_paths].
    ///
    /// # Arguments
    /// * `base_file_path` - Relative path to the base file.
    /// * `log_file_paths` - Iterator of relative paths to log files.
    /// * `options` - Read options for configuring the read operation.
    ///
    /// # Returns
    /// A stream of record batches.
    pub async fn read_file_slice_from_paths_stream<I, S>(
        &self,
        base_file_path: &str,
        log_file_paths: I,
        options: &ReadOptions,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let log_file_paths = owned_paths(log_file_paths);
        boxed(self.read_file_slice_from_paths_stream_inner(
            base_file_path,
            log_file_paths,
            options,
            None,
        ))
        .await
    }

    /// [`Self::read_file_slice_from_paths_stream`] for a caller that already
    /// knows the base file's size, as a planner holding the file listing does.
    ///
    /// Opening a base file of unknown size costs a metadata request before the
    /// footer can be fetched; with the size it costs none.
    #[doc(hidden)]
    pub async fn read_file_slice_from_paths_stream_with_base_file_size<I, S>(
        &self,
        base_file_path: &str,
        base_file_size: Option<u64>,
        log_file_paths: I,
        options: &ReadOptions,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let log_file_paths = owned_paths(log_file_paths);
        boxed(self.read_file_slice_from_paths_stream_inner(
            base_file_path,
            log_file_paths,
            options,
            base_file_size,
        ))
        .await
    }

    /// Refuse a METADATA_ONLY bootstrap skeleton base file of a bootstrapped
    /// table. It holds only the meta fields, and reading it alone returns NULL
    /// for every data column, which stay in the bootstrap source.
    fn refuse_bootstrap_skeleton(&self, base_file_path: &str) -> Result<()> {
        let file_name = base_file_path.rsplit('/').next().unwrap_or(base_file_path);
        // A name that does not parse is left for the read to report.
        if BaseFile::from_str(file_name)
            .is_ok_and(|f| is_bootstrap_skeleton(&self.hudi_configs, &f))
        {
            return Err(CoreError::Unsupported(format!(
                "METADATA_ONLY bootstrap skeleton base files are not yet supported: \
                 '{base_file_path}' has its data columns under {BOOTSTRAP_BASE_PATH}"
            )));
        }
        Ok(())
    }

    /// Every slice stream is fused, so a poll after its end returns `None`
    /// whichever base file or merge stream produced it.
    async fn read_file_slice_from_paths_stream_inner<I, S>(
        &self,
        base_file_path: &str,
        log_file_paths: I,
        options: &ReadOptions,
        known_base_file_size: Option<u64>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let stream = self
            .read_file_slice_from_paths_stream_unfused(
                base_file_path,
                log_file_paths,
                options,
                known_base_file_size,
            )
            .await?;
        Ok(stream.fuse().boxed())
    }

    async fn read_file_slice_from_paths_stream_unfused<I, S>(
        &self,
        base_file_path: &str,
        log_file_paths: I,
        options: &ReadOptions,
        known_base_file_size: Option<u64>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.refuse_bootstrap_skeleton(base_file_path)?;
        let options = self.resolve_read_options(options)?;
        // Compare a matching predicate against the selected scalar once. Other
        // predicates still see the complete Variant before output projection.
        let mut reader = std::borrow::Cow::Borrowed(self);
        let mut projected = Vec::new();
        if let Some(scalar) = &self.variant_scan.scalar
            && options
                .projection
                .as_ref()
                .is_none_or(|fields| fields.contains(&scalar.column))
            && !self.variant_scan.predicates.is_empty()
        {
            let predicates = &mut reader.to_mut().variant_scan.predicates;
            (projected, *predicates) = std::mem::take(predicates)
                .into_iter()
                .partition(|p| p.matches_projection(&scalar.column, &scalar.path));
        }
        let log_file_paths: Vec<String> = log_file_paths
            .into_iter()
            .map(|s| s.as_ref().to_owned())
            .collect();
        let (stream, already_projected) =
            if log_file_paths.is_empty() || options.is_read_optimized()? {
                (
                    reader
                        .read_base_file_stream(
                            base_file_path,
                            &options,
                            known_base_file_size,
                            &projected,
                        )
                        .await?,
                    false,
                )
            } else if self
                .serve_with_version_two(base_file_path, skips_merge(self.merge_type(&options)))?
            {
                reader
                    .stream_via_v2(
                        base_file_path,
                        known_base_file_size,
                        log_file_paths,
                        &options,
                    )
                    .await?
            } else {
                let read = reader.read_file_slice_from_paths_inner(
                    base_file_path,
                    log_file_paths,
                    &options,
                    None,
                );
                let batch = read.await?;
                (futures::stream::once(async { Ok(batch) }).boxed(), true)
            };
        if already_projected && projected.is_empty() {
            return Ok(stream);
        }
        Ok(match self.variant_scan.scalar.clone() {
            Some(scalar) => crate::util::concurrency::map_batches_ordered(stream, move |batch| {
                let batch = if already_projected {
                    batch
                } else {
                    scalar.finish_batch(batch)?
                };
                let Some((first, rest)) = projected.split_first() else {
                    return Ok(batch);
                };
                let values = batch.column(batch.schema().index_of(&scalar.column)?);
                let mask = rest.iter().try_fold(
                    first.compare_values(values)?,
                    |mask, predicate| -> Result<_> {
                        Ok(arrow::compute::and(
                            &mask,
                            &predicate.compare_values(values)?,
                        )?)
                    },
                )?;
                Ok(arrow::compute::filter_record_batch(&batch, &mask)?)
            })
            .try_filter(|batch| futures::future::ready(batch.num_rows() > 0))
            .boxed(),
            None => stream,
        })
    }

    /// Stream one merged slice through the merge-on-read reader.
    ///
    /// The eager sibling of this — [`Self::read_via_v2`] — holds the whole merged
    /// slice in memory, so `batch_size` means nothing to it and a `LIMIT` still
    /// pays for the entire merge. This decodes the base file one row group at a
    /// time and applies the same post-merge steps per batch, so the two agree row
    /// for row while peak memory tracks a row group.
    async fn stream_via_v2(
        &self,
        base_file_path: &str,
        known_base_file_size: Option<u64>,
        log_file_paths: Vec<String>,
        options: &ReadOptions,
    ) -> Result<(BoxStream<'static, Result<RecordBatch>>, bool)> {
        let data_schema = self
            .v2_slice_schema(base_file_path, &log_file_paths, options)
            .await?;
        if let Some(reason) = crate::file_group::reader_v2::adapter::refuse_reason(
            self.is_metadata_table(),
            data_schema.as_ref(),
        ) {
            return Err(reason);
        }

        let partition_path = std::path::Path::new(base_file_path)
            .parent()
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_default();

        // Per file slice — see the eager sibling.
        log::debug!("streaming '{base_file_path}' with file group reader version 2");
        let (pushdown, requested_schema) = if let Some(schema) = &data_schema {
            (
                self.filter_pushdown(options, schema, !log_file_paths.is_empty()),
                self.v2_requested_schema(options, schema)?,
            )
        } else {
            (None, None)
        };
        let (merged, projected) = crate::file_group::reader_v2::adapter::read_file_slice_stream(
            self.v2_reader_configs(options)?,
            self.storage.clone(),
            base_file_path,
            known_base_file_size,
            log_file_paths,
            partition_path,
            pushdown,
            data_schema,
            requested_schema,
            self.completion_gate_inputs.clone(),
            self.variant_scan.scalar.clone().filter(|s| {
                options
                    .projection
                    .as_ref()
                    .is_none_or(|names| names.contains(&s.column))
                    && !options
                        .filters
                        .iter()
                        .any(|f| f.field.eq_ignore_ascii_case(&s.column))
                    && !self
                        .variant_scan
                        .predicates
                        .iter()
                        .any(|p| p.column() == s.column)
            }),
            self.v2_parameters(),
        )
        .await?;

        // Per batch, in the same order the eager path applies them to the whole
        // slice: narrow an incremental read back to its window, then the caller's
        // filters and projection. Splitting the merge into batches must not
        // change what any of the three mean.
        let hudi_configs = self.hudi_configs.clone();
        let options = options.clone();
        let predicates = self.variant_scan.predicates.clone();
        let stream = merged.map(move |batch| {
            let batch = apply_commit_time_filter(&hudi_configs, batch?)?;
            apply_eager_options(&options, &predicates, batch)
        });
        Ok((Box::pin(stream), projected))
    }

    /// Reads a base file as a stream of record batches.
    ///
    /// Supports the following [ReadOptions]:
    /// - `batch_size`: Controls the number of rows per batch
    /// - `projection`: Pushes column selection to the base-file reader level
    /// - `filters`: Applied as a row-level mask after reading each batch (in addition to
    ///   any pruning that already happened upstream)
    async fn read_base_file_stream(
        &self,
        relative_path: &str,
        options: &ReadOptions,
        known_file_size: Option<u64>,
        projected_predicates: &[crate::expr::variant::VariantPredicate],
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let physical_variant = self.variant_scan.projection().map(|(column, _)| column);
        let default_batch_size: usize = self
            .hudi_configs
            .get_or_default(HudiReadConfig::StreamBatchSize)
            .into();
        let batch_size = options.batch_size()?.unwrap_or(default_batch_size);
        let mut read_options = BaseFileReadOptions::default().with_batch_size(batch_size);
        if let Some(size) = known_file_size {
            read_options = read_options.with_known_file_size(size);
        }

        if !self.variant_scan.predicates.is_empty() || !projected_predicates.is_empty() {
            let mut pruning = self.variant_scan.predicates.clone();
            pruning.extend_from_slice(projected_predicates);
            read_options = read_options.with_row_group_selector(
                crate::file_group::pushdown::variant_row_groups(pruning, None),
            );
        }

        let final_projection = options.projection.clone();
        let row_range = Arc::new(self.base_row_range(relative_path)?);
        let mut read_projection = self.read_projection(options)?;
        if let Some(columns) = &mut read_projection
            && row_range.is_some()
            && !columns.iter().any(|c| c == MetaField::CommitTime.as_ref())
        {
            columns.push(MetaField::CommitTime.as_ref().to_string());
        }
        let hudi_configs = self.hudi_configs.clone();
        let path = relative_path.to_string();
        let filters = Arc::new(options.filters.clone());
        let variant_predicates = Arc::new(self.variant_scan.predicates.clone());
        let final_projection = Arc::new(final_projection);
        // Validate once on first batch so typoed filter columns surface as errors
        // rather than silent no-ops in `filters_to_row_mask`.
        let validated = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reader = self.reader_for_path(&path)?;

        // What each batch must look like once read: the table's types for the
        // columns this read selected. Without this the streaming path returns the
        // base file's own schema while the eager path returns the table's, so the
        // two disagree on an evolved table — `Table::read` gives i64 where
        // `Table::read_stream` gives i32, and a caller that declared the table's
        // schema up front (the DataFusion scan does) is handed batches that do
        // not match it.
        //
        // Reconciling needs the base file's own columns, which only its footer
        // can say. The projection is therefore chosen from inside the open, so
        // the footer that answers the schema also serves the read.
        let target_slot: Arc<std::sync::Mutex<Option<Arc<arrow_schema::Schema>>>> = Arc::default();
        let base_stream = if self.data_schema_override.is_some() && !relative_path.is_empty() {
            let slot = target_slot.clone();
            let read_projection = read_projection.clone();
            let open_options = read_options.clone();
            reader
                .read_stream_with_schema(
                    &path,
                    open_options,
                    Box::new(move |schemas| {
                        let base_file_schema = &schemas.stream;
                        if let Some(cols) = &read_projection {
                            // A column the table has but this base file does not
                            // cannot be selected from it — the parquet reader
                            // rejects an unknown column outright. It is
                            // null-filled by the reconciliation below instead.
                            let selectable: Vec<String> = cols
                                .iter()
                                .filter(|name| base_file_schema.index_of(name).is_ok())
                                .cloned()
                                .collect();
                            read_options = read_options.with_projection(selectable);
                        }
                        *slot.lock().unwrap_or_else(|p| p.into_inner()) = self
                            .stream_target_schema(
                                Some(base_file_schema),
                                &read_projection,
                                physical_variant,
                            )
                            .map(Arc::new);
                        Ok(read_options)
                    }),
                )
                .map_err(|e| ReadFileSliceError(format!("Failed to read path {path}: {e:?}")))
                .await?
        } else {
            if let Some(cols) = &read_projection {
                read_options = read_options.with_projection(cols.clone());
            }
            *target_slot.lock().unwrap_or_else(|p| p.into_inner()) = self
                .stream_target_schema(None, &read_projection, physical_variant)
                .map(Arc::new);
            reader
                .read_stream(&path, read_options)
                .map_err(|e| ReadFileSliceError(format!("Failed to read path {path}: {e:?}")))
                .await?
        };
        let target_schema = Arc::new(target_slot.lock().unwrap_or_else(|p| p.into_inner()).take());

        // Apply: reconcile to the table's schema → commit time → structured
        // filters → final projection. Reconciliation comes first so a filter and
        // the commit-time mask compare against the same types the eager path
        // gives them.
        let stream = base_stream.into_stream().filter_map(move |result| {
            let hudi_configs = hudi_configs.clone();
            let filters = filters.clone();
            let variant_predicates = variant_predicates.clone();
            let final_projection = final_projection.clone();
            let validated = validated.clone();
            let target_schema = target_schema.clone();
            let row_range = row_range.clone();
            async move {
                match result {
                    Err(e) => Some(Err(ReadFileSliceError(format!(
                        "Failed to read batch: {e:?}"
                    )))),
                    Ok(batch) => {
                        let batch = match target_schema.as_ref() {
                            Some(target) => {
                                match crate::schema::batch_evolution::project_batch_to_schema(
                                    &batch, target,
                                ) {
                                    Err(e) => return Some(Err(e)),
                                    Ok(b) => b,
                                }
                            }
                            None => batch,
                        };
                        if !validated.load(std::sync::atomic::Ordering::Relaxed) {
                            if let Err(e) =
                                validate_fields_against_schemas(&filters, [batch.schema().as_ref()])
                            {
                                return Some(Err(e));
                            }
                            validated.store(true, std::sync::atomic::Ordering::Relaxed);
                        }
                        let batch = match keep_rows_in_range(row_range.as_ref().as_ref(), batch)
                            .and_then(|batch| apply_commit_time_filter(&hudi_configs, batch))
                        {
                            Err(e) => return Some(Err(e)),
                            Ok(b) if b.num_rows() == 0 => return None,
                            Ok(b) => b,
                        };
                        let batch = match apply_filter_mask(&filters, &variant_predicates, batch) {
                            Err(e) => return Some(Err(e)),
                            Ok(b) if b.num_rows() == 0 => return None,
                            Ok(b) => b,
                        };
                        // Project down to the user's requested columns (no-op if we
                        // didn't have to widen the read projection).
                        let batch = match project_batch_by_names(batch, final_projection.as_deref())
                        {
                            Err(e) => return Some(Err(e)),
                            Ok(b) => b,
                        };
                        Some(Ok(batch))
                    }
                }
            }
        });

        Ok(Box::pin(stream))
    }

    /// Describe the blocks of one log file, without decoding its data records.
    ///
    /// `log_file_path` is relative to the table's base path. Every block is
    /// returned, in file order, including corrupt blocks, rollback blocks, and
    /// blocks written by a commit that did not complete.
    ///
    /// # Errors
    ///
    /// Fails when the file cannot be read, or when a block that is not corrupt
    /// has a header or content that cannot be parsed.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example() -> hudi_core::error::Result<()> {
    /// use hudi_core::file_group::reader::FileGroupReader;
    ///
    /// let options: [(&str, &str); 0] = [];
    /// let reader = FileGroupReader::new_with_options("/tmp/trips", options).await?;
    /// let path = "city=chennai/.f1-0_20250101000000000.log.1_0-1-1";
    /// for block in reader.read_log_blocks(path).await? {
    ///     println!("{:?} at {}: {:?}", block.block_type, block.offset, block.record_count);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn read_log_blocks(&self, log_file_path: &str) -> Result<Vec<LogBlockSummary>> {
        boxed(async {
            LogFileReader::new_streaming(
                self.hudi_configs.clone(),
                self.storage.clone(),
                log_file_path,
            )
            .await?
            .read_block_summaries()
            .await
            .map_err(|e| error_at(log_file_path, e))
        })
        .await
    }

    /// Read the records stored in the given log files, without merging them.
    ///
    /// `log_file_paths` are relative to the table's base path and are read in the
    /// given order, and the blocks of each file in file order. At most `limit`
    /// records are returned, or all of them when it is `None`. The limit bounds
    /// what is returned, not what is decoded: blocks after it are not read, but
    /// the block it falls in is decoded whole.
    ///
    /// This shows what the files hold, not what a query returns: a key that was
    /// written twice appears twice, and records are returned even if they were
    /// later deleted or rolled back, or their commit did not complete. Only the
    /// records of data blocks are returned: the keys of a delete block are not,
    /// and rollback and corrupt blocks are passed over; [`Self::read_log_blocks`]
    /// lists them.
    ///
    /// Each batch has the columns its block was written with. Batches can differ in
    /// schema, for example when the table's schema changed between writes, or for
    /// partial updates, which hold only the updated columns.
    ///
    /// All returned records are held in memory, so set a limit for large files.
    ///
    /// # Errors
    ///
    /// Fails when a file cannot be read, or when a block that is not corrupt
    /// cannot be parsed.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example() -> hudi_core::error::Result<()> {
    /// use hudi_core::file_group::reader::FileGroupReader;
    ///
    /// let options: [(&str, &str); 0] = [];
    /// let reader = FileGroupReader::new_with_options("/tmp/trips", options).await?;
    /// let path = "city=chennai/.f1-0_20250101000000000.log.1_0-1-1";
    /// for batch in reader.read_log_records([path], Some(10)).await? {
    ///     println!("{} records", batch.num_rows());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn read_log_records<I, S>(
        &self,
        log_file_paths: I,
        limit: Option<usize>,
    ) -> Result<Vec<RecordBatch>>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let log_file_paths = owned_paths(log_file_paths);
        boxed(async move {
            let mut remaining = limit.unwrap_or(usize::MAX);
            let mut batches = Vec::new();
            for path in &log_file_paths {
                if remaining == 0 {
                    break;
                }
                let mut reader = LogFileReader::new_streaming(
                    self.hudi_configs.clone(),
                    self.storage.clone(),
                    path,
                )
                .await?;
                let read = reader
                    .read_data_batches(remaining)
                    .await
                    .map_err(|e| error_at(path, e))?;
                remaining -= read.iter().map(RecordBatch::num_rows).sum::<usize>();
                batches.extend(read);
            }
            Ok(batches)
        })
        .await
    }

    // =========================================================================
    // Metadata table
    //
    // Only the predicate lives here. Reading a metadata table file slice is a
    // different job — HFile base files and HFile log blocks — and lives in
    // `metadata::table::reader`. This stays because it is public API, and
    // because a caller choosing a read path needs to ask the question.
    // =========================================================================

    /// Check if this reader is configured for a metadata table.
    ///
    /// Detection is based on the base path ending with `.hoodie/metadata`.
    pub fn is_metadata_table(&self) -> bool {
        let base_path: String = self
            .hudi_configs
            .get_or_default(HudiTableConfig::BasePath)
            .into();
        crate::util::path::is_metadata_table_path(&base_path)
    }
}

fn owned_paths<I, S>(paths: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    paths.into_iter().map(|s| s.as_ref().to_string()).collect()
}

/// Whether the read keeps only the rows of some commits, which it tells apart
/// by `_hoodie_commit_time`.
///
/// # Errors
///
/// [`CoreError::Unsupported`] when the read asks for that and the table does not
/// populate the meta fields. `Table` refuses such a read before it gets here; a
/// reader built without a `Table` must not answer it with every row of the file.
fn commit_time_filter_applies(configs: &HudiConfigs) -> Result<bool> {
    let selects_commits = configs.contains(HudiInternalConfig::IncrementalInstantTimes.as_ref())
        || configs.try_get(HudiReadConfig::StartTimestamp)?.is_some();
    if selects_commits {
        require_commit_metadata(configs)?;
    }
    Ok(selects_commits)
}

pub(crate) fn commit_time_membership_mask(
    admitted: &InstantRange,
    batch: &RecordBatch,
) -> Result<BooleanArray> {
    let col_name = MetaField::CommitTime.as_ref();
    let column = batch
        .column_by_name(col_name)
        .ok_or_else(|| ReadFileSliceError(format!("Column {col_name} not found")))?;
    let commit_times = column
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .ok_or_else(|| ReadFileSliceError(format!("Column {col_name} is not a string column")))?;

    use arrow_array::Array;
    Ok((0..batch.num_rows())
        .map(|i| {
            !commit_times.is_null(i) && admitted.is_in_range_lexicographic(commit_times.value(i))
        })
        .collect::<BooleanArray>())
}

/// The range to test each row of a base file against, when the file was written
/// after the range ends (see [`InstantRange::ends_before`]). `None` when the
/// file's own commit decides for all of its rows, so an ordinary read does not
/// need the commit times, or when the table does not store them per row.
pub(crate) fn base_row_range<'a>(
    range: &'a InstantRange,
    base_file_commit_time: Option<&str>,
    populates_meta_fields: bool,
    is_metadata_table: bool,
) -> Option<&'a InstantRange> {
    let per_row = populates_meta_fields
        && !is_metadata_table
        && base_file_commit_time.is_some_and(|instant| range.ends_before(instant));
    per_row.then_some(range)
}

/// Keep the rows whose own commit is in `range`, or every row without a range.
pub(crate) fn keep_rows_in_range(
    range: Option<&InstantRange>,
    batch: RecordBatch,
) -> Result<RecordBatch> {
    let Some(range) = range else {
        return Ok(batch);
    };
    let mask = commit_time_membership_mask(range, &batch)?;
    Ok(filter_record_batch(&batch, &mask)?)
}

fn create_commit_time_filter_mask(
    hudi_configs: &HudiConfigs,
    batch: &RecordBatch,
) -> Result<Option<BooleanArray>> {
    if !commit_time_filter_applies(hudi_configs)? {
        return Ok(None);
    }

    if let Some(admitted) = exact_instant_range(hudi_configs)? {
        return commit_time_membership_mask(&admitted, batch).map(Some);
    }

    let start_ts: Option<String> = hudi_configs
        .try_get(HudiReadConfig::StartTimestamp)?
        .map(|v| v.into());
    if start_ts.is_none() {
        return Ok(None);
    }

    let mut and_filters: Vec<SchemableFilter> = Vec::new();
    let schema = MetaField::schema();

    if let Some(start) = start_ts {
        let filter = Filter::try_from((MetaField::CommitTime.as_ref(), ">", start.as_str()))?;
        and_filters.push(SchemableFilter::try_from((filter, schema.as_ref()))?);
    }

    if let Some(end) = hudi_configs
        .try_get(HudiReadConfig::EndTimestamp)?
        .map(|v| -> String { v.into() })
    {
        let filter = Filter::try_from((MetaField::CommitTime.as_ref(), "<=", end.as_str()))?;
        and_filters.push(SchemableFilter::try_from((filter, schema.as_ref()))?);
    }

    if and_filters.is_empty() {
        return Ok(None);
    }

    let mut mask = BooleanArray::from(vec![true; batch.num_rows()]);
    for filter in &and_filters {
        let col_name = filter.field.name().as_str();
        let col_values = batch
            .column_by_name(col_name)
            .ok_or_else(|| ReadFileSliceError(format!("Column {col_name} not found")))?;
        let comparison = filter.apply_comparison(col_values)?;
        mask = and(&mask, &comparison)?;
    }

    Ok(Some(mask))
}

/// Apply structured filters and projection to an eager [`RecordBatch`].
///
/// All `options.filters` must target columns present in the batch — at file-group
/// level no upstream partition pruning has happened, so a filter on a column that
/// isn't in the batch can never apply and is rejected with a schema error. Callers
/// going through `Table` strip filters on dropped partition columns before reaching
/// here; direct `FileGroupReader` callers must not pass such filters.
fn apply_eager_options(
    options: &ReadOptions,
    predicates: &[crate::expr::variant::VariantPredicate],
    batch: RecordBatch,
) -> Result<RecordBatch> {
    validate_fields_against_schemas(&options.filters, [batch.schema().as_ref()])?;
    let batch = apply_filter_mask(&options.filters, predicates, batch)?;
    project_batch_by_names(batch, options.projection.as_deref())
}

/// Apply commit time filtering to a record batch.
fn apply_commit_time_filter(hudi_configs: &HudiConfigs, batch: RecordBatch) -> Result<RecordBatch> {
    match create_commit_time_filter_mask(hudi_configs, &batch)? {
        Some(mask) => filter_record_batch(&batch, &mask)
            .map_err(|e| ReadFileSliceError(format!("Failed to filter records: {e:?}"))),
        None => Ok(batch),
    }
}

/// Apply structured filters as a row mask on the batch.
///
/// Filters whose field is not present in the batch (e.g., partition columns already
/// pruned upstream) are skipped — see [`crate::expr::filter::filters_to_row_mask`].
fn apply_filter_mask(
    filters: &[Filter],
    predicates: &[crate::expr::variant::VariantPredicate],
    batch: RecordBatch,
) -> Result<RecordBatch> {
    if filters.is_empty() && predicates.is_empty() {
        return Ok(batch);
    }
    let mut mask = filters_to_row_mask(filters, &batch)?;
    for predicate in predicates {
        mask = arrow::compute::and(&mask, &predicate.evaluate(&batch)?)?;
    }
    filter_record_batch(&batch, &mask)
        .map_err(|e| ReadFileSliceError(format!("Failed to apply filter mask: {e:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Result;
    use crate::config::util::empty_options;
    use crate::error::CoreError;
    use crate::file_group::base_file::BaseFile;
    use crate::file_group::file_slice::FileSlice;
    use crate::file_group::log_file::log_block::BlockMetadataKey;
    use arrow::array::{ArrayRef, Int64Array, StringArray};
    use arrow::record_batch::RecordBatch;
    use arrow_schema::{DataType, Field, Schema};
    use std::fs::canonicalize;
    use std::path::PathBuf;
    use std::str::FromStr;
    use std::sync::Arc;
    use url::Url;

    /// The directory and file name of a log file that holds one block.
    fn log_file_fixture(name: &str) -> (PathBuf, String) {
        let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let dir = match name {
            "hfile" => crate_dir.join("../test/data/metadata_bloom_filters_slice"),
            _ => crate_dir.join("tests/data/log_files").join(name),
        };
        let dir = canonicalize(dir).unwrap();
        let file = std::fs::read_dir(&dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .find(|file| file.contains(".log.") && !file.ends_with(".crc"))
            .unwrap();
        (dir, file)
    }

    fn log_file_bytes(name: &str) -> Vec<u8> {
        let (dir, file) = log_file_fixture(name);
        std::fs::read(dir.join(file)).unwrap()
    }

    fn replace_once(bytes: &[u8], from: &[u8], to: &[u8]) -> Vec<u8> {
        let at = bytes.windows(from.len()).position(|w| w == from).unwrap();
        [&bytes[..at], to, &bytes[at + from.len()..]].concat()
    }

    fn reader_at(dir: &std::path::Path) -> FileGroupReader {
        FileGroupReader::new_with_resolved_options(
            Url::from_directory_path(dir).unwrap().as_str(),
            [
                (HudiTableConfig::TableName.as_ref(), "t"),
                (HudiTableConfig::TableType.as_ref(), "MERGE_ON_READ"),
                (HudiTableConfig::TableVersion.as_ref(), "8"),
                (HudiTableConfig::TimelineLayoutVersion.as_ref(), "2"),
            ],
            empty_options(),
        )
        .unwrap()
    }

    fn row_counts(batches: &[RecordBatch]) -> Vec<usize> {
        batches.iter().map(RecordBatch::num_rows).collect()
    }

    /// Every data block format decodes to the rows it stores.
    #[tokio::test]
    async fn test_read_log_records_returns_the_rows_of_each_data_format() -> Result<()> {
        for (name, key_column) in [
            ("valid_log_avro_data", "_hoodie_record_key"),
            ("valid_log_parquet_data", "_hoodie_record_key"),
            ("hfile", "key"),
        ] {
            let (dir, file) = log_file_fixture(name);
            let reader = reader_at(&dir);
            let expected = reader.read_log_blocks(&file).await?[0]
                .record_count
                .unwrap();

            let batches = reader.read_log_records([&file], None).await?;

            assert!(expected > 0, "{name}");
            assert_eq!(row_counts(&batches).iter().sum::<usize>() as u64, expected);
            for batch in &batches {
                let keys = batch.column_by_name(key_column).unwrap();
                let keys = keys.as_any().downcast_ref::<StringArray>().unwrap();
                assert!(keys.iter().all(|k| k.is_some_and(|k| !k.is_empty())));
            }
        }
        Ok(())
    }

    /// A CDC block has the layout of an Avro data block, and is read like one.
    #[tokio::test]
    async fn test_read_log_records_returns_the_rows_of_a_cdc_block() -> Result<()> {
        let avro = log_file_bytes("valid_log_avro_data");
        let mut cdc = avro.clone();
        // The block type follows the magic, the length and the format version.
        cdc[18..22].copy_from_slice(&6u32.to_be_bytes());
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("avro.log"), avro).unwrap();
        std::fs::write(dir.path().join("cdc.log"), cdc).unwrap();
        let reader = reader_at(dir.path());

        let blocks = reader.read_log_blocks("cdc.log").await?;
        assert_eq!(blocks[0].block_type.java_name(), "CDC_DATA_BLOCK");
        assert_eq!(
            reader.read_log_records(["cdc.log"], None).await?,
            reader.read_log_records(["avro.log"], None).await?
        );
        Ok(())
    }

    /// A partial update holds only the updated columns, and stays that way.
    #[tokio::test]
    async fn test_read_log_records_keeps_the_columns_of_a_partial_update() -> Result<()> {
        use crate::table::Table;
        use hudi_test::QuickstartTripsTable;

        let path = QuickstartTripsTable::MorLayoutPartialUpdate.path_to_mor_avro();
        let table = Table::new(&path).await?;
        let file_slice = table.get_file_slices(&ReadOptions::new()).await?.remove(0);
        let log_paths = file_slice
            .log_files
            .iter()
            .map(|log_file| file_slice.log_file_relative_path(log_file))
            .collect::<Result<Vec<_>>>()?;
        let reader = reader_at(std::path::Path::new(&path));

        let blocks = reader.read_log_blocks(&log_paths[0]).await?;
        assert_eq!(
            blocks[0].header.get(&BlockMetadataKey::IsPartial).unwrap(),
            "true"
        );
        let batches = reader.read_log_records(&log_paths, None).await?;

        assert_eq!(row_counts(&batches), [2]);
        let table_columns = table.get_schema_with_meta_fields().await?.fields().len();
        assert!(batches[0].num_columns() < table_columns);
        Ok(())
    }

    /// A record is returned although a later block rolls its commit back, and
    /// the blocks without records do not end the read.
    #[tokio::test]
    async fn test_read_log_records_passes_over_blocks_without_records() -> Result<()> {
        let avro = log_file_bytes("valid_log_avro_data");
        let mut bytes = avro.clone();
        bytes.extend(log_file_bytes("valid_log_delete"));
        // The rollback targets the commit that wrote the Avro block.
        let rollback = log_file_bytes("valid_log_rollback");
        bytes.extend(replace_once(
            &rollback,
            b"20250126040826878",
            b"20250316025828811",
        ));
        bytes.extend(&avro[..avro.len() / 2]);
        bytes.extend(log_file_bytes("hfile"));
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("mixed.log"), bytes).unwrap();
        let reader = reader_at(dir.path());
        let blocks = reader.read_log_blocks("mixed.log").await?;
        assert!(blocks[0].instant_time().is_some());
        assert_eq!(blocks[2].target_instant_time(), blocks[0].instant_time());
        let types: Vec<_> = blocks.iter().map(|b| b.block_type.java_name()).collect();
        assert_eq!(
            types,
            [
                "AVRO_DATA_BLOCK",
                "DELETE_BLOCK",
                "COMMAND_BLOCK",
                "CORRUPT_BLOCK",
                "HFILE_DATA_BLOCK"
            ]
        );

        let batches = reader.read_log_records(["mixed.log"], None).await?;

        let mut expected = Vec::new();
        for name in ["valid_log_avro_data", "hfile"] {
            let (dir, file) = log_file_fixture(name);
            expected.extend(reader_at(&dir).read_log_records([file], None).await?);
        }
        assert_eq!(batches, expected);
        assert_ne!(batches[0].schema(), batches.last().unwrap().schema());
        Ok(())
    }

    /// The limit spans files and blocks, and a file past it is not opened.
    #[tokio::test]
    async fn test_read_log_records_stops_at_the_limit() -> Result<()> {
        let dir = tempfile::tempdir().unwrap();
        let bytes = log_file_bytes("hfile");
        std::fs::write(dir.path().join("1.log"), &bytes).unwrap();
        std::fs::write(dir.path().join("2.log"), &bytes).unwrap();
        let reader = reader_at(dir.path());
        let all = reader.read_log_records(["1.log", "2.log"], None).await?;
        let rows = all[0].num_rows();
        assert!(rows > 1);
        assert_eq!(row_counts(&all), [rows, rows]);

        for (limit, expected) in [
            (0, vec![]),
            (1, vec![1]),
            (rows, vec![rows]),
            (rows + 1, vec![rows, 1]),
            (rows * 3, vec![rows, rows]),
        ] {
            let batches = reader
                .read_log_records(["1.log", "2.log"], Some(limit))
                .await?;
            assert_eq!(row_counts(&batches), expected, "limit {limit}");
        }
        let first = reader
            .read_log_records(["1.log", "missing.log"], Some(1))
            .await?;
        assert_eq!(first, [all[0].slice(0, 1)]);
        Ok(())
    }

    /// A block decodes to several batches, and the limit can end on the edge of one.
    #[tokio::test]
    async fn test_read_log_records_limits_a_block_of_several_batches() -> Result<()> {
        use crate::file_group::log_file::log_format::MAGIC;

        let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(0..2000));
        let rows = RecordBatch::try_from_iter([("id", ids)]).unwrap();
        let mut content = Vec::new();
        let mut writer =
            parquet::arrow::ArrowWriter::try_new(&mut content, rows.schema(), None).unwrap();
        writer.write(&rows).unwrap();
        writer.close().unwrap();
        // Format version, block type (Parquet), no header entries.
        let mut block = [1u32, 5, 0].map(u32::to_be_bytes).concat();
        block.extend((content.len() as u64).to_be_bytes());
        block.extend(content);
        block.extend(0u32.to_be_bytes());
        let length = block.len() as u64 + 8;
        let mut bytes = MAGIC.to_vec();
        bytes.extend(length.to_be_bytes());
        bytes.extend(block);
        bytes.extend((length + MAGIC.len() as u64).to_be_bytes());
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("large.log"), bytes).unwrap();
        let reader = reader_at(dir.path());

        for (limit, expected) in [
            (None, vec![1024, 976]),
            (Some(1000), vec![1000]),
            (Some(1024), vec![1024]),
            (Some(1025), vec![1024, 1]),
        ] {
            let batches = reader.read_log_records(["large.log"], limit).await?;
            assert_eq!(row_counts(&batches), expected, "limit {limit:?}");
            let read = arrow::compute::concat_batches(&rows.schema(), &batches).unwrap();
            assert_eq!(read, rows.slice(0, read.num_rows()));
        }
        Ok(())
    }

    /// A block that cannot be decoded is an error that says where it is, unless
    /// the limit is reached before it.
    #[tokio::test]
    async fn test_read_log_records_reports_a_block_it_cannot_decode() -> Result<()> {
        let good = log_file_bytes("valid_log_avro_data");
        let mut bytes = good.clone();
        let mut undecodable = good.clone();
        // The last such field is the version of the block's content.
        let version_at = good.windows(4).rposition(|w| w == [0, 0, 0, 3]).unwrap();
        undecodable[version_at + 3] = 9;
        bytes.extend(undecodable);
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("bad.log"), bytes).unwrap();
        let reader = reader_at(dir.path());

        let err = reader
            .read_log_records(["bad.log"], None)
            .await
            .unwrap_err();
        let place = format!("bad.log: block at offset {}: ", good.len());
        assert!(matches!(err, CoreError::LogBlockError(_)), "got: {err:?}");
        assert!(err.to_string().starts_with(&place), "got: {err}");

        let batches = reader.read_log_records(["bad.log"], Some(1)).await?;
        assert_eq!(row_counts(&batches), [1]);
        Ok(())
    }

    /// A block whose records cannot be counted is an error that says where it is.
    #[tokio::test]
    async fn test_read_log_blocks_reports_a_block_it_cannot_count() {
        let good = log_file_bytes("valid_log_avro_data");
        // Avro content in a block marked as HFile has no HFile trailer to read.
        let mut uncountable = good.clone();
        uncountable[18..22].copy_from_slice(&4u32.to_be_bytes());
        let dir = tempfile::tempdir().unwrap();
        let bytes = [good.clone(), uncountable].concat();
        std::fs::write(dir.path().join("bad.log"), bytes).unwrap();

        let err = reader_at(dir.path())
            .read_log_blocks("bad.log")
            .await
            .unwrap_err();
        let place = format!("bad.log: block at offset {}: ", good.len());
        assert!(err.to_string().contains(&place), "got: {err}");
    }

    /// A data block marked as a command block is not passed over.
    #[tokio::test]
    async fn test_a_command_block_with_content_is_an_error() {
        let mut bytes = log_file_bytes("valid_log_avro_data");
        bytes[18..22].copy_from_slice(&0u32.to_be_bytes());
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("bad.log"), bytes).unwrap();
        let reader = reader_at(dir.path());
        for err in [
            reader.read_log_blocks("bad.log").await.unwrap_err(),
            reader
                .read_log_records(["bad.log"], None)
                .await
                .unwrap_err(),
        ] {
            assert!(err.to_string().contains("Command block has"), "got: {err}");
        }
    }

    /// A filtered slice read reaches the parquet reader: with two rows per
    /// row group, a key filter fetches one row group of the file.
    #[tokio::test]
    async fn all_columns_keep_the_physical_variant_for_scalar_extraction() -> Result<()> {
        use crate::expr::variant::TypedVariantPath;
        use crate::table::Table;
        let path = hudi_test::variant::variant_table_path("variant_shredded_cow");
        let table = Table::new(path.to_str().unwrap()).await?;
        let options = ReadOptions::new();
        let file = table
            .get_file_slices(&options)
            .await?
            .remove(0)
            .base_file_relative_path()?
            .unwrap();
        let reader = table
            .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
            .await?
            .with_variant_scan(VariantScan::default().with_projection(
                "v",
                TypedVariantPath::new("a", arrow_schema::DataType::Int32)?,
            ));
        let mut stream = reader
            .read_base_file_stream(&file, &options, None, &[])
            .await?;
        let batch = stream.next().await.unwrap()?;
        let schema = batch.schema();
        assert!(schema.field_with_name("id").is_ok());
        assert!(
            matches!(schema.field_with_name("v")?.data_type(), arrow_schema::DataType::Struct(fields) if fields.find("typed_value").is_some())
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_filters_prune_row_groups_of_a_slice_read() {
        use crate::table::Table;
        use arrow_array::{Int64Array, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        use std::sync::atomic::Ordering::Relaxed;

        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_option("hoodie.parquet.block.size", "2048")
            .with_option("hoodie.copyonwrite.record.size.estimate", "1024")
            .create()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(
                    (0..10).map(|i| format!("k{i:02}")).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from_iter_values(0..10)),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();
        let base_file = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .find(|name| name.ends_with(".parquet"))
            .unwrap();

        let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let reader = table
            .create_file_group_reader_with_options(
                Some(&ReadOptions::new()),
                std::iter::empty::<(&str, &str)>(),
            )
            .await
            .unwrap();
        let volume = reader.storage.read_volume();
        let options = ReadOptions::new()
            .with_filters([("id", "=", "k05")])
            .unwrap();
        let batch = reader
            .read_file_slice_from_paths(&base_file, Vec::<String>::new(), &options)
            .await
            .unwrap();
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(volume.file_row_groups.load(Relaxed), 5);
        assert_eq!(volume.row_groups_read.load(Relaxed), 1);
    }

    #[tokio::test]
    async fn variant_pruning_keeps_sparse_row_groups() {
        use crate::expr::{filter::col, variant::VariantPredicate};
        use crate::table::{AppendOptions, Table};
        use arrow_array::{ArrayRef, Int32Array, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        use parquet::variant::json_to_variant;
        use std::sync::atomic::Ordering::Relaxed;
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("variant_groups")
            .with_record_key_fields(["id"])
            .with_option("hoodie.parquet.block.size", "2048")
            .with_option("hoodie.copyonwrite.record.size.estimate", "1024")
            .create()
            .await
            .unwrap();
        let json: ArrayRef = Arc::new(StringArray::from(vec![
            "1", "2", r#""bad""#, "3", "100", "101",
        ]));
        let variants = json_to_variant(&json).unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            variants.field("v"),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from_iter_values(0..6)),
                Arc::new(variants.into_inner()),
            ],
        )
        .unwrap();
        table
            .append_with(
                [batch],
                AppendOptions {
                    variant_shredding: [("v".into(), DataType::Int64)].into(),
                },
            )
            .await
            .unwrap();
        let file = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .find(|n| n.ends_with(".parquet"))
            .unwrap();
        let reader = table
            .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
            .await
            .unwrap();
        let volume = reader.storage.read_volume();
        let scan = VariantScan::default().with_predicate(
            VariantPredicate::new(col("v").eq("100"), "", DataType::Int64).unwrap(),
        );
        let reader = reader.with_variant_scan(scan.clone());
        let options = ReadOptions::new();
        use futures::TryStreamExt;
        let batches: Vec<_> = reader
            .read_file_slice_from_paths_stream(&file, Vec::<String>::new(), &options)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(volume.file_row_groups.load(Relaxed), 3);
        assert_eq!(volume.row_groups_read.load(Relaxed), 2);

        // Table::read builds its own reader and counters. Make decoding the
        // excluded group fail so the public eager path must actually skip it.
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use std::io::{Seek, SeekFrom, Write};
        let path = dir.path().join(file);
        let parquet = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
        let (offset, len) = parquet
            .metadata()
            .row_group(0)
            .columns()
            .iter()
            .find(|c| c.column_path().string() == "id")
            .unwrap()
            .byte_range();
        let mut bytes = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        bytes.seek(SeekFrom::Start(offset)).unwrap();
        bytes.write_all(&vec![0xff; len as usize]).unwrap();

        assert!(table.read(&ReadOptions::new()).await.is_err());
        let batches = table.read_with_variant(&options, scan).await.unwrap();
        let ids: Vec<_> = batches
            .iter()
            .flat_map(|b| {
                b.column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        assert_eq!(ids, [4]);
    }

    /// A filtered slice read skips the pages of a surviving row group that the
    /// page index rules out: one row group cut into 1024-row pages, and a key
    /// filter only one of those pages can match.
    #[tokio::test]
    async fn test_filters_prune_pages_of_a_slice_read() {
        use crate::table::Table;
        use arrow_array::{Int64Array, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
        use parquet::file::metadata::PageIndexPolicy;
        use std::sync::atomic::Ordering::Relaxed;

        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            // A page is cut at every write batch once it passes this size.
            .with_option("hoodie.parquet.page.size", "1")
            .with_option("hoodie.parquet.dictionary.enabled", "false")
            .create()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(
                    (0..4096).map(|i| format!("k{i:04}")).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from_iter_values(0..4096)),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();
        let base_file = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .find(|name| name.ends_with(".parquet"))
            .unwrap();

        // The file has to have several pages in its one row group for the
        // read below to have anything to skip.
        let file = std::fs::File::open(dir.path().join(&base_file)).unwrap();
        let footer = ParquetRecordBatchReaderBuilder::try_new_with_options(
            file,
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
        )
        .unwrap()
        .metadata()
        .clone();
        assert_eq!(footer.num_row_groups(), 1);
        let row_group = footer.row_group(0);
        let id_column = row_group
            .columns()
            .iter()
            .position(|c| c.column_descr().name() == "id")
            .unwrap();
        let pages = footer.offset_index().unwrap()[0][id_column].page_locations();
        assert!(
            pages.len() > 2,
            "expected several pages, got {}",
            pages.len()
        );
        // Every row but those of the one page that can hold the key.
        let rows = row_group.num_rows() as u64;
        let page = pages
            .iter()
            .rposition(|p| p.first_row_index <= 2500)
            .unwrap();
        let page_end = pages
            .get(page + 1)
            .map_or(rows, |next| next.first_row_index as u64);
        let skippable = rows - (page_end - pages[page].first_row_index as u64);
        let row_group_bytes: i64 = row_group
            .columns()
            .iter()
            .map(|c| c.compressed_size())
            .sum();

        let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let reader = table
            .create_file_group_reader_with_options(
                Some(&ReadOptions::new()),
                std::iter::empty::<(&str, &str)>(),
            )
            .await
            .unwrap();
        let volume = reader.storage.read_volume();
        let options = ReadOptions::new()
            .with_filters([("id", "=", "k2500")])
            .unwrap();
        let batch = reader
            .read_file_slice_from_paths(&base_file, Vec::<String>::new(), &options)
            .await
            .unwrap();
        assert_eq!(batch.num_rows(), 1);
        let values = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.value(0), 2500);
        assert_eq!(volume.row_groups_read.load(Relaxed), 1);
        // Reading the whole row group fetches every column chunk in full.
        let bytes_read = volume.bytes_read.load(Relaxed);
        assert!(
            bytes_read < row_group_bytes as u64,
            "read {bytes_read} bytes, the whole row group is {row_group_bytes}"
        );
        assert_eq!(volume.rows_skipped_by_page_index.load(Relaxed), skippable);
    }

    /// On a slice whose log files merge, the record key half of a mixed
    /// filter still reaches the parquet reader, and the merged update wins.
    #[tokio::test]
    async fn test_key_filters_prune_row_groups_of_a_merging_slice_read() {
        use crate::config::table::TableTypeValue;
        use crate::table::Table;
        use arrow_array::{Int64Array, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        use std::sync::atomic::Ordering::Relaxed;

        let dir = tempfile::tempdir().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = |ids: Vec<String>, values: Vec<i64>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(ids)),
                    Arc::new(Int64Array::from(values)),
                ],
            )
            .unwrap()
        };
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_option("hoodie.parquet.block.size", "2048")
            .with_option("hoodie.copyonwrite.record.size.estimate", "1024")
            .create()
            .await
            .unwrap();
        table
            .append([batch(
                (0..10).map(|i| format!("k{i:02}")).collect(),
                (0..10).collect(),
            )])
            .await
            .unwrap();
        table
            .upsert([batch(vec!["k05".to_string()], vec![500])])
            .await
            .unwrap();
        let names: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        let base_file = names.iter().find(|n| n.ends_with(".parquet")).unwrap();
        let log_files: Vec<&String> = names.iter().filter(|n| n.contains(".log.")).collect();
        assert_eq!(log_files.len(), 1, "the upsert went to a log");

        let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let reader = table
            .create_file_group_reader_with_options(
                Some(&ReadOptions::new()),
                std::iter::empty::<(&str, &str)>(),
            )
            .await
            .unwrap();
        let volume = reader.storage.read_volume();
        let options = ReadOptions::new()
            .with_filters([("id", "=", "k05"), ("value", "=", "500")])
            .unwrap();
        let batch = reader
            .read_file_slice_from_paths(base_file, log_files, &options)
            .await
            .unwrap();
        assert_eq!(batch.num_rows(), 1);
        let values = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(values.value(0), 500);
        assert_eq!(volume.file_row_groups.load(Relaxed), 5);
        assert_eq!(volume.row_groups_read.load(Relaxed), 1);
    }

    const TEST_SAMPLE_BASE_FILE: &str =
        "a079bdb3-731c-4894-b855-abfcd6921007-0_0-203-274_20240418173551906.parquet";

    fn get_non_existent_base_uri() -> String {
        "file:///non-existent-path/table".to_string()
    }

    fn get_base_uri_with_valid_props() -> String {
        let url = Url::from_file_path(
            canonicalize(
                PathBuf::from("tests")
                    .join("data")
                    .join("table_props_valid"),
            )
            .unwrap(),
        )
        .unwrap();
        url.as_ref().to_string()
    }

    fn get_base_uri_with_valid_props_minimum() -> String {
        let url = Url::from_file_path(
            canonicalize(
                PathBuf::from("tests")
                    .join("data")
                    .join("table_props_valid_minimum"),
            )
            .unwrap(),
        )
        .unwrap();
        url.as_ref().to_string()
    }

    fn get_base_uri_with_invalid_props() -> String {
        let url = Url::from_file_path(
            canonicalize(
                PathBuf::from("tests")
                    .join("data")
                    .join("table_props_invalid"),
            )
            .unwrap(),
        )
        .unwrap();
        url.as_ref().to_string()
    }

    #[tokio::test]
    async fn test_new_with_options() {
        let options = vec![("key1", "value1"), ("key2", "value2")];
        let base_uri = get_base_uri_with_valid_props();
        let reader = FileGroupReader::new_with_options(&base_uri, options)
            .await
            .unwrap();
        assert!(!reader.storage.options.is_empty());
        assert!(
            reader
                .storage
                .hudi_configs
                .contains(HudiTableConfig::BasePath)
        );
    }

    fn table_properties_of(base_uri: &str) -> HashMap<String, String> {
        let path = Url::parse(base_uri)
            .unwrap()
            .to_file_path()
            .unwrap()
            .join(".hoodie")
            .join("hoodie.properties");
        crate::config::properties::parse_properties(&std::fs::read(path).unwrap()).unwrap()
    }

    #[test]
    fn test_new_with_resolved_options_reads_nothing_from_storage() {
        let props = table_properties_of(&get_base_uri_with_valid_props_minimum());
        // Nothing exists under this URI, so a constructor that looked would fail.
        let base_uri = get_non_existent_base_uri();
        let reader =
            FileGroupReader::new_with_resolved_options(&base_uri, props.iter(), empty_options())
                .unwrap();
        let base_path: String = reader
            .hudi_configs
            .get(HudiTableConfig::BasePath)
            .unwrap()
            .into();
        assert_eq!(base_path, base_uri);
        let table_type: String = reader
            .hudi_configs
            .get(HudiTableConfig::TableType)
            .unwrap()
            .into();
        assert_eq!(
            table_type.to_lowercase(),
            props[HudiTableConfig::TableType.as_ref()].to_lowercase()
        );
    }

    #[test]
    fn test_builder_resolves_a_relative_base_path_with_or_without_a_store() {
        use object_store::memory::InMemory;

        let props = table_properties_of(&get_base_uri_with_valid_props_minimum());
        let expected = absolute_base_uri("lake/t");
        assert!(expected.starts_with("file:///"), "{expected}");
        for store in [
            None,
            Some(Arc::new(InMemory::new()) as Arc<dyn ObjectStore>),
        ] {
            let mut builder = FileGroupReader::builder("lake/t").with_resolved_options(&props);
            if let Some(store) = store {
                builder = builder.with_object_store(store);
            }
            let reader = builder.build().unwrap();
            let base_path: String = reader
                .hudi_configs
                .get(HudiTableConfig::BasePath)
                .unwrap()
                .into();
            assert_eq!(base_path, expected);
        }
    }

    #[test]
    fn test_new_with_resolved_options_validates_the_given_properties() {
        let mut props = table_properties_of(&get_base_uri_with_valid_props_minimum());
        props.insert(
            HudiTableConfig::TableVersion.as_ref().to_string(),
            "7".to_string(),
        );
        let err = FileGroupReader::new_with_resolved_options(
            &get_non_existent_base_uri(),
            props,
            empty_options(),
        )
        .unwrap_err();
        assert!(matches!(err, CoreError::Unsupported(_)), "{err:?}");
    }

    #[tokio::test]
    async fn test_constructors_refuse_half_a_custom_delete_marker() {
        use crate::config::error::ConfigError;

        let base_uri = get_base_uri_with_valid_props_minimum();
        let half = [("hoodie.payload.delete.field", "op")];
        let assert_refused = |err: CoreError| {
            assert!(
                matches!(&err, CoreError::Config(ConfigError::InvalidValue(msg))
                    if msg.contains("hoodie.payload.delete.field=op is set without")),
                "{err:?}"
            );
        };

        let mut props = table_properties_of(&base_uri);
        props.extend(half.map(|(k, v)| (k.to_string(), v.to_string())));
        assert_refused(
            FileGroupReader::new_with_resolved_options(
                &get_non_existent_base_uri(),
                props,
                empty_options(),
            )
            .unwrap_err(),
        );
        assert_refused(
            FileGroupReader::new_with_options(&base_uri, half)
                .await
                .unwrap_err(),
        );
    }

    /// A reader built from shipped properties reads an evolved table the way a
    /// table-built one does once it is handed the table's schema: a column added
    /// after the base file is null-filled for rows from the base file and present
    /// for rows from the log that wrote it. Without the schema the projection
    /// names a column the base file lacks, and the read fails rather than
    /// inventing a value.
    #[tokio::test]
    async fn test_with_data_schema_null_fills_a_column_added_after_the_base_file() -> Result<()> {
        use crate::table::Table;
        use arrow::array::Array as _;
        use futures::TryStreamExt;
        use hudi_test::QuickstartTripsTable;

        let base_uri = QuickstartTripsTable::MorEvoAddCol
            .url_to_mor_avro()
            .to_string();
        let table = Table::new(&base_uri).await?;
        let slices = table.get_file_slices(&ReadOptions::new()).await?;
        assert_eq!(slices.len(), 1, "the fixture holds one file slice");
        let base_file = slices[0].base_file_relative_path()?.unwrap();
        let log_files = slices[0]
            .log_files
            .iter()
            .map(|log_file| slices[0].log_file_relative_path(log_file))
            .collect::<Result<Vec<_>>>()?;
        let schema = Arc::new(table.get_schema_with_meta_fields().await?);
        let options = ReadOptions::new().with_projection(["key", "extra"]);
        // The reader version steers the merge, so it travels with the table
        // properties rather than the per-read options.
        let mut props = table_properties_of(&base_uri);
        props.insert(
            HudiReadConfig::FileGroupReaderVersion.as_ref().to_string(),
            "2".to_string(),
        );

        let reader =
            FileGroupReader::new_with_resolved_options(&base_uri, props.iter(), empty_options())?
                .with_data_schema(schema);
        let batches: Vec<RecordBatch> = reader
            .read_file_slice_from_paths_stream(&base_file, &log_files, &options)
            .await?
            .try_collect()
            .await?;
        let mut rows: Vec<(String, Option<String>)> = Vec::new();
        for batch in &batches {
            let keys = batch
                .column_by_name("key")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let extras = batch
                .column_by_name("extra")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..batch.num_rows() {
                let extra = (!extras.is_null(i)).then(|| extras.value(i).to_string());
                rows.push((keys.value(i).to_string(), extra));
            }
        }
        rows.sort();
        assert_eq!(
            rows,
            vec![
                ("k1".to_string(), None),
                ("k2".to_string(), Some("x2".to_string())),
                ("k3".to_string(), None),
                ("k4".to_string(), None),
            ]
        );

        let reader =
            FileGroupReader::new_with_resolved_options(&base_uri, props.iter(), empty_options())?;
        let read = async {
            reader
                .read_file_slice_from_paths_stream(&base_file, &log_files, &options)
                .await?
                .try_collect::<Vec<RecordBatch>>()
                .await
        }
        .await;
        let err = read.expect_err(
            "without the table schema the projection names a column the base file lacks",
        );
        assert!(
            err.to_string().contains("extra"),
            "the error must name the missing column, got: {err}"
        );
        Ok(())
    }

    /// A base file whose columns are the table's in another order streams them
    /// in the table's order, as the eager read returns them.
    #[tokio::test]
    async fn test_stream_returns_the_table_column_order_of_a_reordered_base_file() -> Result<()> {
        use crate::table::Table;
        use futures::TryStreamExt;

        let base_uri = hudi_test::SampleTable::V6Nonpartitioned
            .url_to_cow()
            .to_string();
        let table = Table::new(&base_uri).await?;
        let slices = table.get_file_slices(&ReadOptions::new()).await?;
        let base_file = slices[0].base_file_relative_path()?.unwrap();
        let props = table_properties_of(&base_uri);
        let no_logs: [&str; 0] = [];
        // The file's own fields, so only their order differs from the schema.
        let file_schema =
            FileGroupReader::new_with_resolved_options(&base_uri, props.iter(), empty_options())?
                .read_file_slice_from_paths(&base_file, no_logs, &ReadOptions::new())
                .await?
                .schema();
        let mut reversed: Vec<_> = file_schema.fields().iter().cloned().collect();
        reversed.reverse();
        let reversed = Arc::new(Schema::new(reversed));

        let reader =
            FileGroupReader::new_with_resolved_options(&base_uri, props.iter(), empty_options())?
                .with_data_schema(reversed.clone());
        let streamed: Vec<RecordBatch> = reader
            .read_file_slice_from_paths_stream(&base_file, no_logs, &ReadOptions::new())
            .await?
            .try_collect()
            .await?;
        let eager = reader
            .read_file_slice_from_paths(&base_file, no_logs, &ReadOptions::new())
            .await?;
        assert!(eager.num_rows() > 0);
        assert_eq!(eager.schema().fields(), reversed.fields());
        for batch in &streamed {
            assert_eq!(batch.schema().fields(), reversed.fields());
        }
        let streamed = arrow::compute::concat_batches(&reversed, &streamed)?;
        assert_eq!(streamed, eager);
        Ok(())
    }

    /// The string values of `column` per row of `batches`, keyed by `key`.
    fn string_rows(batches: &[RecordBatch], column: &str) -> Vec<(String, Option<String>)> {
        use arrow::array::Array as _;
        let mut rows = Vec::new();
        for batch in batches {
            let string_column = |name| {
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .clone()
            };
            let (keys, values) = (string_column("key"), string_column(column));
            for i in 0..batch.num_rows() {
                let value = (!values.is_null(i)).then(|| values.value(i).to_string());
                rows.push((keys.value(i).to_string(), value));
            }
        }
        rows.sort();
        rows
    }

    /// A reader with no timeline reads a slice with no base file the way a
    /// table's reader does, taking the schema from the log blocks.
    #[tokio::test]
    async fn test_reader_without_table_schema_reads_a_slice_without_base_file() -> Result<()> {
        use crate::table::Table;
        use futures::TryStreamExt;
        use hudi_test::QuickstartTripsTable;

        let base_uri = QuickstartTripsTable::MorLayoutLogOnly
            .url_to_mor_avro()
            .to_string();
        let table = Table::new(&base_uri).await?;
        let [slice] = <[FileSlice; 1]>::try_from(table.get_file_slices(&ReadOptions::new()).await?)
            .expect("the fixture holds one file slice");
        assert!(slice.base_file.is_none());
        let log_files = slice
            .log_files
            .iter()
            .map(|log_file| slice.log_file_relative_path(log_file))
            .collect::<Result<Vec<_>>>()?;
        let options = ReadOptions::new();
        let expected = table
            .create_file_group_reader_with_options(None, empty_options())
            .await?
            .read_file_slice(&slice, &options)
            .await?;

        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;
        let reads = [
            vec![reader.read_file_slice(&slice, &options).await?],
            reader
                .read_file_slice_stream(&slice, &options)
                .await?
                .try_collect()
                .await?,
            vec![
                reader
                    .read_file_slice_from_paths("", &log_files, &options)
                    .await?,
            ],
        ];
        // Nullability of the meta fields aside, which a file's schema leaves
        // nullable and the table's does not.
        let columns = |schema: arrow_schema::SchemaRef| {
            schema
                .fields()
                .iter()
                .map(|f| (f.name().clone(), f.data_type().clone()))
                .collect::<Vec<_>>()
        };
        for batches in reads {
            assert_eq!(columns(batches[0].schema()), columns(expected.schema()));
            assert_eq!(
                string_rows(&batches, "level"),
                vec![
                    ("k1".to_string(), Some("UPD".to_string())),
                    ("k2".to_string(), Some("WARN".to_string())),
                ]
            );
        }

        // The last log file holds only a delete block, which carries no schema.
        let delete_only = &log_files[2..];
        let err = reader
            .read_file_slice_from_paths("", delete_only, &options)
            .await
            .expect_err("no log block carries a schema");
        assert!(
            err.to_string().contains("with_data_schema"),
            "the error must name the way out, got: {err}"
        );
        Ok(())
    }

    /// With no base file the newest data block's schema is used, whatever order
    /// the log files are passed in: here only the later log file has the
    /// column a writer added.
    #[tokio::test]
    async fn test_slice_without_base_file_takes_the_newest_log_block_schema() -> Result<()> {
        use hudi_test::QuickstartTripsTable;

        let base_uri = QuickstartTripsTable::MorEvoAddCol
            .url_to_mor_avro()
            .to_string();
        let older = ".163429de-9ca5-47a4-858c-6f3884aec758-0_20260611035345811.log.1_0-30-51";
        let newer = ".163429de-9ca5-47a4-858c-6f3884aec758-0_20260611035347744.log.1_0-50-89";
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;
        for log_files in [[older, newer], [newer, older]] {
            let batch = reader
                .read_file_slice_from_paths("", log_files, &ReadOptions::new())
                .await?;
            let extras = string_rows(&[batch], "extra");
            assert!(
                extras.contains(&("k2".to_string(), Some("x2".to_string()))),
                "{log_files:?}: got {extras:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_external_reader_matches_exact_instants_after_merge() -> Result<()> {
        use hudi_test::QuickstartTripsTable;
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;

        let table_path = QuickstartTripsTable::V9MorCompactedIncremental.path_to_mor_avro();
        let fixture_uri = Url::from_directory_path(&table_path).unwrap().to_string();
        let mut props = table_properties_of(&fixture_uri);
        props.insert(
            HudiReadConfig::EndTimestamp.as_ref().to_string(),
            "20260807223531000".to_string(),
        );
        let base = "71682de1-30cf-46a9-ae33-f473d7b0960c-0_0-17-24_20260807223529164.parquet";
        let log = ".71682de1-30cf-46a9-ae33-f473d7b0960c-0_20260807223530452.log.1_0-22-29";
        let store = Arc::new(InMemory::new());
        for file in [base, log] {
            let bytes = tokio::fs::read(std::path::Path::new(&table_path).join(file))
                .await
                .unwrap();
            store
                .put(&ObjectPath::from(format!("warehouse/{file}")), bytes.into())
                .await
                .unwrap();
        }
        let reader = FileGroupReader::builder("engine://bucket/warehouse")
            .with_resolved_options(props)
            .with_object_store(store)
            .build()?
            .with_incremental_instant_times(["20260807223526409", "20260807223530452"])?;
        let options = ReadOptions::new()
            .with_projection(["uuid"])
            .with_batch_size(1)?;
        let eager = reader
            .read_file_slice_from_paths(base, [log], &options)
            .await?;
        let streamed: Vec<RecordBatch> = reader
            .read_file_slice_from_paths_stream(base, [log], &options)
            .await?
            .try_collect()
            .await?;
        let keys = |batches: &[RecordBatch]| {
            let mut keys = Vec::new();
            for batch in batches {
                assert_eq!(batch.num_columns(), 1);
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::StringArray>()
                    .unwrap();
                keys.extend(column.iter().flatten().map(str::to_owned));
            }
            keys.sort_unstable();
            keys
        };
        assert_eq!(keys(&[eager]), ["a", "c"]);
        assert_eq!(keys(&streamed), ["a", "c"]);
        Ok(())
    }

    #[tokio::test]
    async fn test_external_exact_window_excludes_competing_log_blocks_before_merge() -> Result<()> {
        use arrow_array::{ArrayRef, Int64Array, StringArray};
        use object_store::ObjectStoreExt;
        use object_store::memory::InMemory;
        use object_store::path::Path as ObjectPath;
        use parquet::arrow::ArrowWriter;

        use crate::file_group::log_file::writer::LogFileWriter;
        use crate::file_group::log_file::{BlockMetadataKey, BlockType};
        use crate::write::{append::arrow_schema_to_avro_json, build_delete_log_block};

        let first = "20260807223510000";
        let skipped = "20260807223520000";
        let last = "20260807223530000";
        let later = "20260807223540000";
        let batch = |instant: &str, key: &str, ordering| {
            RecordBatch::try_from_iter([
                (
                    MetaField::CommitTime.as_ref(),
                    Arc::new(StringArray::from(vec![instant])) as ArrayRef,
                ),
                (
                    MetaField::CommitSeqno.as_ref(),
                    Arc::new(StringArray::from(vec![instant])) as ArrayRef,
                ),
                (
                    MetaField::RecordKey.as_ref(),
                    Arc::new(StringArray::from(vec![key])) as ArrayRef,
                ),
                (
                    MetaField::PartitionPath.as_ref(),
                    Arc::new(StringArray::from(vec![""])) as ArrayRef,
                ),
                ("uuid", Arc::new(StringArray::from(vec![key])) as ArrayRef),
                ("ts", Arc::new(Int64Array::from(vec![ordering])) as ArrayRef),
            ])
        };
        let schema = batch(first, "a", 10)?.schema();
        let schema_json = arrow_schema_to_avro_json(schema.as_ref())?;
        let mut contents = Vec::new();
        for (instant, key, ordering) in [(first, "a", 10), (skipped, "a", 99), (last, "b", 30)] {
            let mut parquet = ArrowWriter::try_new(Vec::new(), schema.clone(), None)?;
            parquet.write(&batch(instant, key, ordering)?)?;
            contents.extend(LogFileWriter::write_log_block(
                BlockType::ParquetData,
                HashMap::from([
                    (BlockMetadataKey::InstantTime, instant.to_owned()),
                    (BlockMetadataKey::Schema, schema_json.clone()),
                ]),
                &parquet.into_inner()?,
            ));
        }
        contents.extend(build_delete_log_block(later, &[("b", "")], 100)?);
        let base_path = format!("group_0-1-1_{first}.parquet");
        let log_path = format!(".group_{first}.log.1_0-1-1");
        let mut parquet = ArrowWriter::try_new(Vec::new(), schema.clone(), None)?;
        parquet.write(&batch(skipped, "excluded-base-row", 50)?)?;
        let store = Arc::new(InMemory::new());
        for (path, bytes) in [(&base_path, parquet.into_inner()?), (&log_path, contents)] {
            store
                .put(&ObjectPath::from(format!("warehouse/{path}")), bytes.into())
                .await
                .unwrap();
        }
        let mut props = table_properties_of(&get_base_uri_with_valid_props_minimum());
        props.insert(
            HudiTableConfig::TableType.as_ref().into(),
            "MERGE_ON_READ".into(),
        );
        props.insert(HudiTableConfig::OrderingFields.as_ref().into(), "ts".into());

        let options = ReadOptions::new().with_projection(["uuid", "ts"]);
        for version in ["1", "2"] {
            let mut props = props.clone();
            props.insert(
                HudiReadConfig::FileGroupReaderVersion.as_ref().into(),
                version.into(),
            );
            let reader = FileGroupReader::builder("engine://bucket/warehouse")
                .with_resolved_options(props)
                .with_object_store(store.clone())
                .with_data_schema(schema.clone())
                .build()?
                .with_incremental_instant_times([first, last])?;
            let result = reader
                .read_file_slice_from_paths(&base_path, [&log_path], &options)
                .await?;
            let values = result
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let mut values = values.iter().flatten().collect::<Vec<_>>();
            values.sort_unstable();
            assert_eq!(values, [10, 30], "reader version {version}");
        }
        Ok(())
    }

    #[test]
    fn test_file_group_builder_rejects_invalid_object_store_uri() {
        let props = table_properties_of(&get_base_uri_with_valid_props_minimum());
        // A relative path is a local directory, so only a URL that fails to
        // parse is rejected.
        let error = FileGroupReader::builder("s3://bucket:bad/t")
            .with_resolved_options(props)
            .with_object_store(Arc::new(object_store::memory::InMemory::new()))
            .build()
            .unwrap_err();
        assert!(error.to_string().contains("base URI"), "{error}");
    }

    #[test]
    fn test_with_incremental_instant_times_rejects_tables_without_commit_metadata() {
        let mut props = table_properties_of(&get_base_uri_with_valid_props_minimum());
        props.insert(
            HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
            "false".to_string(),
        );
        let reader = FileGroupReader::new_with_resolved_options(
            &get_non_existent_base_uri(),
            props,
            empty_options(),
        )
        .unwrap();
        let error = reader
            .with_incremental_instant_times(["20260807223526409"])
            .unwrap_err();
        assert!(matches!(error, CoreError::Unsupported(_)), "{error}");
    }

    #[test]
    fn test_with_incremental_instant_times_requires_exact_hudi_format() -> Result<()> {
        let props = table_properties_of(&get_base_uri_with_valid_props_minimum());
        let reader = FileGroupReader::new_with_resolved_options(
            &get_non_existent_base_uri(),
            props,
            empty_options(),
        )?;
        for invalid in ["2024-03-15T14:25:30Z", "1710512730123", "2024031514253x"] {
            let error = reader
                .clone()
                .with_incremental_instant_times([invalid])
                .unwrap_err();
            assert!(error.to_string().contains(invalid), "{error}");
        }
        reader.with_incremental_instant_times(["20240315142530", "20240315142530001"])?;
        Ok(())
    }

    #[test]
    fn test_new_with_resolved_options_normalizes_the_window_bounds() -> Result<()> {
        let start = "2024-04-18T17:35:51Z";
        // The table's timeline timezone decides the conversion; `LOCAL` follows
        // the host, so its expectation is the host's own conversion.
        for (timezone, expected_start) in [
            ("UTC", "20240418173551000".to_string()),
            ("LOCAL", format_timestamp(start, "LOCAL")?),
        ] {
            let mut props = table_properties_of(&get_base_uri_with_valid_props_minimum());
            props.insert(
                HudiTableConfig::TimelineTimezone.as_ref().to_string(),
                timezone.to_string(),
            );
            props.insert(
                HudiReadConfig::StartTimestamp.as_ref().to_string(),
                start.to_string(),
            );
            props.insert(
                HudiReadConfig::EndTimestamp.as_ref().to_string(),
                "20240418173551906".to_string(),
            );
            let reader = FileGroupReader::new_with_resolved_options(
                &get_non_existent_base_uri(),
                props,
                empty_options(),
            )?;
            let bound = |key: HudiReadConfig| -> String {
                reader.hudi_configs.try_get(key).unwrap().unwrap().into()
            };
            assert_eq!(
                bound(HudiReadConfig::StartTimestamp),
                expected_start,
                "{timezone}"
            );
            assert_eq!(
                bound(HudiReadConfig::EndTimestamp),
                "20240418173551906",
                "{timezone}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_new_with_resolved_options_rejects_as_of_timestamp() {
        let mut props = table_properties_of(&get_base_uri_with_valid_props_minimum());
        props.insert(
            HudiReadConfig::AsOfTimestamp.as_ref().to_string(),
            "20240418173551906".to_string(),
        );
        let err = FileGroupReader::new_with_resolved_options(
            &get_non_existent_base_uri(),
            props,
            empty_options(),
        )
        .unwrap_err();
        assert!(matches!(err, CoreError::InvalidValue(_)), "{err:?}");
        assert!(
            err.to_string()
                .contains(HudiReadConfig::EndTimestamp.as_ref()),
            "the error must point at the option this path honours, got: {err}"
        );
    }

    #[tokio::test]
    async fn test_new_with_options_resolves_table_properties_from_storage() {
        // The minimum-props fixture's hoodie.properties carries TableType,
        // TableName, and TableVersion. With empty user options, the
        // OptionResolver must read them off storage and seed hudi_configs —
        // otherwise downstream commit-time / merge logic would fall back to
        // defaults and silently misbehave on real tables.
        let base_uri = get_base_uri_with_valid_props_minimum();
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options())
            .await
            .unwrap();

        let table_type: String = reader
            .hudi_configs
            .get(HudiTableConfig::TableType)
            .unwrap()
            .into();
        assert_eq!(table_type, "COPY_ON_WRITE");
        let table_name: String = reader
            .hudi_configs
            .get(HudiTableConfig::TableName)
            .unwrap()
            .into();
        assert_eq!(table_name, "trips");
        let table_version: isize = reader
            .hudi_configs
            .get(HudiTableConfig::TableVersion)
            .unwrap()
            .into();
        assert_eq!(table_version, 6);
    }

    #[tokio::test]
    async fn test_new_with_options_invalid_base_uri_or_invalid_props() {
        let base_uri = get_non_existent_base_uri();
        let result = FileGroupReader::new_with_options(&base_uri, empty_options()).await;
        assert!(result.is_err());

        let base_uri = get_base_uri_with_invalid_props();
        let result = FileGroupReader::new_with_options(&base_uri, empty_options()).await;
        assert!(result.is_err())
    }

    fn create_test_record_batch() -> Result<RecordBatch> {
        let schema = Schema::new(vec![
            Field::new("_hoodie_commit_time", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("age", DataType::Int64, false),
        ]);
        let schema = Arc::new(schema);

        let commit_times: ArrayRef = Arc::new(StringArray::from(vec!["1", "2", "3", "4", "5"]));
        let names: ArrayRef = Arc::new(StringArray::from(vec![
            "Alice", "Bob", "Charlie", "David", "Eve",
        ]));
        let ages: ArrayRef = Arc::new(Int64Array::from(vec![25, 30, 35, 40, 45]));

        RecordBatch::try_new(schema, vec![commit_times, names, ages]).map_err(CoreError::ArrowError)
    }

    #[tokio::test]
    async fn test_create_commit_time_filter_mask() -> Result<()> {
        let base_uri = get_base_uri_with_valid_props_minimum();
        let records = create_test_record_batch()?;

        // Test case 1: Without the meta fields nothing says which commit wrote a
        // row, so a start timestamp is refused rather than answered with no mask.
        let reader = FileGroupReader::new_with_options(
            &base_uri,
            [
                (HudiTableConfig::PopulatesMetaFields.as_ref(), "false"),
                (HudiReadConfig::StartTimestamp.as_ref(), "2"),
            ],
        )
        .await?;
        let err = create_commit_time_filter_mask(&reader.hudi_configs, &records).unwrap_err();
        assert!(
            matches!(&err, CoreError::Unsupported(msg) if msg.contains("hoodie.populate.meta.fields")),
            "{err:?}"
        );

        // An end timestamp alone selects no commits, so it stays supported.
        let reader = FileGroupReader::new_with_options(
            &base_uri,
            [
                (HudiTableConfig::PopulatesMetaFields.as_ref(), "false"),
                (HudiReadConfig::EndTimestamp.as_ref(), "4"),
            ],
        )
        .await?;
        let mask = create_commit_time_filter_mask(&reader.hudi_configs, &records)?;
        assert_eq!(mask, None, "Commit time filtering should not be needed");

        // Test case 2: No commit time filtering options
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;
        let mask = create_commit_time_filter_mask(&reader.hudi_configs, &records)?;
        assert_eq!(mask, None);

        // Test case 3: Filtering commit time > '2'
        let reader =
            FileGroupReader::new_with_options(&base_uri, [(HudiReadConfig::StartTimestamp, "2")])
                .await?;
        let mask = create_commit_time_filter_mask(&reader.hudi_configs, &records)?;
        assert_eq!(
            mask,
            Some(BooleanArray::from(vec![false, false, true, true, true])),
            "Expected only records with commit_time > '2'"
        );

        // Test case 4: Filtering commit time <= '4'
        let reader =
            FileGroupReader::new_with_options(&base_uri, [(HudiReadConfig::EndTimestamp, "4")])
                .await?;
        let mask = create_commit_time_filter_mask(&reader.hudi_configs, &records)?;
        assert_eq!(mask, None, "Commit time filtering should not be needed");

        // Test case 5: Filtering commit time > '2' and <= '4'
        let reader = FileGroupReader::new_with_options(
            &base_uri,
            [
                (HudiReadConfig::StartTimestamp, "2"),
                (HudiReadConfig::EndTimestamp, "4"),
            ],
        )
        .await?;
        let mask = create_commit_time_filter_mask(&reader.hudi_configs, &records)?;
        assert_eq!(
            mask,
            Some(BooleanArray::from(vec![false, false, true, true, false])),
            "Expected only records with commit_time > '2' and <= '4'"
        );

        Ok(())
    }

    /// A reader opened from a base URI reads the table properties and the slice
    /// through one object store. The counter is thread-local, which holds on the
    /// current-thread runtime `#[tokio::test]` uses.
    #[tokio::test]
    async fn new_with_options_builds_one_object_store() -> Result<()> {
        let (base_uri, base_file_name) = v8np_base_uri_and_first_parquet();
        let before = crate::storage::object_stores_built();

        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;
        let batch = reader
            .read_file_slice_from_paths(&base_file_name, Vec::<&str>::new(), &ReadOptions::new())
            .await?;
        assert!(batch.num_rows() > 0);

        assert_eq!(crate::storage::object_stores_built() - before, 1);
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_from_paths_eager_with_real_base_file() -> Result<()> {
        // Real-fixture eager read covers: option resolution, base-file-only branch,
        // reader_for_path delegation, and apply_eager_options pass-through (no
        // filters, no projection, no commit-time mask).
        let (base_uri, base_file_name) = v8np_base_uri_and_first_parquet();
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;

        let batch = reader
            .read_file_slice_from_paths(&base_file_name, Vec::<&str>::new(), &ReadOptions::new())
            .await?;
        assert!(batch.num_rows() > 0, "expected at least one row");
        let schema = batch.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert!(field_names.contains(&"id"));
        assert!(field_names.contains(&"name"));

        // Same path via FileSlice; results must agree row-for-row with the
        // direct paths variant (covers the FileSlice → paths conversion).
        let base_file = BaseFile::from_str(&base_file_name)?;
        let file_slice = FileSlice::new(base_file, String::new());
        let via_slice = reader
            .read_file_slice(&file_slice, &ReadOptions::new())
            .await?;
        assert_eq!(via_slice.num_rows(), batch.num_rows());
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_from_paths_read_optimized_ignores_log_files() -> Result<()> {
        // In read-optimized mode the log file paths must be ignored. We pass a
        // bogus log path; the call would error if it were not skipped.
        let (base_uri, base_file_name) = v8np_base_uri_and_first_parquet();
        let reader = FileGroupReader::new_with_options(
            &base_uri,
            [(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true")],
        )
        .await?;
        let bogus_log = vec![".does-not-exist.log.1_0-0-0".to_string()];

        let batch = reader
            .read_file_slice_from_paths(&base_file_name, bogus_log, &ReadOptions::new())
            .await?;
        assert!(batch.num_rows() > 0);
        Ok(())
    }

    /// A missing base file is an error under either reader version, and the
    /// error names the file.
    ///
    /// The two versions reach it by different routes — version 1 fails opening
    /// the file, version 2 fails resolving its schema first — so the wording
    /// differs and only what a caller can act on is asserted: which file, and
    /// that it was not there.
    #[tokio::test]
    async fn test_read_file_slice_from_paths_missing_base_file_is_an_error() -> Result<()> {
        let base_uri = get_base_uri_with_valid_props_minimum();
        let base_file_path = "non_existent_file.parquet";

        for reader_version in ["1", "2"] {
            let reader = FileGroupReader::new_with_options(
                &base_uri,
                [(
                    HudiReadConfig::FileGroupReaderVersion.as_ref(),
                    reader_version,
                )],
            )
            .await?;

            let error_msg = reader
                .read_file_slice_from_paths(base_file_path, Vec::<&str>::new(), &ReadOptions::new())
                .await
                .expect_err("a missing base file must be an error")
                .to_string();

            assert!(
                error_msg.contains(base_file_path),
                "reader version {reader_version}: the error must name the file, got: {error_msg}"
            );
            // Spaces removed so `NotFound` and `not found` both match: the two
            // versions surface the same object-store condition, one through a
            // typed variant name and one through prose.
            let squashed = error_msg.to_lowercase().replace(' ', "");
            assert!(
                squashed.contains("notfound"),
                "reader version {reader_version}: the error must say the file was not \
                 found, got: {error_msg}"
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn an_hfile_base_file_is_not_refused_for_its_format() -> Result<()> {
        let base_uri = get_base_uri_with_valid_props_minimum();
        let hudi_configs = Arc::new(HudiConfigs::new([
            (HudiTableConfig::BasePath, base_uri.as_str()),
            (
                HudiTableConfig::BaseFileFormat,
                BaseFileFormatValue::HFile.as_ref(),
            ),
        ]));
        let reader = FileGroupReader::new_with_overrides(
            None,
            hudi_configs,
            HashMap::new(),
            HashMap::new(),
        )?;

        let result = reader
            .read_file_slice_from_paths(
                "fileid_0-0-1_20240418173551906.hfile",
                Vec::<&str>::new(),
                &ReadOptions::new(),
            )
            .await;

        // Asserting what the failure IS, not what it is not: the path names no
        // real file, so a reader that got past format resolution must fail
        // trying to open it. Asserting the absence of the retired message would
        // pass even if the format refusal came back under a new name.
        let error_msg = result
            .expect_err("the fixture path names no real file")
            .to_string();
        assert!(
            error_msg.contains("ObjectStoreError(NotFound"),
            "the read must reach storage and fail on the missing object, got: {error_msg}"
        );

        Ok(())
    }

    #[test]
    fn test_reader_for_path_reuses_cached_default_parquet_reader() -> Result<()> {
        let base_uri = get_base_uri_with_valid_props_minimum();
        let reader = create_test_reader(&base_uri)?;
        let cached_reader = reader
            .base_file_reader
            .as_ref()
            .expect("default Parquet reader should be cached");

        let resolved_reader = reader.reader_for_path(TEST_SAMPLE_BASE_FILE)?;

        assert!(
            Arc::ptr_eq(cached_reader, &resolved_reader),
            "no-config Parquet path should reuse the cached base-file reader"
        );

        let hfile_reader = reader
            .reader_for_path("fileid_0-0-1_20240418173551906.hfile")
            .expect("extension detection must now yield an HFile reader, not an error");
        assert!(
            !Arc::ptr_eq(cached_reader, &hfile_reader),
            "the HFile path must resolve to its own reader, not the cached Parquet one"
        );

        Ok(())
    }

    // =========================================================================
    // Streaming API Tests
    // =========================================================================

    /// Helper to create a FileGroupReader without using block_on (safe for async tests).
    fn create_test_reader(base_uri: &str) -> Result<FileGroupReader> {
        let hudi_configs = Arc::new(HudiConfigs::new([(HudiTableConfig::BasePath, base_uri)]));
        FileGroupReader::new_with_overrides(None, hudi_configs, HashMap::new(), HashMap::new())
    }

    /// Returns a (base_uri, base_file_name) tuple for the V8Nonpartitioned
    /// fixture. The file name is the lexically smallest `.parquet` at the
    /// table root so the choice is deterministic across platforms.
    fn v8np_base_uri_and_first_parquet() -> (String, String) {
        use hudi_test::SampleTable;
        let table_path = SampleTable::V8Nonpartitioned.path_to_cow();
        let base_url = Url::from_directory_path(&table_path).unwrap();
        let mut parquet_names: Vec<String> = std::fs::read_dir(&table_path)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|ext| ext == "parquet"))
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        parquet_names.sort();
        let first = parquet_names
            .into_iter()
            .next()
            .expect("V8Nonpartitioned fixture must contain at least one parquet file");
        (base_url.as_str().to_string(), first)
    }

    /// Without meta fields a start timestamp is refused, even on this slice,
    /// where the file gate and the log scan alone would give the right 40 rows.
    #[tokio::test]
    async fn a_start_timestamp_is_refused_on_a_log_slice_without_meta_fields() -> Result<()> {
        const BASE: &str =
            "f00000000-0000-0000-0000-000000000000-0_0-1-0_20250101000000000.parquet";
        const LOG: &str = ".f00000000-0000-0000-0000-000000000000-0_20250101000000000.log.1_0-2-0";
        // Between the base file's commit (…0101…) and the log records' (…0102…).
        const START: &str = "20250101120000000";

        // Canonicalized: object_store rejects a path containing "..".
        let table = std::fs::canonicalize(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../test/data/mor_log_inserts"),
        )
        .unwrap();
        let table = table.to_string_lossy().to_string();
        let slice = || -> Result<FileSlice> {
            let mut fs = FileSlice::new(BaseFile::from_str(BASE)?, String::new());
            fs.log_files
                .insert(crate::file_group::log_file::LogFile::from_str(LOG)?);
            Ok(fs)
        };
        async fn rows(
            table: &str,
            file_slice: &FileSlice,
            opts: Vec<(&str, &str)>,
        ) -> Result<usize> {
            let reader = FileGroupReader::new_with_options(table, opts).await?;
            Ok(reader
                .read_file_slice(file_slice, &ReadOptions::new())
                .await?
                .num_rows())
        }

        let meta_off = vec![("hoodie.populate.meta.fields", "false")];
        let fs = slice()?;
        let unbounded = rows(&table, &fs, meta_off.clone()).await?;
        assert_eq!(
            unbounded, 2040,
            "2000 base rows plus 40 inserted log records"
        );

        let mut bounded = meta_off;
        bounded.push(("hoodie.read.start.timestamp", START));
        let err = rows(&table, &fs, bounded).await.unwrap_err();
        assert!(
            matches!(&err, CoreError::Unsupported(msg) if msg.contains("hoodie.populate.meta.fields")),
            "{err:?}"
        );
        Ok(())
    }

    /// A scan-wide memory budget is refused by the single-slice reader, and still
    /// honoured by the table read that has a fan-out to apply it to.
    ///
    /// The budget decides how many slices a scan opens at once. A
    /// `FileGroupReader` is handed one slice per call, so setting it there cannot
    /// do anything — and the C++ bridge forwards arbitrary `key=value` pairs into
    /// this constructor, which is how a caller could set it and believe they were
    /// bounded.
    ///
    /// The second half is the one that makes this test worth having: refusing
    /// everywhere would break `Table::read`, which sets the same key on the readers
    /// it builds internally through `new_with_overrides`. The check has to
    /// distinguish the two constructors, and this asserts that it does.
    #[tokio::test]
    async fn a_scan_budget_is_refused_by_a_single_slice_reader_and_kept_by_the_table() -> Result<()>
    {
        let table_path = hudi_test::SampleTable::V6Nonpartitioned.path_to_cow();
        let budget = [(HudiReadConfig::ScanMaxMemorySize.as_ref(), "134217728")];

        let err = FileGroupReader::new_with_options(&table_path, budget)
            .await
            .expect_err("a single-slice reader must refuse a scan-wide budget");
        let msg = format!("{err:?}");
        assert!(
            msg.contains("no fan-out here"),
            "the error must say why, not merely fail: {msg}"
        );

        FileGroupReader::new_with_options(&table_path, empty_options())
            .await
            .expect("without the budget the same construction must succeed");

        // The table read owns a fan-out, so the same key is valid there. It must
        // actually **read**: `Table::new_with_options` builds no reader, so
        // constructing alone would pass even if the check rejected everywhere —
        // which it did, until a mutation caught this line asserting nothing.
        let table = crate::table::Table::new_with_options(&table_path, budget)
            .await
            .expect("a table may carry the budget");
        let batches = table
            .read(&ReadOptions::new())
            .await
            .expect("the table read builds its readers internally, where the budget is honoured");
        assert!(
            batches.iter().map(|b| b.num_rows()).sum::<usize>() > 0,
            "the budgeted read must return rows, not merely avoid erroring"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_stream_with_real_base_file_and_small_batches() -> Result<()> {
        use futures::StreamExt;

        // Real-fixture streaming read covers the full pipeline:
        //   read_file_slice_stream → read_file_slice_from_paths_stream_inner →
        //   read_file_slice_from_paths_stream_unfused → read_base_file_stream (no
        //   projection, no filters, no commit-time mask).
        // A batch_size of 1 forces lance/parquet to yield multiple batches and
        // verifies row totals match an eager read.
        let (base_uri, base_file_name) = v8np_base_uri_and_first_parquet();
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;
        let base_file = BaseFile::from_str(&base_file_name)?;
        let file_slice = FileSlice::new(base_file, String::new());

        let eager = reader
            .read_file_slice(&file_slice, &ReadOptions::new())
            .await?;
        let expected_rows = eager.num_rows();
        assert!(expected_rows > 0);

        let options = ReadOptions::new().with_batch_size(1)?;
        let mut stream = reader.read_file_slice_stream(&file_slice, &options).await?;
        let mut batches = Vec::new();
        while let Some(batch_result) = stream.next().await {
            batches.push(batch_result?);
        }
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, expected_rows);
        assert!(
            batches.len() > 1,
            "batch_size=1 should split into multiple batches"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_stream_uses_known_base_file_size_when_present() -> Result<()> {
        use crate::storage::file_metadata::FileMetadata;
        use futures::StreamExt;

        // Populating `base_file.file_metadata` causes `read_file_slice_stream`
        // to plumb `known_base_file_size` through the inner method into
        // `BaseFileReadOptions::with_known_file_size`. This test exercises that
        // branch end-to-end and asserts the stream still produces the same rows
        // as a metadata-less read.
        let (base_uri, base_file_name) = v8np_base_uri_and_first_parquet();
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;

        let mut base_file = BaseFile::from_str(&base_file_name)?;
        // Real on-disk size, so the parquet reader treats the cached size as truth.
        let table_path = hudi_test::SampleTable::V8Nonpartitioned.path_to_cow();
        let real_size = std::fs::metadata(PathBuf::from(&table_path).join(&base_file_name))
            .unwrap()
            .len();
        base_file.file_metadata = Some(FileMetadata::new(&base_file_name, real_size));
        let file_slice = FileSlice::new(base_file, String::new());

        let options = ReadOptions::new();
        let mut stream = reader.read_file_slice_stream(&file_slice, &options).await?;
        let mut batches = Vec::new();
        while let Some(batch_result) = stream.next().await {
            batches.push(batch_result?);
        }
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert!(total_rows > 0);

        // Sanity-check: same call without populated metadata reads the same rows.
        let mut bare_slice = file_slice.clone();
        bare_slice.base_file.as_mut().unwrap().file_metadata = None;
        let bare_total: usize = {
            let mut s = reader.read_file_slice_stream(&bare_slice, &options).await?;
            let mut sum = 0;
            while let Some(b) = s.next().await {
                sum += b?.num_rows();
            }
            sum
        };
        assert_eq!(total_rows, bare_total);
        Ok(())
    }

    #[tokio::test]
    async fn test_read_base_file_stream_widens_projection_for_filter_columns() -> Result<()> {
        use futures::StreamExt;

        // The streaming read widens the read projection to include any column
        // referenced by `options.filters` so the row-mask can evaluate against
        // it; the user-requested projection is then applied as a final step.
        // Here we project only `id` but filter on `intField`, then assert the
        // emitted batches expose only `id` and the filter actually pruned rows.
        let (base_uri, base_file_name) = v8np_base_uri_and_first_parquet();
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;

        // Establish baseline row count from an unfiltered read.
        let base_file = BaseFile::from_str(&base_file_name)?;
        let file_slice = FileSlice::new(base_file, String::new());
        let baseline = reader
            .read_file_slice(&file_slice, &ReadOptions::new())
            .await?;
        assert!(baseline.num_rows() >= 2);

        let options = ReadOptions::new()
            .with_projection(["id"])
            .with_filters([("intField", "=", "15000")])?;
        let mut stream = reader.read_file_slice_stream(&file_slice, &options).await?;

        let mut batches = Vec::new();
        while let Some(b) = stream.next().await {
            batches.push(b?);
        }
        assert!(!batches.is_empty());
        for batch in &batches {
            assert_eq!(
                batch.num_columns(),
                1,
                "final projection must drop the widened column"
            );
            assert_eq!(batch.schema().field(0).name(), "id");
        }
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert!(
            total_rows < baseline.num_rows(),
            "filter on intField=15000 should prune some rows; got {total_rows} of {baseline_rows}",
            baseline_rows = baseline.num_rows()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_stream_error_on_invalid_file() -> Result<()> {
        let base_uri = get_base_uri_with_valid_props_minimum();
        let reader = create_test_reader(&base_uri)?;

        // Valid file name format but path doesn't exist; covers the error
        // pathway from `reader_for_path → read_stream`.
        let base_file = BaseFile::from_str(
            "00000000-0000-0000-0000-000000000000-0_0-0-0_00000000000000000.parquet",
        )?;
        let file_slice = FileSlice::new(base_file, String::new());

        let result = reader
            .read_file_slice_stream(&file_slice, &ReadOptions::default())
            .await;
        let err = match result {
            Ok(_) => panic!("Should return error for non-existent file"),
            Err(e) => e,
        };
        let error_msg = err.to_string();
        assert!(
            error_msg.contains("Failed to read path")
                || error_msg.contains("not found")
                || error_msg.contains("No such file")
                || error_msg.contains("Object at location"),
            "Expected file not found error, got: {error_msg}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_stream_rejects_unknown_filter_field() -> Result<()> {
        // Covers the per-batch `validate_fields_against_schemas` guard in the
        // streaming path: a filter on a column that the read projection
        // resolves to but isn't actually in the file's schema must surface a
        // schema error from the first batch instead of silently no-op'ing.
        use futures::StreamExt;

        let (base_uri, base_file_name) = v8np_base_uri_and_first_parquet();
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;
        let base_file = BaseFile::from_str(&base_file_name)?;
        let file_slice = FileSlice::new(base_file, String::new());

        let options = ReadOptions::new().with_filters([("definitely_not_a_column", "=", "x")])?;
        let mut stream = reader.read_file_slice_stream(&file_slice, &options).await?;
        let first = stream
            .next()
            .await
            .expect("stream should yield at least one item (the validation error)");
        let err = first.expect_err("validation must fail for unknown filter column");
        assert!(
            err.to_string().contains("definitely_not_a_column"),
            "expected schema-validation error mentioning the unknown column, got: {err}"
        );
        Ok(())
    }

    // =========================================================================
    // Metadata Table File Slice Reading Tests
    // =========================================================================

    pub(super) fn get_metadata_table_base_uri() -> String {
        use hudi_test::QuickstartTripsTable;
        use std::fs::canonicalize;
        use std::path::PathBuf;
        use url::Url;
        let table_path = QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro();
        let metadata_table_path = PathBuf::from(table_path).join(".hoodie").join("metadata");
        let url = Url::from_file_path(canonicalize(&metadata_table_path).unwrap()).unwrap();
        url.as_ref().to_string()
    }

    #[tokio::test]
    async fn test_is_metadata_table_detection() -> Result<()> {
        // Regular table should return false
        let base_uri = get_base_uri_with_valid_props();
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;
        assert!(!reader.is_metadata_table());

        // Metadata table should return true
        let metadata_configs = Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath,
            get_metadata_table_base_uri().as_str(),
        )]));
        let metadata_table_reader = FileGroupReader::new_with_overrides(
            None,
            metadata_configs,
            HashMap::new(),
            HashMap::new(),
        )?;
        assert!(metadata_table_reader.is_metadata_table());

        Ok(())
    }

    /// Locate a (partition, base_file, single_log_file) triple for a MOR
    /// file slice in the V8Trips8I3U1D fixture so we can read it through
    /// `FileGroupReader` directly.
    fn v8_trips_mor_first_slice() -> (String, String, String, String) {
        use hudi_test::QuickstartTripsTable;
        let table_path = QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro();
        let base_url = Url::from_directory_path(&table_path).unwrap();
        // San Francisco partition has both an initial parquet base file and a
        // `.log.1_0-...` log file written before the compaction commit.
        let partition = "city=san_francisco";
        let partition_dir = PathBuf::from(&table_path).join(partition);
        let mut parquet_files: Vec<String> = std::fs::read_dir(&partition_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".parquet") && !name.starts_with('.'))
            .collect();
        parquet_files.sort();
        let base_file_name = parquet_files
            .into_iter()
            .next()
            .expect("san_francisco partition must contain a base parquet file");
        let log_file_name = std::fs::read_dir(&partition_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .find(|name| {
                name.starts_with('.') && name.contains(".log.") && !name.starts_with(".hoodie")
            })
            .expect("san_francisco partition must contain a log file");
        (
            base_url.as_str().to_string(),
            partition.to_string(),
            base_file_name,
            log_file_name,
        )
    }

    #[test]
    fn test_filegroupreader_debug_format_includes_struct_fields() -> Result<()> {
        // Exercises the manual Debug impl on FileGroupReader (the auto-derive
        // is opted out so internal trait objects aren't formatted).
        let base_uri = get_base_uri_with_valid_props_minimum();
        let reader = create_test_reader(&base_uri)?;
        let formatted = format!("{reader:?}");
        assert!(formatted.contains("FileGroupReader"));
        assert!(formatted.contains("hudi_configs"));
        assert!(formatted.contains("storage"));
        assert!(formatted.contains("base_file_format"));
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_eager_with_real_log_files_merges() -> Result<()> {
        // Eager MOR read with at least one log file exercises the merge branch
        // of `read_file_slice_from_paths`: log scanning, RecordBatches scan
        // result, and the RecordMerger pass that combines base + log batches.
        let (base_uri, partition, base_file_name, log_file_name) = v8_trips_mor_first_slice();
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;

        let base_path = format!("{partition}/{base_file_name}");
        let log_path = format!("{partition}/{log_file_name}");

        let merged = reader
            .read_file_slice_from_paths(&base_path, vec![log_path], &ReadOptions::new())
            .await?;
        assert!(merged.num_rows() > 0);
        let schema = merged.schema();
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert!(field_names.contains(&"uuid"));
        assert!(field_names.contains(&"rider"));
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_stream_with_log_files_yields_single_merged_batch() -> Result<()> {
        use futures::StreamExt;

        // Streaming read with log files falls back to the eager collect+merge
        // path and yields the merged result as a single-item stream — covers
        // the `else` branch of `read_file_slice_from_paths_stream_unfused`.
        let (base_uri, partition, base_file_name, log_file_name) = v8_trips_mor_first_slice();
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;

        let base_path = format!("{partition}/{base_file_name}");
        let log_path = format!("{partition}/{log_file_name}");

        let mut stream = reader
            .read_file_slice_from_paths_stream(&base_path, vec![log_path], &ReadOptions::new())
            .await?;
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch?);
        }
        assert_eq!(
            batches.len(),
            1,
            "MOR stream fallback must emit exactly one merged batch"
        );
        assert!(batches[0].num_rows() > 0);
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_from_paths_stream_no_log_files_streams_base_file() -> Result<()> {
        use futures::StreamExt;

        // Public `read_file_slice_from_paths_stream` entry point with no log
        // files takes the streaming `read_base_file_stream` branch (rather
        // than the collect+merge fallback).
        let (base_uri, base_file_name) = v8np_base_uri_and_first_parquet();
        let reader = FileGroupReader::new_with_options(&base_uri, empty_options()).await?;

        let mut stream = reader
            .read_file_slice_from_paths_stream(
                &base_file_name,
                Vec::<&str>::new(),
                &ReadOptions::new().with_batch_size(1)?,
            )
            .await?;
        let mut total_rows = 0;
        let mut batch_count = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            total_rows += batch.num_rows();
            batch_count += 1;
        }
        assert!(total_rows > 0);
        assert!(
            batch_count > 1,
            "no-log-files stream with batch_size=1 should split into multiple batches"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_read_file_slice_from_paths_stream_read_optimized_skips_log_files() -> Result<()> {
        use futures::StreamExt;

        // With read-optimized mode set, the streaming path must short-circuit
        // through `read_base_file_stream` even when log paths are supplied —
        // the bogus log path here would otherwise fail the call.
        let (base_uri, base_file_name) = v8np_base_uri_and_first_parquet();
        let reader = FileGroupReader::new_with_options(
            &base_uri,
            [(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true")],
        )
        .await?;
        let bogus_log = vec![".does-not-exist.log.1_0-0-0".to_string()];

        let mut stream = reader
            .read_file_slice_from_paths_stream(&base_file_name, bogus_log, &ReadOptions::new())
            .await?;
        let mut total_rows = 0;
        while let Some(batch) = stream.next().await {
            total_rows += batch?.num_rows();
        }
        assert!(total_rows > 0);
        Ok(())
    }

    /// Version 2 must not change what a base-file-only read returns.
    ///
    /// Both versions serve this read — version 2 reduces to a base file read —
    /// so this compares their output directly. With no log files there is no
    /// merge for them to disagree about, which makes any difference here a
    /// difference in the base file path itself.
    #[tokio::test]
    async fn version_two_does_not_change_a_base_file_only_read() -> Result<()> {
        let (base_uri, base_file_name) = v8np_base_uri_and_first_parquet();

        let version_one = FileGroupReader::new_with_options(
            &base_uri,
            [(HudiReadConfig::FileGroupReaderVersion.as_ref(), "1")],
        )
        .await?
        .read_file_slice_from_paths(&base_file_name, Vec::<&str>::new(), &ReadOptions::new())
        .await?;

        let version_two_reader = FileGroupReader::new_with_options(
            &base_uri,
            [(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2")],
        )
        .await?;
        assert_eq!(
            version_two_reader.file_group_reader_version()?,
            FileGroupReaderVersion::Two
        );
        let version_two = version_two_reader
            .read_file_slice_from_paths(&base_file_name, Vec::<&str>::new(), &ReadOptions::new())
            .await?;

        assert_eq!(version_two.num_rows(), version_one.num_rows());
        assert_eq!(version_two.schema(), version_one.schema());
        assert_eq!(version_two, version_one);
        Ok(())
    }

    /// Read-optimized mode means the log files are not read, and version 2 must
    /// not resurrect them.
    #[tokio::test]
    async fn version_two_does_not_defeat_read_optimized_mode() -> Result<()> {
        let (base_uri, base_file_name) = v8np_base_uri_and_first_parquet();
        let reader = FileGroupReader::new_with_options(
            &base_uri,
            [
                (HudiReadConfig::FileGroupReaderVersion.as_ref(), "2"),
                (HudiReadConfig::UseReadOptimizedMode.as_ref(), "true"),
            ],
        )
        .await?;

        // A path that cannot be read: the call only succeeds if the log files
        // were dropped rather than handed to the engine.
        let bogus_log = vec![".does-not-exist.log.1_0-0-0".to_string()];
        let batch = reader
            .read_file_slice_from_paths(&base_file_name, bogus_log, &ReadOptions::new())
            .await?;
        assert!(batch.num_rows() > 0);
        Ok(())
    }

    /// A slice with log files, read with version 2, actually reads.
    ///
    /// Selecting a version and reaching it are different things: a test that
    /// only asserts the selection is satisfied by a dispatch wired to nothing.
    /// This one goes through the dispatch to version 2 and back out through
    /// `apply_eager_options`.
    #[tokio::test]
    async fn version_two_reads_a_slice_with_log_files_through_the_dispatch() -> Result<()> {
        let (base_uri, partition, base_file_name, log_file_name) = v8_trips_mor_first_slice();
        let base_path = format!("{partition}/{base_file_name}");
        let log_path = format!("{partition}/{log_file_name}");

        let reader = FileGroupReader::new_with_options(
            &base_uri,
            [(HudiReadConfig::FileGroupReaderVersion.as_ref(), "2")],
        )
        .await?;
        let batch = reader
            .read_file_slice_from_paths(&base_path, vec![log_path.clone()], &ReadOptions::new())
            .await?;

        assert!(batch.num_rows() > 0, "expected a merged result");

        let version_one = FileGroupReader::new_with_options(
            &base_uri,
            [(HudiReadConfig::FileGroupReaderVersion.as_ref(), "1")],
        )
        .await?
        .read_file_slice_from_paths(&base_path, vec![log_path.clone()], &ReadOptions::new())
        .await?;
        assert_eq!(
            batch.num_rows(),
            version_one.num_rows(),
            "row count differs"
        );
        Ok(())
    }

    const POSITIONED_BASE_INSTANT: &str = "20260816160946106";
    const POSITIONED_BASE_FILE: &str = "f1-0_0-1-0_20260816160946106.parquet";
    const POSITIONED_LOG_FILE: &str = ".f1-0_20260816160949986.log.1_0-1-0";

    /// A table directory with one base file holding `k0` and `k1`, and one log
    /// file whose Avro data block updates `k0`, at base position 0, with
    /// `payload`. With `deleted`, the log record also carries a set
    /// `_hoodie_is_deleted`, a field the base file was written without.
    fn positioned_update_slice(payload: &str, deleted: bool) -> tempfile::TempDir {
        positioned_update_slice_of(2, payload, deleted)
    }

    /// [`positioned_update_slice`] over a base file of `k0`..`k{base_rows - 1}`.
    fn positioned_update_slice_of(
        base_rows: usize,
        payload: &str,
        deleted: bool,
    ) -> tempfile::TempDir {
        use crate::file_group::log_file::writer::write_log_block;
        use crate::file_group::log_file::{BlockMetadataKey, BlockType};
        use apache_avro::types::Value;
        use base64::Engine;
        use hudi_test::QuickstartTripsTable;

        let dir = tempfile::tempdir().unwrap();
        // Any merge-on-read table's properties serve: the slice is read by path.
        let props = PathBuf::from(".hoodie").join("hoodie.properties");
        std::fs::create_dir(dir.path().join(".hoodie")).unwrap();
        std::fs::copy(
            PathBuf::from(QuickstartTripsTable::MorPartialUpdateEventTime.path_to_mor_avro())
                .join(&props),
            dir.path().join(&props),
        )
        .unwrap();

        let key = MetaField::RecordKey.as_ref();
        let base_schema = Arc::new(Schema::new(vec![
            Field::new(key, DataType::Utf8, false),
            Field::new("payload", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
        ]));
        let base = RecordBatch::try_new(
            base_schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (0..base_rows).map(|i| format!("k{i}")),
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..base_rows).map(|i| format!("base{i}")),
                )),
                Arc::new(Int64Array::from(vec![1; base_rows])),
            ],
        )
        .unwrap();
        let file = std::fs::File::create(dir.path().join(POSITIONED_BASE_FILE)).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, base_schema, None).unwrap();
        writer.write(&base).unwrap();
        writer.close().unwrap();

        let mut schema_fields = vec![
            serde_json::json!({"name": key, "type": "string"}),
            serde_json::json!({"name": "payload", "type": "string"}),
            serde_json::json!({"name": "ts", "type": "long"}),
        ];
        let mut record = vec![
            (key.to_string(), Value::String("k0".to_string())),
            ("payload".to_string(), Value::String(payload.to_string())),
            ("ts".to_string(), Value::Long(2)),
        ];
        if deleted {
            schema_fields
                .push(serde_json::json!({"name": "_hoodie_is_deleted", "type": "boolean"}));
            record.push(("_hoodie_is_deleted".to_string(), Value::Boolean(true)));
        }
        let schema_json =
            serde_json::json!({"name": "r", "type": "record", "fields": schema_fields}).to_string();
        let schema = apache_avro::Schema::parse_str(&schema_json).unwrap();
        let datum = apache_avro::to_avro_datum(&schema, Value::Record(record)).unwrap();
        // Block version, record count, then the record behind its length.
        let mut content = Vec::new();
        content.extend(3u32.to_be_bytes());
        content.extend(1u32.to_be_bytes());
        content.extend((datum.len() as u32).to_be_bytes());
        content.extend(datum);
        let mut positions = Vec::new();
        roaring::RoaringTreemap::from_iter([0u64])
            .serialize_into(&mut positions)
            .unwrap();
        let header = HashMap::from([
            (
                BlockMetadataKey::InstantTime,
                "20260816160949986".to_string(),
            ),
            (BlockMetadataKey::Schema, schema_json),
            (
                BlockMetadataKey::BaseFileInstantTimeOfRecordPositions,
                POSITIONED_BASE_INSTANT.to_string(),
            ),
            (
                BlockMetadataKey::RecordPositions,
                base64::engine::general_purpose::STANDARD.encode(&positions),
            ),
        ]);
        std::fs::write(
            dir.path().join(POSITIONED_LOG_FILE),
            write_log_block(BlockType::AvroData, header, &content),
        )
        .unwrap();
        dir
    }

    /// Read [`positioned_update_slice`] merging by position or by record key,
    /// as `(key, payload length)` rows in key order.
    async fn read_positioned_update_slice(
        dir: &tempfile::TempDir,
        use_positions: bool,
        extra: &[(&str, &str)],
    ) -> Result<Vec<(String, usize)>> {
        let mut options = vec![
            (
                HudiReadConfig::FileGroupReaderVersion.as_ref().to_string(),
                "2".to_string(),
            ),
            (
                HudiReadConfig::MergeUseRecordPositions.as_ref().to_string(),
                use_positions.to_string(),
            ),
        ];
        options.extend(extra.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let reader =
            FileGroupReader::new_with_options(dir.path().to_str().unwrap(), options).await?;
        let batch = reader
            .read_file_slice_from_paths(
                POSITIONED_BASE_FILE,
                [POSITIONED_LOG_FILE],
                &ReadOptions::new(),
            )
            .await?;
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone()
        };
        let (keys, payloads) = (column(MetaField::RecordKey.as_ref()), column("payload"));
        let mut rows: Vec<(String, usize)> = (0..batch.num_rows())
            .map(|i| (keys.value(i).to_string(), payloads.value(i).len()))
            .collect();
        rows.sort();
        Ok(rows)
    }

    /// A merge by record key reads the base file's key column along with the
    /// output columns. The chunks fetched alongside the log scan must include
    /// it, so a read projecting only `payload` costs the base file as many
    /// requests as one projecting every merge column: seeding only the output
    /// column would fetch the key in one more request after the scan.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_key_merge_fetches_its_base_data_in_one_request() -> Result<()> {
        use crate::storage::counting::CountingObjectStore;
        use futures::TryStreamExt;

        let dir = positioned_update_slice("changed", false);
        let base_url = Url::from_directory_path(dir.path()).unwrap();
        let props = std::fs::read_to_string(dir.path().join(".hoodie").join("hoodie.properties"))?;
        let mut configs: Vec<(String, String)> = props
            .lines()
            .filter(|l| !l.starts_with('#'))
            .filter_map(|l| l.split_once('='))
            .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
            .collect();
        configs.push((
            HudiTableConfig::BasePath.as_ref().to_string(),
            base_url.to_string(),
        ));
        let base_size = std::fs::metadata(dir.path().join(POSITIONED_BASE_FILE))?.len();
        // Base file requests of one key-merge read projecting `columns`, and
        // whether the update reached the output.
        let read = |columns: &'static [&'static str]| {
            let (dir_url, configs) = (base_url.clone(), configs.clone());
            async move {
                let (storage, counts) = CountingObjectStore::local_storage(dir_url);
                let reader = FileGroupReader::new_with_overrides(
                    Some(&storage),
                    Arc::new(HudiConfigs::new(configs)),
                    HashMap::from([
                        (
                            HudiReadConfig::FileGroupReaderVersion.as_ref().to_string(),
                            "2".to_string(),
                        ),
                        (
                            HudiReadConfig::MergeUseRecordPositions.as_ref().to_string(),
                            "false".to_string(),
                        ),
                    ]),
                    HashMap::new(),
                )?;
                let batches: Vec<RecordBatch> = reader
                    .read_file_slice_from_paths_stream_with_base_file_size(
                        POSITIONED_BASE_FILE,
                        Some(base_size),
                        [POSITIONED_LOG_FILE],
                        &ReadOptions::new().with_projection(columns.iter().copied()),
                    )
                    .await?
                    .try_collect()
                    .await?;
                let updated = batches.iter().any(|b| {
                    b.column_by_name("payload")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap()
                        .iter()
                        .any(|v| v == Some("changed"))
                });
                Ok::<_, CoreError>((counts.requests_to(POSITIONED_BASE_FILE).1, updated))
            }
        };
        let (output_only, updated) = read(&["payload"]).await?;
        assert!(updated, "the key merge applied the update");
        let (all_merge_columns, _) = read(&["_hoodie_record_key", "payload", "ts"]).await?;
        assert_eq!(
            output_only, all_merge_columns,
            "projecting fewer columns cost the base file another request"
        );
        Ok(())
    }

    /// A merged read whose log scan fails returns the error at once, without
    /// waiting for the base file chunks fetched alongside the scan, which the
    /// read can no longer use.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_log_scan_does_not_wait_for_the_base_prefetch() -> Result<()> {
        use crate::storage::counting::CountingObjectStore;

        let dir = positioned_update_slice("changed", false);
        let base_url = Url::from_directory_path(dir.path()).unwrap();
        let props = std::fs::read_to_string(dir.path().join(".hoodie").join("hoodie.properties"))?;
        let mut configs: Vec<(String, String)> = props
            .lines()
            .filter(|l| !l.starts_with('#'))
            .filter_map(|l| l.split_once('='))
            .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
            .collect();
        configs.push((
            HudiTableConfig::BasePath.as_ref().to_string(),
            base_url.to_string(),
        ));
        let (store, _) =
            CountingObjectStore::new(Arc::new(object_store::local::LocalFileSystem::new()));
        let delay = std::time::Duration::from_secs(5);
        store.delay_reads(POSITIONED_BASE_FILE, delay);
        let storage = crate::storage::Storage::new_with_object_store(
            base_url,
            store,
            Arc::new(HudiConfigs::empty()),
        );
        let reader = FileGroupReader::new_with_overrides(
            Some(&storage),
            Arc::new(HudiConfigs::new(configs)),
            HashMap::from([(
                HudiReadConfig::FileGroupReaderVersion.as_ref().to_string(),
                "2".to_string(),
            )]),
            HashMap::new(),
        )?
        // The table schema, as a reader holding a timeline has it, so the read
        // opens nothing of the base file before its log scan.
        .with_data_schema(Arc::new(Schema::new(vec![
            Field::new(MetaField::RecordKey.as_ref(), DataType::Utf8, false),
            Field::new("payload", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
        ])));
        let base_size = std::fs::metadata(dir.path().join(POSITIONED_BASE_FILE))?.len();
        let started = std::time::Instant::now();
        let result = reader
            .read_file_slice_from_paths_stream_with_base_file_size(
                POSITIONED_BASE_FILE,
                Some(base_size),
                [".f1-0_20260816160949986.log.9_0-1-0"],
                &ReadOptions::new().with_projection(["payload"]),
            )
            .await;
        assert!(result.is_err(), "the log file does not exist");
        assert!(
            started.elapsed() < delay / 2,
            "the error waited {:?} for the base prefetch",
            started.elapsed()
        );
        Ok(())
    }

    /// A log record carrying a set `_hoodie_is_deleted` that the reader's
    /// schema, taken from the base file, does not have. The merge by record key
    /// keeps the record as an update, and the merge by position must return
    /// the same rows.
    #[tokio::test]
    async fn position_and_key_merges_agree_on_a_delete_field_the_base_file_lacks() -> Result<()> {
        let dir = positioned_update_slice("changed", true);
        let by_key = read_positioned_update_slice(&dir, false, &[]).await?;
        let by_position = read_positioned_update_slice(&dir, true, &[]).await?;
        assert_eq!(
            by_key,
            vec![("k0".to_string(), "changed".len()), ("k1".to_string(), 5)]
        );
        assert_eq!(by_position, by_key);
        Ok(())
    }

    /// A 4 MiB log record under a 1 MiB hard cap on the merge's memory. The
    /// merge by record key spills it, or fails the read when the build has no
    /// spill tier, and the merge by position must end the same way rather than
    /// hold the record in memory past the cap.
    #[tokio::test]
    async fn position_and_key_merges_agree_under_the_hard_memory_cap() -> Result<()> {
        use crate::file_group::reader_v2::buffer::spillable_map::{
            CONFIG_MAX_PEAK_MEMORY, CONFIG_SPILLABLE_MAP_PATH,
        };

        let large = 4 * 1024 * 1024;
        let dir = positioned_update_slice(&"x".repeat(large), false);
        let spill_dir = tempfile::tempdir().unwrap();
        let capped = [
            (CONFIG_MAX_PEAK_MEMORY, "1048576"),
            (
                CONFIG_SPILLABLE_MAP_PATH,
                spill_dir.path().to_str().unwrap(),
            ),
        ];
        let by_key = read_positioned_update_slice(&dir, false, &capped).await;
        let by_position = read_positioned_update_slice(&dir, true, &capped).await;
        #[cfg(feature = "spill-rocksdb")]
        {
            let by_key = by_key?;
            assert_eq!(
                by_key,
                vec![("k0".to_string(), large), ("k1".to_string(), 5)]
            );
            assert_eq!(by_position?, by_key);
        }
        #[cfg(not(feature = "spill-rocksdb"))]
        {
            let by_key = by_key.unwrap_err();
            assert!(matches!(by_key, CoreError::Unsupported(_)), "{by_key}");
            assert_eq!(by_position.unwrap_err().to_string(), by_key.to_string());
        }
        Ok(())
    }

    /// An eager and a streaming read of a slice merged by position, with the
    /// same batch size, return the rows in the same order. The merge appends
    /// the log row that replaces `k0` at the end of the base batch holding
    /// `k0`, so where that row lands shows the batch size the merge read the
    /// base in.
    #[tokio::test]
    async fn eager_and_stream_reads_return_rows_in_the_same_order() -> Result<()> {
        use futures::TryStreamExt;

        let dir = positioned_update_slice_of(4096, "changed", false);
        let reader = FileGroupReader::new_with_options(
            dir.path().to_str().unwrap(),
            [
                (HudiReadConfig::FileGroupReaderVersion.as_ref(), "2"),
                (HudiReadConfig::MergeUseRecordPositions.as_ref(), "true"),
            ],
        )
        .await?;
        let options = ReadOptions::new().with_batch_size(2048)?;
        let eager = reader
            .read_file_slice_from_paths(POSITIONED_BASE_FILE, [POSITIONED_LOG_FILE], &options)
            .await?;
        let streamed: Vec<RecordBatch> = reader
            .read_file_slice_from_paths_stream(
                POSITIONED_BASE_FILE,
                [POSITIONED_LOG_FILE],
                &options,
            )
            .await?
            .try_collect()
            .await?;
        let keys = |batch: &RecordBatch| -> Vec<String> {
            let column = batch
                .column_by_name(MetaField::RecordKey.as_ref())
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..batch.num_rows())
                .map(|i| column.value(i).to_string())
                .collect()
        };
        let streamed: Vec<String> = streamed.iter().flat_map(keys).collect();
        let eager = keys(&eager);
        assert_eq!(eager.len(), 4096);
        assert_eq!(eager.iter().position(|k| k == "k0"), Some(2047));
        assert_eq!(eager, streamed);
        Ok(())
    }

    /// Regression test: no row an incremental read returns may sit outside its
    /// window, including a compacted base row that no log record replaces.
    ///
    /// Compaction merges records from many commits into one base file while
    /// keeping each record's own commit time, so a window admitting the *file*
    /// still has to exclude most of its rows. Version 2 decides per file and
    /// would return them all without the post-merge commit-time filter.
    ///
    /// The fixture is chosen so removing that filter is visible: the compacted
    /// base holds `c` and `d` at the same pre-window commit, and only `c` is
    /// updated by an in-window log record. `d` therefore survives the merge
    /// unmatched, carrying its out-of-window time — a slice whose every stale
    /// row is replaced by the merge would pass even with the filter deleted.
    #[tokio::test]
    async fn test_read_file_slice_from_paths_incremental_excludes_out_of_window_rows() -> Result<()>
    {
        use arrow_array::Array;
        use hudi_test::QuickstartTripsTable;
        let table_path = QuickstartTripsTable::V9MorCompactedIncremental.path_to_mor_avro();
        let base_uri = Url::from_directory_path(&table_path).unwrap().to_string();

        // Compaction wrote this base file, merging `a`@…526409, `b`@…528666 and
        // `c`/`d`@…522627; the log file below updates `c` after it.
        let base_path = "71682de1-30cf-46a9-ae33-f473d7b0960c-0_0-17-24_20260807223529164.parquet";
        let log_path = ".71682de1-30cf-46a9-ae33-f473d7b0960c-0_20260807223530452.log.1_0-22-29";

        // Opens after `c`/`d`'s commit and closes after the log's, so `a`, `b`
        // and the updated `c` are in range while `d` is not.
        let start = "20260807223525000";
        let end = "20260807223531000";

        let reader = FileGroupReader::new_with_options(
            &base_uri,
            [
                (HudiReadConfig::FileGroupReaderVersion.as_ref(), "2"),
                (HudiReadConfig::StartTimestamp.as_ref(), start),
                (HudiReadConfig::EndTimestamp.as_ref(), end),
            ],
        )
        .await?;
        let batch = reader
            .read_file_slice_from_paths(base_path, vec![log_path], &ReadOptions::new())
            .await?;

        let uuids = batch
            .column_by_name("uuid")
            .expect("uuid column")
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .expect("uuid is a string");
        let mut got: Vec<&str> = (0..uuids.len()).map(|i| uuids.value(i)).collect();
        got.sort_unstable();
        assert_eq!(
            got,
            vec!["a", "b", "c"],
            "`d` is a compacted base row from before the window and no log \
             record replaces it, so only the filter can exclude it"
        );

        let times = batch
            .column_by_name(MetaField::CommitTime.as_ref())
            .expect("commit time column");
        let times = times
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .expect("commit time is a string");
        for i in 0..times.len() {
            assert!(
                times.value(i) > start && times.value(i) <= end,
                "row {i} has commit time {} outside ({start}, {end}]",
                times.value(i)
            );
        }
        Ok(())
    }

    /// The read ends before the compaction that wrote the base file, so no log
    /// record is in range, but the base still holds the rows of earlier commits.
    #[tokio::test]
    async fn end_bound_before_a_compaction_keeps_the_rows_it_carried_over() -> Result<()> {
        use hudi_test::QuickstartTripsTable;
        let table_path = QuickstartTripsTable::V9MorCompactedIncremental.path_to_mor_avro();
        let base_uri = Url::from_directory_path(&table_path).unwrap().to_string();
        let base_path = "71682de1-30cf-46a9-ae33-f473d7b0960c-0_0-17-24_20260807223529164.parquet";
        let log_path = ".71682de1-30cf-46a9-ae33-f473d7b0960c-0_20260807223530452.log.1_0-22-29";
        let start = (HudiReadConfig::StartTimestamp.as_ref(), "20000101000000000");
        let end = (HudiReadConfig::EndTimestamp.as_ref(), "20260807223525000");

        for bounds in [vec![end], vec![start, end]] {
            let reader = FileGroupReader::new_with_options(&base_uri, bounds.clone()).await?;
            for options in [
                ReadOptions::new(),
                ReadOptions::new().with_projection(["uuid"]),
            ] {
                let case = format!("{bounds:?}, {:?}", options.projection);
                let eager = reader
                    .read_file_slice_from_paths(base_path, vec![log_path], &options)
                    .await?;
                let stream: Vec<RecordBatch> = reader
                    .read_file_slice_from_paths_stream(base_path, vec![log_path], &options)
                    .await?
                    .try_collect()
                    .await?;
                for (form, batches) in [("eager", vec![eager]), ("stream", stream)] {
                    let mut uuids = Vec::new();
                    for batch in &batches {
                        let column = batch.column_by_name("uuid").unwrap();
                        let column = column
                            .as_any()
                            .downcast_ref::<arrow_array::StringArray>()
                            .unwrap();
                        uuids.extend(column.iter().flatten());
                    }
                    uuids.sort_unstable();
                    assert_eq!(uuids, ["c", "d"], "{form}, {case}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_new_with_overrides_invalid_dfs_buffer_max_size_returns_config_error() {
        use crate::config::error::ConfigError;
        use crate::storage::reader::CONFIG_DFS_BUFFER_MAX_SIZE;

        let dir = tempfile::tempdir().unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let base_configs = Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath.as_ref(),
            base_url.as_str(),
        )]));
        let extra_hudi_opts =
            HashMap::from([(CONFIG_DFS_BUFFER_MAX_SIZE.to_string(), "abc".to_string())]);

        let err = FileGroupReader::new_with_overrides(
            None,
            base_configs,
            extra_hudi_opts,
            HashMap::new(),
        )
        .unwrap_err();
        assert!(
            matches!(err, CoreError::Config(ConfigError::InvalidValue(_))),
            "expected CoreError::Config(InvalidValue), got: {err:?}"
        );
    }
}

#[cfg(test)]
mod file_group_reader_version_tests {
    use super::*;
    use hudi_test::SampleTable;

    async fn reader_with(
        options: impl IntoIterator<Item = (&'static str, String)>,
    ) -> Result<FileGroupReader> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
        FileGroupReader::new_with_options(base_url.as_ref(), options).await
    }

    /// File group reader version 2 is what a caller who sets nothing gets.
    /// Asserted directly because no other test says which version produced its
    /// result, so a default that flipped by accident would go unnoticed.
    #[tokio::test]
    async fn test_file_group_reader_version_unset_returns_two() -> Result<()> {
        let reader = reader_with(Vec::<(&'static str, String)>::new()).await?;
        assert_eq!(
            reader.file_group_reader_version()?,
            FileGroupReaderVersion::Two
        );
        Ok(())
    }

    /// Version 1 remains reachable, so a caller can opt out of version 2
    /// entirely rather than relying on it to keep falling back.
    #[tokio::test]
    async fn test_file_group_reader_version_one_returns_one() -> Result<()> {
        let reader = reader_with([(
            HudiReadConfig::FileGroupReaderVersion.as_ref(),
            "1".to_string(),
        )])
        .await?;
        assert_eq!(
            reader.file_group_reader_version()?,
            FileGroupReaderVersion::One
        );
        Ok(())
    }

    /// The guard inside the check, reached only if the dispatch's metadata
    /// routing were ever removed. Asserted directly because the dispatch answers
    /// metadata tables before the check runs, so no read can reach it today —
    /// which is exactly why it must keep erroring rather than merge metadata
    /// records under the data table's key, merge rule and partition semantics.
    #[tokio::test]
    async fn test_version_two_unsupported_reason_metadata_table_returns_error() -> Result<()> {
        use crate::config::HudiConfigs;
        use crate::config::table::HudiTableConfig;
        use std::collections::HashMap;
        use std::sync::Arc;

        let configs = Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath.as_ref(),
            super::tests::get_metadata_table_base_uri(),
        )]));
        let reader =
            FileGroupReader::new_with_overrides(None, configs, HashMap::new(), HashMap::new())?;
        let err = reader.version_two_unsupported_reason(false).unwrap_err();
        assert!(
            matches!(err, CoreError::Unsupported(ref m) if m.contains("metadata table")),
            "expected an unsupported error naming the metadata table, got {err:?}"
        );
        Ok(())
    }

    /// A typo must not read with the other version. `get_or_default` would have
    /// swallowed this and left the caller believing they had exercised version 2.
    #[tokio::test]
    async fn test_file_group_reader_version_unrecognised_returns_config_error() -> Result<()> {
        let reader = reader_with([(
            HudiReadConfig::FileGroupReaderVersion.as_ref(),
            "9".to_string(),
        )])
        .await?;
        let err = reader.file_group_reader_version().unwrap_err();
        assert!(
            matches!(err, CoreError::Config(_)),
            "expected a config error, got {err:?}"
        );
        assert!(
            err.to_string().contains("9"),
            "the error must name the value"
        );
        Ok(())
    }

    /// A merging read on an ordinary table has no reason to be refused, so
    /// version 2 serves it. The refusals below are the exceptions; this asserts
    /// they have not quietly become the rule.
    #[tokio::test]
    async fn test_version_two_unsupported_reason_ordinary_merging_read_returns_none() -> Result<()>
    {
        let reader = reader_with([(
            HudiReadConfig::FileGroupReaderVersion.as_ref(),
            "2".to_string(),
        )])
        .await?;
        assert_eq!(
            reader.file_group_reader_version()?,
            FileGroupReaderVersion::Two
        );

        assert_eq!(
            reader.version_two_unsupported_reason(false)?,
            None,
            "an ordinary merging read must be served by version 2"
        );
        Ok(())
    }

    /// The default returns what version 1 returns, cell for cell.
    ///
    /// Version 2 serves this read, so the two are different code paths and the
    /// comparison is a real differential one.
    #[tokio::test]
    async fn test_read_file_slice_from_paths_default_version_matches_version_one() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
        let table = crate::table::Table::new(base_url.as_str()).await?;
        let slices = table.get_file_slices(&ReadOptions::new()).await?;
        assert!(!slices.is_empty(), "fixture must have a file slice to read");

        let read_with = async |version: Option<&str>| -> Result<Vec<String>> {
            let options: Vec<(&str, String)> = match version {
                Some(e) => vec![(
                    HudiReadConfig::FileGroupReaderVersion.as_ref(),
                    e.to_string(),
                )],
                None => Vec::new(),
            };
            let reader = FileGroupReader::new_with_options(base_url.as_ref(), options).await?;
            // Rendered cell by cell rather than counted: a row count would
            // match even if the columns or the values differed.
            let mut rendered: Vec<String> = Vec::new();
            for slice in &slices {
                let batch = reader.read_file_slice(slice, &ReadOptions::new()).await?;
                let names: Vec<String> = batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|f| f.name().clone())
                    .collect();
                rendered.push(names.join(","));
                for row in 0..batch.num_rows() {
                    let cells: Vec<String> = batch
                        .columns()
                        .iter()
                        .map(|col| {
                            arrow_cast::display::array_value_to_string(col.as_ref(), row)
                                .unwrap_or_else(|_| "<unrenderable>".to_string())
                        })
                        .collect();
                    rendered.push(cells.join(" | "));
                }
            }
            rendered.sort();
            Ok(rendered)
        };

        assert_eq!(
            read_with(None).await?,
            read_with(Some("1")).await?,
            "the default must return what an explicit version 1 read returns"
        );
        Ok(())
    }

    /// A table declaring a CUSTOM record merge mode still reads when there is
    /// nothing to merge.
    ///
    /// The refusal exists because merging without the table's own merger drops
    /// deletes on a commit-time-ordered table. But a copy-on-write slice and a
    /// read-optimized read never consult a merger, so refusing them would break
    /// reads that work today over a mode they never reach — and version 2 being
    /// the default means nobody opted in to that.
    #[tokio::test]
    async fn test_version_two_unsupported_reason_custom_merge_mode_without_merge_returns_none()
    -> Result<()> {
        let reader = reader_with([("hoodie.record.merge.mode", "CUSTOM".to_string())]).await?;

        assert_eq!(
            reader.version_two_unsupported_reason(true)?,
            None,
            "a read with nothing to merge must not be refused for a merge mode"
        );
        Ok(())
    }

    /// The same table is refused once a merge is actually involved.
    #[tokio::test]
    async fn test_version_two_unsupported_reason_custom_merge_mode_with_merge_returns_error()
    -> Result<()> {
        let reader = reader_with([("hoodie.record.merge.mode", "CUSTOM".to_string())]).await?;

        let err = reader.version_two_unsupported_reason(false).unwrap_err();
        assert!(
            matches!(err, CoreError::Unsupported(_)),
            "expected a refusal, got {err:?}"
        );
        assert!(
            err.to_string().contains("CUSTOM"),
            "the error must name why"
        );
        Ok(())
    }

    /// The CUSTOM refusal is narrow: it no longer fires for a table whose payload
    /// class names a merger version 2 implements.
    ///
    /// Read on the real metadata table, which is the only such table there is: it
    /// states `hoodie.record.merge.mode=CUSTOM` and names `HoodieMetadataPayload`.
    /// The read is still refused, by the *metadata table* gate one check later, and
    /// that is what this asserts — the reason changed, which is exactly the scope
    /// of this change. Lifting the metadata-table routing is separate work, so
    /// until then the merger stays unreachable through this entry point.
    ///
    /// Asserting on which refusal fires, rather than that none does, keeps the
    /// test honest about that: a test demanding `is_ok()` here could only pass by
    /// also lifting a gate this change deliberately leaves alone.
    #[tokio::test]
    async fn test_the_custom_gate_no_longer_refuses_the_metadata_payload() -> Result<()> {
        let url = super::tests::get_metadata_table_base_uri();
        let reader =
            FileGroupReader::new_with_options(&url, crate::config::util::empty_options()).await?;

        assert_eq!(
            reader.hudi_configs.get_raw("hoodie.record.merge.mode"),
            Some("CUSTOM"),
            "the fixture must really be a CUSTOM table, or this test is vacuous"
        );

        let err = reader
            .version_two_unsupported_reason(false)
            .expect_err("the metadata table is still refused, by a later gate");
        let message = err.to_string();
        assert!(
            !message.contains("CUSTOM record merge mode"),
            "the CUSTOM gate must no longer be the one refusing this table, got: {message}"
        );
        assert!(
            message.contains("metadata table"),
            "the refusal must come from the metadata-table gate, got: {message}"
        );
        Ok(())
    }

    /// Regression test: the gate's promise held at the gate but not behind it: the
    /// engine refused the merge mode it was never going to consult, so a
    /// base-file-only read of a CUSTOM table failed end to end while the
    /// streaming path served it. Read the whole table both ways to pin the
    /// promise where it broke.
    #[tokio::test]
    async fn test_custom_merge_mode_reads_base_only_slices_end_to_end() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let table = crate::table::Table::new(base_url.as_str()).await?;
        let slices = table.get_file_slices(&ReadOptions::new()).await?;
        assert!(!slices.is_empty(), "fixture must have a file slice to read");

        let read_all = async |options: Vec<(&str, String)>| -> Result<usize> {
            let reader = FileGroupReader::new_with_options(base_url.as_ref(), options).await?;
            let mut rows = 0;
            for slice in &slices {
                rows += reader
                    .read_file_slice(slice, &ReadOptions::new())
                    .await?
                    .num_rows();
            }
            Ok(rows)
        };

        let custom = ("hoodie.record.merge.mode", "CUSTOM".to_string());
        let default_rows = read_all(vec![custom.clone()]).await?;
        let v1_rows = read_all(vec![
            custom,
            (
                HudiReadConfig::FileGroupReaderVersion.as_ref(),
                "1".to_string(),
            ),
        ])
        .await?;
        assert!(default_rows > 0, "the fixture has rows");
        assert_eq!(
            default_rows, v1_rows,
            "both versions must read the same rows"
        );
        Ok(())
    }

    /// A read-optimized read ignores the log files, so it follows the same
    /// rule as a copy-on-write slice: served, whatever the merge mode says.
    #[tokio::test]
    async fn test_custom_merge_mode_reads_read_optimized_end_to_end() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
        let table = crate::table::Table::new(base_url.as_str()).await?;
        let slices = table.get_file_slices(&ReadOptions::new()).await?;
        assert!(!slices.is_empty(), "fixture must have a file slice to read");

        let reader = FileGroupReader::new_with_options(
            base_url.as_ref(),
            [("hoodie.record.merge.mode", "CUSTOM".to_string())],
        )
        .await?;
        let options = ReadOptions::new().with_hudi_option(
            HudiReadConfig::UseReadOptimizedMode.as_ref(),
            "true".to_string(),
        );
        let mut rows = 0;
        for slice in &slices {
            rows += reader.read_file_slice(slice, &options).await?.num_rows();
        }
        assert!(rows > 0, "a read-optimized read must be served");
        Ok(())
    }

    /// The same table errors once a merge is real, and the error names the
    /// version that reads it.
    #[tokio::test]
    async fn test_custom_merge_mode_merging_read_errors_end_to_end() -> Result<()> {
        let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
        let table = crate::table::Table::new(base_url.as_str()).await?;
        let slices = table.get_file_slices(&ReadOptions::new()).await?;
        let slice = slices
            .iter()
            .find(|s| s.has_log_file())
            .expect("fixture must have a slice with log files");

        let reader = FileGroupReader::new_with_options(
            base_url.as_ref(),
            [("hoodie.record.merge.mode", "CUSTOM".to_string())],
        )
        .await?;
        let err = reader
            .read_file_slice(slice, &ReadOptions::new())
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("hoodie.read.file.group.reader.version=1"),
            "the error must name the way back, got: {err}"
        );
        Ok(())
    }

    /// Regression test: a base file whose format is only knowable from its extension
    /// falls back to version 1 rather than being read as parquet.
    ///
    /// The gate refuses a format by name, not by "not parquet".
    ///
    /// It used to refuse every non-parquet format. That was load-bearing rather
    /// than merely coarse: behind it, version 2 resolved the format from
    /// `hoodie.table.base.file.format` alone, so a base file whose format only
    /// its extension names would have been opened with the parquet reader. The
    /// gate refusing first is what kept that unreachable, which is why the
    /// narrowing here and the per-path resolution in `resolve_reader_context`
    /// are one change: narrowing alone would make it reachable.
    ///
    /// HFile no longer falls back. Version 1 has no HFile base file reader and
    /// its log decoder refuses HFile blocks, so diverting a readable slice there
    /// turned it into an error; `hfile_base_file_table` reads it through version
    /// two instead.
    #[tokio::test]
    async fn test_version_two_unsupported_reason_admits_a_default_table() -> Result<()> {
        let reader = reader_with(Vec::<(&'static str, String)>::new()).await?;

        assert_eq!(
            reader.version_two_unsupported_reason(false)?,
            None,
            "no known base file format is diverted to version 1 by this gate"
        );
        Ok(())
    }

    /// The gate admits a real Lance fixture's own base file, under that
    /// fixture's own configs.
    ///
    /// The sibling test above uses a synthetic `"part/f.lance"` and the minimal
    /// props fixture, so a gate reason that depends on a *table's* configuration
    /// would slip past it: the read would quietly fall back to version 1 and the
    /// end-to-end Lance test, which only compares the two versions' rows, would
    /// still pass. Asserting `None` here with the fixture's configuration loaded
    /// is what pins that this fixture reaches version 2 at all.
    #[cfg(feature = "lance")]
    #[tokio::test]
    async fn test_version_two_admits_the_lance_fixtures_own_base_file() -> Result<()> {
        use std::fs::canonicalize;
        use url::Url;

        let table_path = SampleTable::V9LanceNonhivestyle.path_to_mor_avro();
        let url = Url::from_file_path(canonicalize(&table_path).unwrap()).unwrap();
        let reader =
            FileGroupReader::new_with_options(url.as_ref(), Vec::<(&'static str, String)>::new())
                .await?;

        assert_eq!(
            reader
                .hudi_configs
                .get_raw(HudiTableConfig::BaseFileFormat.as_ref()),
            Some("LANCE"),
            "the fixture must load its own LANCE format config, or this test is vacuous"
        );

        let base_file = first_base_file_with_extension(&table_path, "lance")
            .expect("the Lance fixture must ship a .lance base file");

        for base_file_only in [false, true] {
            assert_eq!(
                reader.version_two_unsupported_reason(base_file_only)?,
                None,
                "base_file_only={base_file_only}: '{base_file}' must reach version 2, \
                 not fall back"
            );
        }
        Ok(())
    }

    /// Without the `lance` feature a Lance base file is refused by name, whether
    /// the table config or only the file's extension names the format.
    #[cfg(not(feature = "lance"))]
    #[tokio::test]
    async fn test_lance_base_file_without_lance_feature_returns_unsupported() -> Result<()> {
        use std::fs::canonicalize;
        use url::Url;

        let refused = |err: &CoreError| {
            err.to_string().contains("Unsupported base file format: lance (hudi-core was built without its `lance` feature")
        };
        let table_path = SampleTable::V9LanceNonpartitioned.path_to_cow_fresh();
        let url = Url::from_file_path(canonicalize(&table_path).unwrap()).unwrap();
        let base_file = first_base_file_with_extension(&table_path, "lance")
            .expect("the Lance fixture must ship a .lance base file");

        let Err(err) =
            FileGroupReader::new_with_options(url.as_ref(), Vec::<(&str, &str)>::new()).await
        else {
            panic!("a reader for a LANCE table must not open without the feature");
        };
        assert!(refused(&err), "{err}");

        // Stripping the format config leaves only the extension to name it.
        let props_path = std::path::Path::new(&table_path).join(".hoodie/hoodie.properties");
        let props = std::fs::read_to_string(&props_path).unwrap();
        assert!(props.contains("hoodie.table.base.file.format=LANCE"));
        let props_without_format = props
            .lines()
            .filter(|line| !line.starts_with("hoodie.table.base.file.format="))
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(&props_path, props_without_format).unwrap();

        for version in ["1", "2"] {
            let reader = FileGroupReader::new_with_options(
                url.as_ref(),
                [(HudiReadConfig::FileGroupReaderVersion.as_ref(), version)],
            )
            .await?;
            let err = reader
                .read_file_slice_from_paths(&base_file, Vec::<&str>::new(), &ReadOptions::new())
                .await
                .expect_err("a Lance base file must not be read without the feature");
            assert!(refused(&err), "reader version {version}: {err}");
        }
        Ok(())
    }

    /// The first base file under `table_path` with the given extension, as a
    /// path relative to the table root — which is the shape the reader is given.
    ///
    /// Discovered rather than hardcoded: the fixtures' base file names carry a
    /// UUID and a commit instant, so a literal would rot the next time one is
    /// regenerated.
    fn first_base_file_with_extension(table_path: &str, extension: &str) -> Option<String> {
        fn walk(dir: &std::path::Path, extension: &str, out: &mut Vec<std::path::PathBuf>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    // `.hoodie` holds the timeline and the metadata table, not
                    // this table's base files.
                    if path.file_name().is_some_and(|name| name == ".hoodie") {
                        continue;
                    }
                    walk(&path, extension, out);
                } else if path
                    .extension()
                    .is_some_and(|found| found.eq_ignore_ascii_case(extension))
                {
                    out.push(path);
                }
            }
        }

        let root = std::path::Path::new(table_path);
        let mut found = Vec::new();
        walk(root, extension, &mut found);
        found.sort();
        found.first().map(|path| {
            path.strip_prefix(root)
                .unwrap_or(path)
                .to_string_lossy()
                .to_string()
        })
    }

    /// Regression test: a table that drops its partition columns from the data files
    /// falls back to version 1 rather than null-filling them.
    ///
    /// Neither reader reconstructs a dropped partition column from the
    /// partition path. Version 1 fails a projection naming one; version 2 sees
    /// a column the base file lacks and null-fills it, turning a refusal into a
    /// wrong value. Version 2 being the default made that the answer for every
    /// such table.
    #[tokio::test]
    async fn test_version_two_unsupported_reason_dropped_partition_fields_returns_reason()
    -> Result<()> {
        use crate::config::HudiConfigs;
        use crate::config::table::HudiTableConfig;
        use std::collections::HashMap;
        use std::sync::Arc;

        // Built from configs rather than resolved from storage: the fixture's
        // own `hoodie.properties` says `false`, and it wins over an option
        // passed to the builder.
        let base_url = SampleTable::V6Nonpartitioned.url_to_mor_parquet();
        let configs = Arc::new(HudiConfigs::new([
            (HudiTableConfig::BasePath.as_ref(), base_url.to_string()),
            (
                HudiTableConfig::DropsPartitionFields.as_ref(),
                "true".to_string(),
            ),
        ]));
        let reader =
            FileGroupReader::new_with_overrides(None, configs, HashMap::new(), HashMap::new())?;

        assert!(
            reader
                .version_two_unsupported_reason(false)?
                .is_some_and(|reason| reason.contains("partition columns")),
            "a table dropping its partition columns must fall back to version 1"
        );
        Ok(())
    }

    /// A metadata table is served by version 1 whatever the setting
    /// says, so setting the version globally cannot make one unreadable — table
    /// listing itself reads one.
    #[tokio::test]
    async fn test_file_group_reader_version_metadata_table_returns_one() -> Result<()> {
        use crate::config::HudiConfigs;
        use crate::config::table::HudiTableConfig;
        use std::collections::HashMap;
        use std::sync::Arc;

        // Built from configs rather than resolved from storage: a metadata table
        // has no `hoodie.properties` of its own to load.
        let configs = Arc::new(HudiConfigs::new([
            (
                HudiTableConfig::BasePath.as_ref(),
                super::tests::get_metadata_table_base_uri(),
            ),
            (
                HudiReadConfig::FileGroupReaderVersion.as_ref(),
                "2".to_string(),
            ),
        ]));
        let reader =
            FileGroupReader::new_with_overrides(None, configs, HashMap::new(), HashMap::new())?;
        assert!(reader.is_metadata_table());
        assert_eq!(
            reader.file_group_reader_version()?,
            FileGroupReaderVersion::One
        );
        Ok(())
    }

    /// A per-slice read, as an engine planning with its own file system view
    /// makes through the FFI, refuses a bootstrap skeleton base file.
    #[tokio::test]
    async fn a_bootstrap_skeleton_is_refused_by_a_per_slice_read() -> Result<()> {
        let fixture = hudi_test::SampleTable::V9MetadataOnlyBootstrap;
        for &format in fixture.available_formats() {
            let path = fixture.path(format);
            let table = crate::table::Table::new(&path).await?;
            let skeleton = table
                .plan_file_slices(&ReadOptions::new())
                .await?
                .into_iter()
                .find(|fs| {
                    fs.base_file
                        .as_ref()
                        .is_some_and(BaseFile::is_metadata_bootstrap_skeleton)
                })
                .expect("the fixture keeps a skeleton slice");
            let base = skeleton.base_file_relative_path()?.unwrap();
            let reader =
                FileGroupReader::new_with_options(&path, crate::config::util::empty_options())
                    .await?;
            let refused = |result: Result<()>| matches!(result, Err(CoreError::Unsupported(msg)) if msg.contains("bootstrap skeleton"));
            let no_logs = Vec::<String>::new;
            assert!(
                refused(
                    reader
                        .read_file_slice_from_paths(&base, no_logs(), &ReadOptions::new())
                        .await
                        .map(|_| ())
                ),
                "{format:?}: eager read"
            );
            assert!(
                refused(
                    reader
                        .read_file_slice_from_paths_stream(&base, no_logs(), &ReadOptions::new())
                        .await
                        .map(|_| ())
                ),
                "{format:?}: stream read"
            );
        }
        Ok(())
    }
}
