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

//! Mirrors Java's `HoodieReaderContext<T>` — the engine-agnostic reader context
//! that flows through the entire file group reader call stack.
//!
//! In Java, `HoodieReaderContext<T>` is an engine-specific object (Spark, Flink)
//! that carries merge mode, instant range, schema handler, etc. In Rust, we work
//! directly with Arrow `RecordBatch`es, so this is a plain data struct carrying
//! the structured configuration that the reader stack needs.

use super::record_context::RecordContext;
use super::schema_handler::FileGroupReaderSchemaHandler;
use crate::config::table::HudiTableConfig;
use crate::storage::{PageSelector, RowFilterBuilder, RowGroupSelector};
use crate::timeline::selector::InstantRange;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Owned inputs for the Gate-3 completed/inflight check in the log scan.
///
/// Mirrors the SET check Java's `BaseHoodieLogRecordReader.scanInternalV1` performs for
/// `tableVersion < 8`: a data/delete block is skipped when its instant is in
/// `filterInflights()` OR not in `filterCompletedInstants()` (with archived instants treated as
/// committed). Held by the reader so it can be built once from the active timeline and borrowed for
/// each scan.
///
/// The gate is only meaningful for tables with a v1 timeline layout (table version < 8). For v8+
/// tables the per-delta-commit log files are already excluded at the completion-time file-slice
/// level, so callers leave this `None` (see `forward_scan_pass1`), preserving prior behavior.
///
/// Lives here rather than with the scan that consumes it: [`ReaderContext`] holds it as a field, so
/// defining it alongside the scanner would make the context and the scanner import each other.
#[derive(Debug, Clone, Default)]
pub struct CompletionGateInputs {
    /// Active completed-commit instant times (Java `filterCompletedInstants()`).
    pub completed_instants: HashSet<String>,
    /// Active inflight/requested instant times (Java `filterInflights()`).
    ///
    /// Carried for parity with Java's two-set check; it cannot change an outcome for the
    /// producer in this crate. `Table` subtracts the completed set when building this one, and
    /// the archived boundary is the minimum over *all* active instants including these — so an
    /// instant listed here fails the committed test already, and the `!inflight` term never
    /// decides anything. A different producer, supplying sets that overlap, would need it.
    pub inflight_instants: HashSet<String>,
    /// First active-timeline instant. An instant strictly before it is archived; archival only
    /// removes completed instants, so an archived instant is committed. `None` disables the
    /// archived fallback (every candidate must then be in `completed_instants`).
    pub archived_boundary: Option<String>,
}

/// Config key selecting how a slice's base and log records are combined.
/// `skip_merge` reads them unmerged. Hudi's own spelling is looked up by name
/// rather than modelled as a [`HudiReadConfig`](crate::config::read::HudiReadConfig).
pub const CONFIG_MERGE_TYPE: &str = "hoodie.datasource.merge.type";

pub(crate) fn skips_merge(merge_type: Option<&str>) -> bool {
    merge_type.is_some_and(|value| value.eq_ignore_ascii_case("skip_merge"))
}

/// Reader context that flows through the file group reader call stack.
///
/// Mirrors Java's `HoodieReaderContext<T>`, carrying structured reader
/// configuration instead of raw config key-value maps.
///
/// ## Java counterpart
///
/// | Java field / method                        | Rust field                              |
/// |--------------------------------------------|-----------------------------------------|
/// | `readerContext.getTablePath()`              | `table_path`                            |
/// | `readerContext.getLatestCommitTime()`       | `latest_commit_time`                    |
/// | `readerContext.getMergeMode()`              | `merge_mode`                            |
/// | `readerContext.getInstantRange()`           | `instant_range`                         |
/// | `readerContext.getRecordContext().format()`  | `base_file_format`                      |
/// | `readerContext.getHasLogFiles()`            | `has_log_files`                         |
/// | `readerContext.getRecordContext()`          | `record_context`                        |
/// | `readerContext.getSchemaHandler()`          | `schema_handler`                        |
/// | `metaClient.getTableConfig()` (config map)  | `table_config`                          |
/// | `props` (hoodie reader config overrides)    | `hoodie_reader_config`                  |
#[derive(Clone)]
pub struct ReaderContext {
    pub table_path: String,
    pub latest_commit_time: String,
    pub base_file_format: String,
    pub has_log_files: bool,
    pub has_bootstrap_base_file: bool,
    pub needs_bootstrap_merge: bool,
    pub should_merge_use_record_position: bool,
    pub enable_logical_timestamp_field_repair: bool,
    pub iterator_mode: String,
    pub merge_mode: MergeMode,
    pub merge_strategy_id: String,
    pub instant_range: Option<InstantRange>,
    /// Exact selection for log blocks. Base files keep their separate bounds
    /// because a compacted file can contain records from earlier instants.
    pub log_instant_range: Option<InstantRange>,
    /// The engine-specific record context for record-level operations.
    ///
    /// Mirrors Java's `HoodieReaderContext.recordContext` field.
    /// In Java this is a persistent mutable field set at construction and
    /// shared across all consumers. In Rust it is set once and shared via
    /// `Arc<ReaderContext>`.
    ///
    /// Constructed from `table_config` + `partition_path`, mirroring Java's
    /// `RecordContext(tableConfig, typeConverter)`.
    pub record_context: RecordContext,
    /// Schema management for the read pipeline.
    ///
    /// Mirrors Java's `HoodieReaderContext.schemaHandler` field
    /// (`FileGroupReaderSchemaHandler<T>`).
    pub schema_handler: FileGroupReaderSchemaHandler,
    pub table_config: HashMap<String, String>,
    /// Per-read overrides. Populated by
    /// [`resolve_reader_context`](crate::file_group::reader_v2::resolver::resolve_reader_context)
    /// from the `hoodie.read.*` keys plus the individually-named ones its
    /// `READER_CONFIG_KEYS` lists — anything a consumer looks up here must
    /// appear in one of those two, or it reads as unset.
    pub hoodie_reader_config: HashMap<String, String>,
    /// Optional parquet `RowFilter` builder for predicate pushdown into base
    /// parquet files and parquet-format log blocks; `None` when no predicate was
    /// pushed.
    ///
    /// Whether it actually gets installed is gated by whether the read merges:
    /// `HoodieFileGroupReader::base_read_pushdown_is_safe` for the base file
    /// (no log files on the split, or [`Self::mor_pk_safe`]), and
    /// [`Self::mor_pk_safe`] alone for a parquet log block, which by definition
    /// only exists on a slice that does merge.
    ///
    /// [`resolve_reader_context`](crate::file_group::reader_v2::resolver::resolve_reader_context)
    /// leaves it `None`; a slice read sets it from the caller's filters
    /// (`file_group::pushdown`), and the caller still applies those filters
    /// after the merge.
    pub row_filter_builder: Option<RowFilterBuilder>,
    /// Optional row-group selector for pruning base parquet reads from footer
    /// statistics; `None` when no caller supplied one.
    ///
    /// Gated by the same "does this read merge?" condition as
    /// [`Self::row_filter_builder`], and for a stronger reason: pruning drops
    /// base rows before the log merge runs, so on a merging read it could remove
    /// a row the merge would have updated into a match. The row filter at least
    /// sees every row.
    pub row_group_selector: Option<RowGroupSelector>,
    /// Optional page selector for pruning the pages of the row groups the
    /// row-group selector keeps, from the page index; `None` when no caller
    /// supplied one.
    ///
    /// The base reader honours it only beside [`Self::row_group_selector`], so
    /// it needs no gate of its own: withdrawing the row-group selector
    /// withdraws this with it.
    pub page_selector: Option<PageSelector>,
    /// Record keys or key prefixes the read is interested in, pushed into the base
    /// file reader so a key-ordered format seeks instead of scanning.
    ///
    /// Beside `row_filter_builder` because it is the same kind of thing — a caller's
    /// predicate travelling to the reader — and the two are attached to the read
    /// options in one place for the same reason: a read that silently lost one
    /// returns the right rows more slowly, which is the hard kind of regression to
    /// notice.
    ///
    /// Only a format that can seek by key honours it; the others return every row,
    /// which is the fallback Java takes when a reader reports no key-predicate
    /// support. Set by callers above the reader, such as the metadata table's, and
    /// `None` for an ordinary table read.
    pub key_predicate: Option<crate::file_group::base_file::reader::KeyPredicate>,
    /// True when [`Self::row_filter_builder`] references only primary-key
    /// columns and is therefore safe to push into MERGE_ON_READ base + log
    /// readers. Mirrors Java's `morFilters` filter set, which is computed via
    /// `filterIsSafeForPrimaryKey` and applied to both base parquet files and
    /// parquet log blocks via the same `readerContext.getFileRecordIterator`
    /// entry point.
    ///
    /// On COPY_ON_WRITE tables this flag is irrelevant — all filters push
    /// because no merge happens. On MERGE_ON_READ, only filters with this
    /// flag true are pushed; filters touching non-PK columns wait for
    /// post-merge evaluation (handled by the caller — Velox/Spark — above
    /// the FG reader).
    pub mor_pk_safe: bool,
    /// Predicate columns the TABLE schema declares tz-aware millis, i.e. the only
    /// columns the apache/hudi#18132 logical-type repair can reinterpret on read.
    ///
    /// Parquet evaluates a pushed predicate against a file's PHYSICAL values,
    /// before `project_batch_to_schema` runs. That is sound only while a physical
    /// value means what its physical type says, which the repair breaks: a legacy
    /// file labels the column micros while the stored i64 is millis, so a
    /// millis-semantics literal reads those rows as 1970 and the scan drops rows
    /// that match. A post-scan filter cannot restore them.
    ///
    /// Computed once per scan by whoever supplies [`Self::row_filter_builder`], from
    /// that predicate's referenced columns and the table schema, via
    /// [`crate::schema::batch_evolution::repair_risk_columns`]; routed here by
    /// [`HoodieFileGroupReaderBuilder::with_repair_risk_columns`](crate::file_group::reader_v2::HoodieFileGroupReaderBuilder::with_repair_risk_columns).
    /// **Empty on every table whose predicate touches no tz-aware millis column,
    /// which is the common case**; the base read then skips the per-file footer
    /// comparison entirely and keeps all pushdown.
    ///
    /// Non-empty only arms the check. Whether a given file actually mislabels one
    /// of these columns is decided per file against its footer schema, in
    /// `HoodieFileGroupReader::make_base_file_source`.
    ///
    /// Empty is also the default, so a caller that pushes a filter without setting
    /// this gets no guard. That is deliberate — the reader cannot derive a
    /// predicate's columns from an opaque [`RowFilterBuilder`] — and it is why
    /// `with_repair_risk_columns` is documented as required alongside
    /// `with_row_filter_builder` rather than as a tuning knob.
    pub repair_risk_columns: Vec<String>,
    /// Gate-3 completed/inflight inputs (completed/inflight/archived sets).
    /// Carried here mirroring [`Self::instant_range`]. `Some` only when the caller holds a
    /// timeline *and* the table version is below 8 — see
    /// [`crate::table::Table::completion_gate_inputs`]. `None` otherwise: for v8+, where the
    /// whole log file is dropped at slice-build time, and for a caller handed bare paths with
    /// no timeline (the cxx bridge). Either way Gate 3 becomes a no-op. Consumed by the log
    /// scan builder in `buffer::loader::scan_log_files`.
    ///
    /// Not scoped to snapshot reads, though: the gate only ever EXCLUDES blocks whose instant
    /// is pending, so it holds for incremental reads too and cannot admit a block another gate
    /// rejected.
    pub completion_gate_inputs: Option<Arc<CompletionGateInputs>>,
}

// Manual Debug — RowFilterBuilder is a closure (Arc<dyn Fn ...>), not Debug.
// We elide it the same way `ParquetReadOptions` does in `storage::mod`.
impl std::fmt::Debug for ReaderContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReaderContext")
            .field("table_path", &self.table_path)
            .field("latest_commit_time", &self.latest_commit_time)
            .field("base_file_format", &self.base_file_format)
            .field("has_log_files", &self.has_log_files)
            .field("has_bootstrap_base_file", &self.has_bootstrap_base_file)
            .field("needs_bootstrap_merge", &self.needs_bootstrap_merge)
            .field(
                "should_merge_use_record_position",
                &self.should_merge_use_record_position,
            )
            .field(
                "enable_logical_timestamp_field_repair",
                &self.enable_logical_timestamp_field_repair,
            )
            .field("iterator_mode", &self.iterator_mode)
            .field("merge_mode", &self.merge_mode.as_ref())
            .field("merge_strategy_id", &self.merge_strategy_id)
            .field("instant_range", &self.instant_range)
            .field("record_context", &self.record_context)
            .field("schema_handler", &self.schema_handler)
            .field("table_config", &self.table_config)
            .field("hoodie_reader_config", &self.hoodie_reader_config)
            .field(
                "row_filter_builder",
                &self.row_filter_builder.as_ref().map(|_| "<closure>"),
            )
            .field(
                "row_group_selector",
                &self.row_group_selector.as_ref().map(|_| "<closure>"),
            )
            .field(
                "page_selector",
                &self.page_selector.as_ref().map(|_| "<closure>"),
            )
            .field("mor_pk_safe", &self.mor_pk_safe)
            .field("repair_risk_columns", &self.repair_risk_columns)
            .field("completion_gate_inputs", &self.completion_gate_inputs)
            .finish()
    }
}

impl ReaderContext {
    // Value-dependent merge rules must see the original Variant, including its nullness.
    pub(crate) fn can_project_variant(&self, column: &str) -> bool {
        let uses_column = |name: &str| {
            name.eq_ignore_ascii_case(column)
                || name
                    .split_once('.')
                    .is_some_and(|(root, _)| root.eq_ignore_ascii_case(column))
        };
        self.merge_mode.uses_builtin_ordering()
            && self.partial_update_rules() == (None, false)
            && !self
                .record_key_fields()
                .iter()
                .chain(self.ordering_field_names())
                .any(|name| uses_column(name))
            && super::delete_context::DeleteContext::get_custom_delete_marker(&self.table_config)
                .is_ok_and(|marker| marker.is_none_or(|(name, _)| !uses_column(&name)))
    }

    /// Get the record context for record-level operations.
    ///
    /// Mirrors Java's `HoodieReaderContext.getRecordContext()`.
    ///
    /// In Java, `RecordContext<T>` is a persistent field on the reader context,
    /// shared across all consumers. In Rust, it is stored as a field and
    /// returned by reference.
    pub fn get_record_context(&self) -> &RecordContext {
        &self.record_context
    }

    /// Convenience accessor — mirrors Java's
    /// `readerContext.getRecordContext().recordKeyField`.
    pub fn record_key_field(&self) -> &str {
        &self.record_context.record_key_field
    }

    /// Return ALL record key field names for schema computation.
    ///
    /// Mirrors Java's `getMandatoryFieldsForMerging()` (lines 250-258):
    /// ```java
    /// if (cfg.populateMetaFields()) {
    ///     requiredFields.add(HoodieRecord.RECORD_KEY_METADATA_FIELD);
    /// } else {
    ///     requiredFields.addAll(Arrays.asList(cfg.getRecordKeyFields().get()));
    /// }
    /// ```
    ///
    /// When `populateMetaFields` is true, returns `["_hoodie_record_key"]`.
    /// When false (virtual keys), returns ALL configured record key fields
    /// (supports composite keys like `["pk1", "pk2"]`).
    ///
    /// This differs from `record_key_field()` which returns only the first
    /// field (used for per-record key extraction in the buffer).
    pub fn record_key_fields(&self) -> Vec<String> {
        Self::record_key_fields_from(&self.table_config)
    }

    /// Static version of [`Self::record_key_fields`]. Used at FFI entry when
    /// a `ReaderContext` doesn't yet exist (we need PK fields to decide
    /// `mor_pk_safe` before constructing the context).
    pub fn record_key_fields_from(table_config: &HashMap<String, String>) -> Vec<String> {
        // Delegate to the canonical parse on RecordContext so the two types can never
        // disagree on the key-field list.
        RecordContext::record_key_fields_from(table_config)
    }

    /// Convenience accessor — mirrors Java's ordering field names used by
    /// the merge pipeline.
    pub fn ordering_field_names(&self) -> &[String] {
        &self.record_context.ordering_field_names
    }

    pub(crate) fn skips_merge(&self) -> bool {
        skips_merge(
            self.hoodie_reader_config
                .get(CONFIG_MERGE_TYPE)
                .map(String::as_str),
        )
    }

    /// Get the timeline timezone from table config, with the config's default when unset.
    pub fn timezone(&self) -> String {
        self.table_config
            .get(HudiTableConfig::TimelineTimezone.as_ref())
            .cloned()
            .unwrap_or_else(|| {
                crate::config::table::TimelineTimezoneValue::default()
                    .as_ref()
                    .to_string()
            })
    }

    /// Rebuild the stored `record_context` from the current `table_config`
    /// and the given `partition_path`.
    ///
    /// Use this after mutating `table_config` to keep `record_context` in sync.
    pub fn rebuild_record_context(&mut self, partition_path: String) {
        self.record_context = RecordContext::new(&self.table_config, partition_path);
    }

    /// Create an empty reader context, for callers that fill the fields in
    /// themselves and for tests.
    /// Builds a context field-by-field for the test harness and for tests.
    #[cfg(test)]
    pub fn empty() -> Self {
        Self {
            table_path: String::new(),
            latest_commit_time: String::new(),
            base_file_format: String::new(),
            has_log_files: false,
            has_bootstrap_base_file: false,
            needs_bootstrap_merge: false,
            should_merge_use_record_position: false,
            enable_logical_timestamp_field_repair: false,
            iterator_mode: String::new(),
            merge_mode: MergeMode::CommitTimeOrdering,
            merge_strategy_id: String::new(),
            instant_range: None,
            log_instant_range: None,
            record_context: RecordContext::default(),
            schema_handler: FileGroupReaderSchemaHandler::new(),
            table_config: HashMap::new(),
            hoodie_reader_config: HashMap::new(),
            row_filter_builder: None,
            row_group_selector: None,
            page_selector: None,
            key_predicate: None,
            mor_pk_safe: false,
            repair_risk_columns: Vec::new(),
            completion_gate_inputs: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_key_fields_from_default_meta_field_mode() {
        // Default (populate.meta.fields absent → true): record_key_fields()
        // returns the meta-field name regardless of recordkey.fields setting.
        let mut tc = HashMap::new();
        tc.insert(
            "hoodie.table.recordkey.fields".to_string(),
            "id".to_string(),
        );
        let fields = ReaderContext::record_key_fields_from(&tc);
        assert_eq!(fields, vec!["_hoodie_record_key".to_string()]);
    }

    #[test]
    fn record_key_fields_from_virtual_key_mode_single() {
        let mut tc = HashMap::new();
        tc.insert(
            "hoodie.populate.meta.fields".to_string(),
            "false".to_string(),
        );
        tc.insert(
            "hoodie.table.recordkey.fields".to_string(),
            "id".to_string(),
        );
        let fields = ReaderContext::record_key_fields_from(&tc);
        assert_eq!(fields, vec!["id".to_string()]);
    }

    #[test]
    fn record_key_fields_from_virtual_key_mode_composite() {
        // Composite PK — comma-separated, with optional whitespace.
        let mut tc = HashMap::new();
        tc.insert(
            "hoodie.populate.meta.fields".to_string(),
            "false".to_string(),
        );
        tc.insert(
            "hoodie.table.recordkey.fields".to_string(),
            "id, ts".to_string(),
        );
        let fields = ReaderContext::record_key_fields_from(&tc);
        assert_eq!(fields, vec!["id".to_string(), "ts".to_string()]);
    }
}

/// How the reader picks a winner among versions of the same record key.
///
/// The resolver parses the table's config into this type, and
/// [`ReaderContext::merge_mode`] carries it to the buffers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MergeMode {
    /// Latest commit wins.
    ///
    /// Selected by a table stating `COMMIT_TIME_ORDERING`, and inferred for a
    /// pre-v8 table that names `OverwriteWithLatestAvroPayload` or names nothing
    /// and has no ordering field — see `resolver::resolve_merge_mode`.
    CommitTimeOrdering,
    /// Highest ordering-field value wins.
    EventTimeOrdering,
    /// The table's payload class decides, and this crate implements a merger for
    /// it. A CUSTOM table whose payload has no merger here never reaches this
    /// variant; the resolver refuses it instead.
    Custom,
}

impl MergeMode {
    pub(crate) fn is_commit_time_ordering(&self) -> bool {
        match self {
            Self::CommitTimeOrdering => true,
            Self::EventTimeOrdering | Self::Custom => false,
        }
    }
    pub(crate) fn is_event_time_ordering(self) -> bool {
        match self {
            Self::EventTimeOrdering => true,
            Self::CommitTimeOrdering | Self::Custom => false,
        }
    }
    pub(crate) fn uses_builtin_ordering(&self) -> bool {
        match self {
            Self::CommitTimeOrdering | Self::EventTimeOrdering => true,
            Self::Custom => false,
        }
    }
}

impl AsRef<str> for MergeMode {
    fn as_ref(&self) -> &str {
        match self {
            MergeMode::CommitTimeOrdering => "COMMIT_TIME_ORDERING",
            MergeMode::EventTimeOrdering => "EVENT_TIME_ORDERING",
            MergeMode::Custom => "CUSTOM",
        }
    }
}
