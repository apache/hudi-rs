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

//! The settings the whole file group reader stack shares, after Java's `HoodieReaderContext`.

use super::record_context::RecordContext;
use super::schema_handler::FileGroupReaderSchemaHandler;
use crate::config::table::HudiTableConfig;
use crate::storage::{PageSelector, RowFilterBuilder, RowGroupSelector};
use crate::timeline::selector::InstantRange;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Timeline instants that tell committed log blocks from uncommitted ones, for tables below
/// version 8. Built once from the timeline and borrowed by each scan.
#[derive(Debug, Clone, Default)]
pub struct CompletionGateInputs {
    /// Active completed-commit instant times (Java `filterCompletedInstants()`).
    pub completed_instants: HashSet<String>,
    /// Active inflight and requested instant times (Java `filterInflights()`).
    pub inflight_instants: HashSet<String>,
    /// First active instant; any earlier one is archived, hence committed. `None` turns this off.
    pub archived_boundary: Option<String>,
}

/// Config key for how base and log records are combined; `skip_merge` reads them unmerged.
pub const CONFIG_MERGE_TYPE: &str = "hoodie.datasource.merge.type";

pub(crate) fn skips_merge(merge_type: Option<&str>) -> bool {
    merge_type.is_some_and(|value| value.eq_ignore_ascii_case("skip_merge"))
}

/// Reader settings shared by the whole file group read. Mirrors Java's `HoodieReaderContext`.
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
    pub merge_mode: String,
    pub merge_strategy_id: String,
    pub instant_range: Option<InstantRange>,
    /// Exact selection for log blocks. Base files keep their separate bounds
    /// because a compacted file can contain records from earlier instants.
    pub log_instant_range: Option<InstantRange>,
    /// Extracts record keys and ordering values; rebuild it after changing `table_config`.
    pub record_context: RecordContext,
    /// The table, data, requested and required schemas of the read.
    pub schema_handler: FileGroupReaderSchemaHandler,
    pub table_config: HashMap<String, String>,
    /// Per-read overrides. A key looked up here must be `hoodie.read.*` or be listed in the
    /// resolver's `READER_CONFIG_KEYS`, or it reads as unset.
    pub hoodie_reader_config: HashMap<String, String>,
    /// Builds the parquet row filter for base files and parquet log blocks; `None` when nothing is
    /// pushed. The caller still filters the merged rows.
    pub row_filter_builder: Option<RowFilterBuilder>,
    /// Prunes base row groups by footer statistics; gated like [`Self::row_filter_builder`].
    pub row_group_selector: Option<RowGroupSelector>,
    /// Prunes pages by the page index; used only beside [`Self::row_group_selector`].
    pub page_selector: Option<PageSelector>,
    /// Record keys or key prefixes to read. Only a format that can seek by key uses it; the others
    /// return every row.
    pub key_predicate: Option<crate::file_group::base_file::reader::KeyPredicate>,
    /// Whether [`Self::row_filter_builder`] reads only record key columns, which a merge cannot
    /// change, so that it may be pushed into a read that merges.
    pub mor_pk_safe: bool,
    /// Predicate columns the table declares as tz-aware millis, which a file may label as micros.
    /// Empty turns the per-file check off: set it for any filter that does not check file types.
    pub repair_risk_columns: Vec<String>,
    /// Inputs that exclude uncommitted log blocks, for tables below version 8. `None` turns the
    /// gate off: from version 8 on, or when the caller has no timeline.
    pub completion_gate_inputs: Option<Arc<CompletionGateInputs>>,
}

// Manual Debug: the closures have none, so each prints as a placeholder.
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
            .field("merge_mode", &self.merge_mode)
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
        matches!(
            self.merge_mode.as_str(),
            "COMMIT_TIME_ORDERING" | "EVENT_TIME_ORDERING"
        ) && self.partial_update_rules() == (None, false)
            && !self
                .record_key_fields()
                .iter()
                .chain(self.ordering_field_names())
                .any(|name| uses_column(name))
            && super::delete_context::DeleteContext::get_custom_delete_marker(&self.table_config)
                .is_ok_and(|marker| marker.is_none_or(|(name, _)| !uses_column(&name)))
    }

    /// The record context, as Java's `HoodieReaderContext#getRecordContext`.
    pub fn get_record_context(&self) -> &RecordContext {
        &self.record_context
    }

    /// Convenience accessor — mirrors Java's
    /// `readerContext.getRecordContext().recordKeyField`.
    pub fn record_key_field(&self) -> &str {
        &self.record_context.record_key_field
    }

    /// All record key fields a merge reads: `_hoodie_record_key`, or every configured key field
    /// when meta fields are off.
    pub fn record_key_fields(&self) -> Vec<String> {
        Self::record_key_fields_from(&self.table_config)
    }

    /// [`Self::record_key_fields`] from a table config, for a caller without a context.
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

    /// Rebuild `record_context` after a change to `table_config` or the partition.
    pub fn rebuild_record_context(&mut self, partition_path: String) {
        self.record_context = RecordContext::new(&self.table_config, partition_path);
    }

    /// An empty context that tests fill in.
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
            merge_mode: String::new(),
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

/// How the reader picks a winner among versions of one record key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MergeMode {
    /// Latest commit wins.
    CommitTimeOrdering,
    /// Highest ordering-field value wins.
    EventTimeOrdering,
    /// The table's payload class decides, through a merger this crate implements.
    Custom,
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
