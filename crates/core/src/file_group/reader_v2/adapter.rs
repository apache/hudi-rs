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

//! Calls the version 2 file group reader with the arguments that `FileGroupReader` has.
//! The caller still applies its filters and projection to the result.

use crate::Result;
use crate::config::HudiConfigs;
use crate::config::read::HudiReadConfig;
use crate::error::CoreError;
use crate::expr::variant::VariantProjection;
use crate::file_group::pushdown::FilterPushdown;
use crate::file_group::reader_v2::MAX_INSTANT_TIME;
use crate::file_group::reader_v2::engine::HoodieFileGroupReader;
use crate::file_group::reader_v2::input_split::InputSplit;
use crate::file_group::reader_v2::reader_context::CompletionGateInputs;
use crate::file_group::reader_v2::reader_parameters::ReaderParameters;
use crate::file_group::reader_v2::resolver::resolve_reader_context;
use crate::storage::Storage;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use std::sync::Arc;

/// Read one file slice into one batch. `partition_path` is the slice's partition, and
/// `data_schema` is the table's schema, which this reader needs up front.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_file_slice(
    hudi_configs: Arc<HudiConfigs>,
    storage: Arc<Storage>,
    base_file_path: &str,
    base_file_size: Option<u64>,
    log_file_paths: Vec<String>,
    partition_path: String,
    pushdown: Option<FilterPushdown>,
    data_schema: Option<SchemaRef>,
    requested_schema: Option<SchemaRef>,
    completion_gate_inputs: Option<Arc<CompletionGateInputs>>,
) -> Result<RecordBatch> {
    let mut reader = build_reader(
        hudi_configs,
        storage,
        base_file_path,
        base_file_size,
        log_file_paths,
        partition_path,
        pushdown,
        data_schema,
        requested_schema,
        completion_gate_inputs,
        None,
        ReaderParameters::default(),
    )?;

    reader.read().await
}

/// As [`read_file_slice`], but returns the merged output as a stream of batches, and whether the
/// Variant projection runs before the merge.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_file_slice_stream(
    hudi_configs: Arc<HudiConfigs>,
    storage: Arc<Storage>,
    base_file_path: &str,
    base_file_size: Option<u64>,
    log_file_paths: Vec<String>,
    partition_path: String,
    pushdown: Option<FilterPushdown>,
    data_schema: Option<SchemaRef>,
    requested_schema: Option<SchemaRef>,
    completion_gate_inputs: Option<Arc<CompletionGateInputs>>,
    scalar: Option<Arc<VariantProjection>>,
    parameters: ReaderParameters,
) -> Result<(
    futures::stream::BoxStream<'static, Result<RecordBatch>>,
    bool,
)> {
    let mut reader = build_reader(
        hudi_configs,
        storage,
        base_file_path,
        base_file_size,
        log_file_paths,
        partition_path,
        pushdown,
        data_schema,
        requested_schema,
        completion_gate_inputs,
        scalar,
        parameters,
    )?;

    let projected = reader.projects_variant_before_merge();
    Ok((reader.open_stream().await?, projected))
}

/// Assemble the reader both entry points use, so the eager and streaming reads
/// cannot resolve their context, split or parameters differently.
#[allow(clippy::too_many_arguments)]
fn build_reader(
    hudi_configs: Arc<HudiConfigs>,
    storage: Arc<Storage>,
    base_file_path: &str,
    base_file_size: Option<u64>,
    log_file_paths: Vec<String>,
    partition_path: String,
    pushdown: Option<FilterPushdown>,
    data_schema: Option<SchemaRef>,
    requested_schema: Option<SchemaRef>,
    completion_gate_inputs: Option<Arc<CompletionGateInputs>>,
    scalar: Option<Arc<VariantProjection>>,
    mut parameters: ReaderParameters,
) -> Result<HoodieFileGroupReader> {
    let has_log_files = !log_file_paths.is_empty();
    let hudi_configs = with_unbounded_end_timestamp(hudi_configs);
    // An empty path means no base file. The engine tells a log-only slice by `None`.
    let base_file_path = (!base_file_path.is_empty()).then_some(base_file_path);
    let mut context = resolve_reader_context(&hudi_configs, has_log_files, base_file_path)?;
    // `None` for a caller without a timeline, which leaves the gate a no-op.
    context.completion_gate_inputs = completion_gate_inputs;
    if let Some(pushdown) = pushdown {
        // `repair_risk_columns` stays empty: the pushdown refuses a file that stores a filter
        // column in another type, which covers every file the timestamp repair would change.
        context.row_filter_builder = Some(pushdown.row_filter);
        context.row_group_selector = Some(pushdown.row_groups);
        context.page_selector = pushdown.pages;
        // A merge by row position pairs log records with base rows one to one,
        // so nothing may drop records from either side before it.
        context.mor_pk_safe = pushdown.mor_pk_safe && !context.should_merge_use_record_position;
    }
    context.rebuild_record_context(partition_path.clone());

    let base_file_commit_time = base_file_path.and_then(base_file_commit_time);
    let base_file_path = base_file_path.map(str::to_string);

    let input_split = InputSplit::new(
        base_file_path,
        base_file_commit_time,
        log_file_paths,
        partition_path,
    )
    .with_base_file_size(base_file_size);

    // The loader still merges by key when `parameters` asks for deletes to be emitted.
    parameters.use_record_position = context.should_merge_use_record_position;

    context.schema_handler.variant_projection = scalar.filter(|projection| {
        !context.skips_merge() && context.can_project_variant(&projection.column)
    });

    HoodieFileGroupReader::new(
        Arc::new(context),
        storage,
        input_split,
        parameters,
        data_schema,
        requested_schema,
    )
}

/// The instant a base file was written at, from its name, or `None` when that does not parse.
/// Position-based merge needs it, and a read without it merges by key.
fn base_file_commit_time(base_file_path: &str) -> Option<String> {
    let file_name = base_file_path.rsplit('/').next().unwrap_or(base_file_path);
    file_name
        .parse::<crate::file_group::base_file::BaseFile>()
        .ok()
        .map(|base_file| base_file.commit_time)
}

/// Set a far-future end timestamp when the caller gave none, because
/// [`resolve_reader_context`] requires one and here no bound means unbounded.
fn with_unbounded_end_timestamp(hudi_configs: Arc<HudiConfigs>) -> Arc<HudiConfigs> {
    let key = HudiReadConfig::EndTimestamp.as_ref();
    let mut options = hudi_configs.as_options();
    if options.contains_key(key) {
        return hudi_configs;
    }
    options.insert(key.to_string(), MAX_INSTANT_TIME.to_string());
    Arc::new(HudiConfigs::new(options))
}

/// Why this reader cannot serve the read, or `None` when it can.
/// The caller returns the reason as an error, so no other engine takes over silently.
pub(crate) fn refuse_reason(
    is_metadata_table: bool,
    data_schema: Option<&SchemaRef>,
) -> Option<CoreError> {
    if is_metadata_table {
        return Some(CoreError::Unsupported(
            "A metadata table is read through its own reader, not this one. Not for want of \
             HFile support -- the engine reads HFile base files and log blocks on an ordinary \
             table -- but because the metadata table's record key, merge rule and partition \
             come from its own configuration rather than the table's."
                .to_string(),
        ));
    }
    if data_schema.is_none() {
        return Some(CoreError::Unsupported(
            "The merge-on-read reader needs the table schema up front, and none was resolved \
             for this read."
                .to_string(),
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::table::HudiTableConfig;

    fn schema() -> SchemaRef {
        Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            true,
        )]))
    }

    /// The metadata table's record key, merge rule and partition come from its own config.
    #[test]
    fn refuses_a_metadata_table() {
        let reason = refuse_reason(true, Some(&schema())).expect("should refuse");
        assert!(
            reason.to_string().contains("metadata table"),
            "reason should name the metadata table, got: {reason}"
        );
    }

    /// The existing reader derives its schema from the data it reads; this one
    /// cannot, so a read with no schema is refused rather than guessed at.
    #[test]
    fn refuses_when_no_schema_was_resolved() {
        let reason = refuse_reason(false, None).expect("should refuse");
        assert!(
            reason.to_string().contains("schema"),
            "reason should name the missing schema, got: {reason}"
        );
    }

    #[test]
    fn accepts_a_regular_table_with_a_schema() {
        assert!(refuse_reason(false, Some(&schema())).is_none());
    }

    /// Position-based merge runs only when this instant is known.
    #[test]
    fn reads_the_base_file_instant_out_of_its_name() {
        assert_eq!(
            base_file_commit_time(
                "city=sf/fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet"
            )
            .as_deref(),
            Some("20260408053032350")
        );
    }

    /// A name this crate cannot parse costs correctness nothing — the read
    /// merges by key instead — so it must not fail the read.
    #[test]
    fn declines_an_unparseable_base_file_name() {
        assert_eq!(
            base_file_commit_time("city=sf/not-a-hudi-name.parquet"),
            None
        );
    }

    /// The reader context comes from table configs, so a slice with no log
    /// files still resolves — the engine reduces to a base-file read.
    #[test]
    fn resolves_a_context_for_a_base_only_slice() {
        let configs = HudiConfigs::new([
            (HudiTableConfig::BasePath.as_ref(), "file:///tmp/t"),
            ("hoodie.read.end.timestamp", "20240101000000000"),
            (HudiTableConfig::OrderingFields.as_ref(), "ts"),
        ]);
        let context = resolve_reader_context(&configs, false, /* base */ None).unwrap();
        assert!(!context.has_log_files);
    }
}
