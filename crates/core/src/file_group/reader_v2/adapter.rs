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

//! Calls the merge-on-read reader with the arguments the existing reader takes.
//!
//! The two readers want different things. The existing one is handed a base
//! path, some log paths and a [`ReadOptions`] per call, and works out the rest.
//! The merge-on-read reader wants a context, an input split, reader parameters
//! and its schemas up front, and reads one slice per instance. This turns the
//! first into the second.
//!
//! Filters and projection are deliberately *not* handled here. The caller
//! applies them to whatever comes back, through the same code the existing
//! reader's result goes through, so the two cannot drift on what a filter means.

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

/// Read one file slice through the merge-on-read reader.
///
/// `partition_path` is the partition the slice lives in, which the reader needs
/// to resolve partition-valued fields. `data_schema` is the table's schema; the
/// merge-on-read reader requires it up front rather than deriving it from the
/// data as the existing reader does.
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
    parameters: ReaderParameters,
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
        parameters,
    )?;

    reader.read().await
}

/// Read one file slice through the merge-on-read reader, a batch at a time.
///
/// Same merge as [`read_file_slice`], but the base file is decoded one row group
/// at a time instead of whole, so peak memory tracks a row group rather than the
/// file. Arguments carry the same meaning.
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
    // A slice with no base file reports an empty path; the engine keys its
    // log-only handling on `None`, not on an empty string, and an empty path
    // names no format either.
    let base_file_path = (!base_file_path.is_empty()).then_some(base_file_path);
    let mut context = resolve_reader_context(&hudi_configs, has_log_files, base_file_path)?;
    // The scan's committed/inflight gate. Supplied by a caller holding the
    // timeline; `None` leaves the gate a no-op, which is what a caller reading
    // from paths alone (the cxx bridge) can offer.
    context.completion_gate_inputs = completion_gate_inputs;
    if parameters.whole_base_file {
        // The scan still skips log blocks after the end, by `latest_commit_time`.
        context.instant_range = None;
    }
    if let Some(pushdown) = pushdown {
        // `repair_risk_columns` stays empty: the pushdown refuses any file that
        // stores a filter column in a type other than the table's, which covers
        // every file the logical timestamp repair would reinterpret.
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

    // Changelog reads opt into delete emission. All other reads retain the
    // existing snapshot behavior. The engine uses key-based merge when emitting
    // deletes so it can reconstruct the original primary-key fields.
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

/// The instant a base file was written at, taken from its name
/// (`<fileId>_<writeToken>_<commit>.<ext>`).
///
/// Position-based merge needs it: a log block's positions are only meaningful
/// against the base file they were computed over, and the block names that file
/// by its instant. Without it the reader merges by key instead, so an
/// unparseable name costs correctness nothing — it just declines the faster
/// path rather than trusting positions it cannot check.
pub(crate) fn base_file_commit_time(base_file_path: &str) -> Option<String> {
    let file_name = base_file_path.rsplit('/').next().unwrap_or(base_file_path);
    file_name
        .parse::<crate::file_group::base_file::BaseFile>()
        .ok()
        .map(|base_file| base_file.commit_time)
}

/// Pin the read to the end of the timeline when the caller did not bound it.
///
/// [`resolve_reader_context`] requires an end timestamp, because a caller that
/// means to read a point in time and forgets to say so should not silently get
/// the present. The existing reader has no such requirement: it passes the
/// bound through as an `Option` and an absent one means unbounded.
///
/// This adapter has to reproduce the existing reader's semantics, not the
/// resolver's preference, so an absent bound becomes an explicit far-future
/// one. Every real instant sorts before [`MAX_INSTANT_TIME`], making the two
/// equivalent.
fn with_unbounded_end_timestamp(hudi_configs: Arc<HudiConfigs>) -> Arc<HudiConfigs> {
    let key = HudiReadConfig::EndTimestamp.as_ref();
    let mut options = hudi_configs.as_options();
    if options.contains_key(key) {
        return hudi_configs;
    }
    options.insert(key.to_string(), MAX_INSTANT_TIME.to_string());
    Arc::new(HudiConfigs::new(options))
}

/// Whether the merge-on-read reader can serve this read.
///
/// Returning a reason rather than a bool so the caller can say why it refused —
/// silently falling back would hide that the engine the caller asked for was
/// not the one that ran.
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

    /// A metadata table is refused rather than attempted. Not for want of
    /// HFile support: its record key, merge rule and partition come from its
    /// own configuration, so letting this path try would fail somewhere deeper
    /// and less clearly.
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

    /// Position-based merge only engages when the base file's instant is known,
    /// and the only place it is written down for a slice read by path is the
    /// file name. Passing `None` here — as this adapter used to — makes every
    /// read fall back to key-based merge no matter what was configured.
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
