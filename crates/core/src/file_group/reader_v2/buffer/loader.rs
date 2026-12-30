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

//! Picks the record buffer for a file slice and fills it by scanning the slice's log files.
//! Mirrors Java's `DefaultFileGroupRecordBufferLoader` and `LogScanningRecordBufferLoader`.

use crate::Result;
use crate::config::HudiConfigs;
use crate::file_group::log_file::BlockType;
use crate::file_group::log_file::content::Decoder;
use crate::file_group::reader_v2::buffer::HoodieFileGroupRecordBuffer;
use crate::file_group::reader_v2::buffer::key_based::KeyBasedFileGroupRecordBuffer;
use crate::file_group::reader_v2::buffer::position_based::PositionBasedFileGroupRecordBuffer;
use crate::file_group::reader_v2::input_split::InputSplit;
use crate::file_group::reader_v2::log_record_reader::{
    CompletionGate, decode_log_blocks, select_log_blocks, walk_log_headers,
};
use crate::file_group::reader_v2::merged_log_record_reader::HoodieMergedLogRecordReader;
use crate::file_group::reader_v2::metadata_merger::resolve_custom_merger;
use crate::file_group::reader_v2::read_stats::HoodieReadStats;
use crate::file_group::reader_v2::reader_context::ReaderContext;
use crate::file_group::reader_v2::reader_parameters::ReaderParameters;
use crate::storage::Storage;
use arrow_array::RecordBatch;
use futures::{StreamExt, TryStreamExt, stream::BoxStream};
use std::sync::Arc;

/// A filled record buffer, and the instants of the log blocks that went into it.
pub struct RecordBufferLoadResult {
    pub record_buffer: Box<dyn HoodieFileGroupRecordBuffer>,
    pub valid_block_instants: Vec<String>,
}

/// Loads a record buffer. Mirrors Java's `FileGroupRecordBufferLoader`.
pub trait FileGroupRecordBufferLoader: Send + Sync + std::fmt::Debug {
    /// Creates the record buffer for `input_split` and fills it from the split's log files.
    fn get_record_buffer(
        &self,
        reader_context: Arc<ReaderContext>,
        storage: Arc<Storage>,
        input_split: &InputSplit,
        reader_parameters: &ReaderParameters,
        read_stats: &mut HoodieReadStats,
    ) -> impl std::future::Future<Output = Result<RecordBufferLoadResult>> + Send;
}

/// The default loader. Mirrors Java's `DefaultFileGroupRecordBufferLoader`.
#[derive(Debug)]
pub struct DefaultFileGroupRecordBufferLoader;

impl DefaultFileGroupRecordBufferLoader {
    pub fn new() -> Self {
        Self
    }

    /// Streams the log rows of a skip-merge read, oldest block first, one block at a time.
    /// Delete blocks hold no rows, so they are skipped.
    pub(crate) async fn load_unmerged_logs(
        context: &ReaderContext,
        storage: Arc<Storage>,
        paths: Vec<String>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let configs = Arc::new(HudiConfigs::new(context.table_config.clone()));
        let blocks = walk_log_headers(configs.clone(), storage, paths)
            .await?
            .into_iter()
            .flatten()
            .collect();
        let gate = context
            .completion_gate_inputs
            .as_deref()
            .map(CompletionGate::new);
        let latest = if context.latest_commit_time.is_empty() {
            crate::file_group::reader_v2::MAX_INSTANT_TIME
        } else {
            &context.latest_commit_time
        };
        let range = context
            .log_instant_range
            .clone()
            .or_else(|| context.instant_range.clone());
        let (_, scan) =
            select_log_blocks(blocks, latest, &range, &context.timezone(), gate.as_ref())?;
        let blocks = scan
            .current_instant_log_blocks
            .into_iter()
            .rev()
            .filter(|block| block.is_data_block() && block.block_type != BlockType::CdcData);
        let decoder = Decoder::new(configs)
            .with_hfile_as_records(true)
            .with_key_predicate(context.key_predicate.clone())
            .with_reader_schema(context.schema_handler.reader_schema_json.clone());
        Ok(decode_log_blocks(decoder, blocks)
            .map_ok(|(_, batch)| batch)
            .boxed())
    }
}

impl Default for DefaultFileGroupRecordBufferLoader {
    fn default() -> Self {
        Self::new()
    }
}

impl FileGroupRecordBufferLoader for DefaultFileGroupRecordBufferLoader {
    /// Refuses an unsupported merge mode, picks the buffer, then scans the logs into it.
    async fn get_record_buffer(
        &self,
        reader_context: Arc<ReaderContext>,
        storage: Arc<Storage>,
        input_split: &InputSplit,
        reader_parameters: &ReaderParameters,
        read_stats: &mut HoodieReadStats,
    ) -> Result<RecordBufferLoadResult> {
        // Upper case, so that the gate below and the merger factory see one spelling.
        let merge_mode = if reader_context.merge_mode.is_empty() {
            "COMMIT_TIME_ORDERING".to_string()
        } else {
            reader_context.merge_mode.to_uppercase()
        };

        // An unsupported mode is refused, because another merge rule would return wrong rows.
        match merge_mode.as_str() {
            "COMMIT_TIME_ORDERING" | "EVENT_TIME_ORDERING" => {}
            "CUSTOM" if resolve_custom_merger(&reader_context.table_config).is_some() => {}
            unsupported => {
                return Err(crate::error::CoreError::ReadFileSliceError(format!(
                    "Unsupported merge mode: '{unsupported}'. Only COMMIT_TIME_ORDERING, \
                     EVENT_TIME_ORDERING, and CUSTOM with a supported payload class are \
                     supported (MOR scan path)."
                )));
            }
        }

        log::debug!(
            "[DefaultFileGroupRecordBufferLoader] getRecordBuffer: merge_mode={merge_mode} \
             record_key_field={} ordering_fields={:?} \
             log_files={} latest_commit_time={}",
            reader_context.record_key_field(),
            reader_context.ordering_field_names(),
            input_split.log_file_paths.len(),
            reader_context.latest_commit_time,
        );

        // STEP: Instantiate buffer (strategy selection)
        // Mirrors Java's DefaultFileGroupRecordBufferLoader.getRecordBuffer().
        let record_buffer: Box<dyn HoodieFileGroupRecordBuffer> = if reader_parameters.sort_output {
            return Err(crate::error::CoreError::Unsupported(
                "SortedKeyBasedFileGroupRecordBuffer (sort_output mode) is not yet implemented"
                    .to_string(),
            ));
        } else if reader_parameters.use_record_position
            && !reader_parameters.emit_delete
            && input_split.base_file_path.is_some()
            && input_split.base_file_commit_time.is_some()
            && base_file_is_parquet(&reader_context.base_file_format)
        {
            // Must match `HoodieFileGroupReader::use_record_position`, which attaches the
            // row-index column that this buffer reads.
            let base_file_instant_time =
                input_split.base_file_commit_time.clone().ok_or_else(|| {
                    crate::error::CoreError::ReadFileSliceError(
                        "internal: position-merge branch entered without a base-file commit time"
                            .to_string(),
                    )
                })?;
            Box::new(PositionBasedFileGroupRecordBuffer::new(
                reader_context.clone(),
                merge_mode,
                reader_parameters.emit_delete,
                base_file_instant_time,
            )?)
        } else {
            Box::new(KeyBasedFileGroupRecordBuffer::new_for_read(
                reader_context.clone(),
                merge_mode,
                reader_parameters.emit_delete,
                reader_parameters.changelog_projection.as_deref(),
            )?)
        };

        // STEP: scanLogFiles — build and run HoodieMergedLogRecordReader
        let (mut populated_buffer, valid_block_instants, stats) = scan_log_files(
            reader_context,
            storage,
            input_split,
            record_buffer,
            reader_parameters,
        )
        .await?;

        // Releases source batches that only a few surviving records still pin.
        populated_buffer.compact_pinned_batches()?;

        // Populate read stats from scan stats
        read_stats.total_log_read_time_us = stats.total_time_taken_to_read_and_merge_blocks_us;
        read_stats.total_log_records = stats.total_log_records;
        read_stats.total_log_blocks = stats.total_log_blocks;
        read_stats.total_log_files_compacted = stats.total_log_files;
        read_stats.total_corrupt_log_blocks = stats.total_corrupt_blocks;
        read_stats.total_rollback_blocks = stats.total_rollbacks;
        // Stage timings (perf harness).
        read_stats.log_block_read_us = stats.log_block_read_us;
        read_stats.merge_insert_us = stats.merge_insert_us;
        read_stats.log_block_fetch_us = stats.log_block_fetch_us;
        read_stats.log_block_decode_us = stats.log_block_decode_us;
        read_stats.merge_upsert_us = stats.merge_upsert_us;
        read_stats.merge_map_peak_entries = stats.merge_map_peak_entries;
        // Spillable merge map.
        read_stats.merge_map_spilled = stats.merge_map_spilled;
        read_stats.merge_map_peak_in_memory_bytes = stats.merge_map_peak_in_memory_bytes;

        Ok(RecordBufferLoadResult {
            record_buffer: populated_buffer,
            valid_block_instants,
        })
    }
}

/// Scans the split's log files into `record_buffer`. Mirrors Java's
/// `LogScanningRecordBufferLoader.scanLogFiles`.
async fn scan_log_files(
    reader_context: Arc<ReaderContext>,
    storage: Arc<Storage>,
    input_split: &InputSplit,
    record_buffer: Box<dyn HoodieFileGroupRecordBuffer>,
    reader_parameters: &ReaderParameters,
) -> Result<(
    Box<dyn HoodieFileGroupRecordBuffer>,
    Vec<String>,
    crate::file_group::reader_v2::merged_log_record_reader::ScanStats,
)> {
    if !input_split.has_log_files() {
        let stats = crate::file_group::reader_v2::merged_log_record_reader::ScanStats::default();
        return Ok((record_buffer, Vec::new(), stats));
    }

    // Empty means no upper bound. Passed on as is, it would make every block a future block.
    let latest_instant_time = if reader_context.latest_commit_time.is_empty() {
        crate::file_group::reader_v2::MAX_INSTANT_TIME.to_string()
    } else {
        reader_context.latest_commit_time.clone()
    };
    // `None` leaves the completion gate off.
    let completion_gate_inputs = reader_context.completion_gate_inputs.clone();
    let reader = HoodieMergedLogRecordReader::new_builder()
        .with_reader_context(reader_context)
        .with_storage(storage)
        .with_log_files(input_split.log_file_paths.clone())
        .with_latest_instant_time(latest_instant_time)
        .with_record_buffer(record_buffer)
        .with_allow_inflight_instants(reader_parameters.allow_inflight_instants)
        .with_completion_gate_inputs(completion_gate_inputs)
        .with_force_full_scan(true)
        .build()
        .await?;

    // Decompose: get populated buffer + stats
    Ok(reader.into_parts())
}

/// Whether a base file of this format is parquet; an unset format counts as parquet.
/// `HoodieFileGroupReader::use_record_position` shares it, so the two gates agree.
pub(crate) fn base_file_is_parquet(base_file_format: &str) -> bool {
    base_file_format.is_empty() || base_file_format.eq_ignore_ascii_case("parquet")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HudiConfigs;
    use crate::error::CoreError;
    use crate::file_group::reader_v2::read_stats::HoodieReadStats;
    use crate::storage::util::parse_uri;

    /// A context and split that reach the strategy gate without needing storage:
    /// every branch asserted below returns before the log scan.
    fn context_with(merge_mode: &str) -> ReaderContext {
        let mut ctx = ReaderContext::empty();
        ctx.merge_mode = merge_mode.to_string();
        ctx
    }

    fn split() -> InputSplit {
        InputSplit::new(
            Some("f1-0_0-1-1_20240101120000000.parquet".to_string()),
            Some("20240101120000000".to_string()),
            vec![".f1-0_20240101130000000.log.1_0-1-1".to_string()],
            String::new(),
        )
    }

    fn storage() -> Arc<Storage> {
        Storage::new_with_base_url(parse_uri("file:///tmp").unwrap()).unwrap()
    }

    /// The loader's error, or a panic with `expected`. The success value has no `Debug`, so
    /// `expect_err` does not work here.
    async fn load_err(ctx: ReaderContext, params: ReaderParameters, expected: &str) -> CoreError {
        let mut stats = HoodieReadStats::default();
        match DefaultFileGroupRecordBufferLoader::new()
            .get_record_buffer(Arc::new(ctx), storage(), &split(), &params, &mut stats)
            .await
        {
            Ok(_) => panic!("{expected}"),
            Err(e) => e,
        }
    }

    /// Merging a `CUSTOM` table by an ordering rule would return wrong rows.
    #[tokio::test]
    async fn test_get_record_buffer_unsupported_merge_mode_is_refused_by_name() {
        let err = load_err(
            context_with("CUSTOM"),
            ReaderParameters::default(),
            "CUSTOM must be refused",
        )
        .await;
        assert!(
            matches!(&err, CoreError::ReadFileSliceError(m) if m.contains("CUSTOM")),
            "the error must name the mode it refused, got: {err}"
        );
    }

    /// The mode is matched case-insensitively, so a table spelling it in lower
    /// case is not mistaken for an unsupported one.
    #[tokio::test]
    async fn test_get_record_buffer_merge_mode_is_case_insensitive() {
        // Failing later, on the missing log file, shows that the gate accepted the mode.
        let err = load_err(
            context_with("event_time_ordering"),
            ReaderParameters::default(),
            "the fixture log file does not exist",
        )
        .await;
        assert!(
            !err.to_string().contains("Unsupported merge mode"),
            "a lower-case mode must pass the gate, got: {err}"
        );
    }

    /// An unset merge mode is commit-time ordering, matching what a table that
    /// declares nothing gets elsewhere; it must not be read as unsupported.
    #[tokio::test]
    async fn test_get_record_buffer_empty_merge_mode_defaults_to_commit_time() {
        let err = load_err(
            context_with(""),
            ReaderParameters::default(),
            "the fixture log file does not exist",
        )
        .await;
        assert!(
            !err.to_string().contains("Unsupported merge mode"),
            "an unset mode must default rather than be refused, got: {err}"
        );
    }

    /// Sorted output is not implemented, and the unsorted buffer would answer a
    /// different question.
    #[tokio::test]
    async fn test_get_record_buffer_sort_output_is_refused() {
        let params = ReaderParameters {
            sort_output: true,
            ..Default::default()
        };
        let err = load_err(
            context_with("COMMIT_TIME_ORDERING"),
            params,
            "sort_output must be refused",
        )
        .await;
        assert!(
            matches!(&err, CoreError::Unsupported(m) if m.contains("sort_output")),
            "got: {err}"
        );
    }

    /// `HoodieFileGroupReader::use_record_position` relies on the same predicate.
    #[test]
    fn test_base_file_is_parquet_accepts_unset_and_any_casing() {
        assert!(base_file_is_parquet(""));
        assert!(base_file_is_parquet("parquet"));
        assert!(base_file_is_parquet("PARQUET"));
        assert!(base_file_is_parquet("Parquet"));
        assert!(!base_file_is_parquet("lance"));
        assert!(!base_file_is_parquet("hfile"));
        assert!(!base_file_is_parquet("orc"));
    }
}
