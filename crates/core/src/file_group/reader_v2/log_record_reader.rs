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

//! The log scan: which log blocks of a file slice are read, and in which order they are merged.
//! Mirrors Java's `org.apache.hudi.common.table.log.BaseHoodieLogRecordReader`.

use crate::Result;
use crate::file_group::log_file::log_block::{BlockMetadataKey, BlockType, LogBlock};
use crate::file_group::log_file::reader::{LogFileReader, ResidentBudget};
use crate::file_group::reader_v2::buffer::HoodieFileGroupRecordBuffer;
use crate::file_group::reader_v2::profiling::{profile_add, profile_once};
use crate::file_group::reader_v2::reader_context::{CompletionGateInputs, ReaderContext};
use crate::storage::Storage;
use crate::timeline::selector::InstantRange;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};

/// Log files of one slice walked at once. Each walk holds at most one fetch window while it runs.
const LOG_FILE_WALK_CONCURRENCY: usize = 4;

/// [`LOG_FILE_WALK_CONCURRENCY`] for a slice of the metadata table's `files` partition, whose
/// logs are few and small.
const FILES_PARTITION_LOG_FILE_WALK_CONCURRENCY: usize = 16;

/// Output of Pass 1 (forward scan with 5 gates).
#[derive(Debug)]
pub struct Pass1Result {
    /// Instants in first-seen order (no duplicates).
    pub ordered_instants_list: Vec<String>,
    /// instant time → blocks for that instant (in file-read order).
    pub instant_to_blocks_map: HashMap<String, Vec<LogBlock>>,
    /// Stats
    pub total_log_blocks: u64,
    pub total_corrupt_blocks: u64,
    pub total_rollbacks: u64,
}

/// Borrowed view of [`CompletionGateInputs`] used inside a single scan pass.
pub struct CompletionGate<'a> {
    completed_instants: &'a HashSet<String>,
    inflight_instants: &'a HashSet<String>,
    archived_boundary: Option<&'a str>,
}

impl<'a> CompletionGate<'a> {
    /// Build a borrowing gate from owned inputs.
    pub fn new(inputs: &'a CompletionGateInputs) -> Self {
        Self {
            completed_instants: &inputs.completed_instants,
            inflight_instants: &inputs.inflight_instants,
            archived_boundary: inputs.archived_boundary.as_deref(),
        }
    }

    /// Whether a data or delete block at `instant_time` is committed and not inflight.
    /// An unpopulated gate admits every block, so that missing inputs drop no committed one.
    fn admits(&self, instant_time: &str) -> bool {
        if self.is_unpopulated() {
            return true;
        }
        let is_committed = self.completed_instants.contains(instant_time)
            || self
                .archived_boundary
                .is_some_and(|boundary| instant_time < boundary);
        is_committed && !self.inflight_instants.contains(instant_time)
    }

    /// True when the gate has neither a completed instant nor an archived boundary, so it cannot
    /// tell whether any instant is committed.
    fn is_unpopulated(&self) -> bool {
        self.completed_instants.is_empty() && self.archived_boundary.is_none()
    }
}

/// Run Pass 1: put the blocks of all log files, given in log order, through the 5 gates.
/// `completion_gate` is `None` from table version 8 on, and when the caller has no timeline.
pub fn forward_scan_pass1(
    all_blocks: Vec<LogBlock>,
    latest_instant_time: &str,
    instant_range: &Option<InstantRange>,
    timezone: &str,
    completion_gate: Option<&CompletionGate>,
) -> Result<Pass1Result> {
    let mut target_rollback_instants: HashSet<String> = HashSet::new();
    let mut instant_to_blocks_map: HashMap<String, Vec<LogBlock>> = HashMap::new();
    let mut ordered_instants_list: Vec<String> = Vec::new();
    let mut total_log_blocks: u64 = 0;
    let mut total_corrupt_blocks: u64 = 0;
    let mut total_rollbacks: u64 = 0;

    log::debug!(
        "[Pass1] forward_scan: {} total blocks, latest_instant_time={}, has_instant_range={}",
        all_blocks.len(),
        latest_instant_time,
        instant_range.is_some(),
    );

    // An unpopulated gate admits every block, so warn that its inputs were lost on the way here.
    if completion_gate.is_some_and(CompletionGate::is_unpopulated) {
        log::warn!(
            "[Pass1] completion gate supplied but unpopulated (empty completed set, no archived \
             boundary): Gate 3 admits all delta blocks. A readable table always has >= 1 \
             completed instant, so this indicates the gate inputs were dropped between the \
             timeline and this scan. latest_instant_time={latest_instant_time}"
        );
    }

    for block in all_blocks {
        total_log_blocks += 1;

        // Gate 1: Corrupt blocks → skip
        if block.block_type == BlockType::Corrupted {
            log::debug!("[Pass1] Gate1: corrupt block #{total_log_blocks} skipped");
            total_corrupt_blocks += 1;
            continue;
        }

        let instant_time = match block.instant_time() {
            Ok(t) => t.to_string(),
            Err(_) => {
                log::debug!("[Pass1] block #{total_log_blocks} has no instant time, skipping");
                continue;
            }
        };

        // Gate 2: Future blocks → skip (instant > latestInstantTime)
        if block.block_type != BlockType::Command && instant_time.as_str() > latest_instant_time {
            log::debug!(
                "[Pass1] Gate2: future block #{total_log_blocks} instant={instant_time} > {latest_instant_time}, skipped"
            );
            continue;
        }

        // Gate 3: Uncommitted or inflight blocks → skip. Command blocks pass, so that a rollback
        // can still remove its target below.
        if block.block_type != BlockType::Command
            && let Some(gate) = completion_gate
            && !gate.admits(&instant_time)
        {
            log::debug!(
                "[Pass1] Gate3: block #{total_log_blocks} instant={instant_time} uncommitted/inflight, skipped"
            );
            continue;
        }

        // Gate 4: Instant range filter (not for command blocks)
        if block.block_type != BlockType::Command
            && let Some(range) = instant_range
            && range.not_in_range(&instant_time, timezone)?
        {
            log::debug!(
                "[Pass1] Gate4: block #{total_log_blocks} instant={instant_time} out of range, skipped"
            );
            continue;
        }

        log::debug!(
            "[Pass1] block #{total_log_blocks} passed all gates: type={:?} instant={instant_time}",
            block.block_type,
        );

        // Classify the block
        match block.block_type {
            BlockType::AvroData
            | BlockType::ParquetData
            | BlockType::Delete
            | BlockType::HfileData => {
                let blocks_list = instant_to_blocks_map
                    .entry(instant_time.clone())
                    .or_default();
                if blocks_list.is_empty() {
                    ordered_instants_list.push(instant_time.clone());
                }
                blocks_list.push(block);
            }
            BlockType::Command if block.is_rollback_block() => {
                total_rollbacks += 1;
                if let Ok(target) = block.target_instant_time() {
                    let target = target.to_string();
                    log::debug!("[Pass1] ROLLBACK: removing instant={target}");
                    target_rollback_instants.insert(target.clone());
                    ordered_instants_list.retain(|t| t != &target);
                    instant_to_blocks_map.remove(&target);
                }
            }
            _ => {}
        }
    }

    log::debug!(
        "[Pass1] complete: ordered_instants={ordered_instants_list:?} \
         total_blocks={total_log_blocks} corrupt={total_corrupt_blocks} \
         rollbacks={total_rollbacks}",
    );
    for (instant, blocks) in &instant_to_blocks_map {
        log::debug!(
            "[Pass1]   instant={instant}: {} block(s) [{:?}]",
            blocks.len(),
            blocks
                .iter()
                .map(|b| format!("{:?}", b.block_type))
                .collect::<Vec<_>>(),
        );
    }

    Ok(Pass1Result {
        ordered_instants_list,
        instant_to_blocks_map,
        total_log_blocks,
        total_corrupt_blocks,
        total_rollbacks,
    })
}

/// Output of Pass 2 (reverse iteration with compaction resolution).
#[derive(Debug)]
pub struct Pass2Result {
    /// Blocks to merge, newest instant first. Drain with `pop_back` for oldest-first processing.
    pub current_instant_log_blocks: VecDeque<LogBlock>,
    /// Dedup guard — instants whose blocks are enqueued.
    /// Recorded for parity with Java's scan result; nothing reads it back here.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Java keeps this dedup guard local to the scan; only the tests read the set back"
        )
    )]
    pub instant_times_included: HashSet<String>,
    /// Which instant times actually contributed blocks (ordered output).
    pub valid_block_instants: Vec<String>,
}

/// Run Pass 2: queue the blocks newest instant first and each instant once, with a log-compacted
/// instant in place of the instants it was made from.
pub fn reverse_scan_pass2(pass1: &mut Pass1Result) -> Pass2Result {
    log::debug!(
        "[Pass2] reverse_scan: {} instants to process (newest→oldest)",
        pass1.ordered_instants_list.len(),
    );

    let mut current_instant_log_blocks: VecDeque<LogBlock> = VecDeque::new();
    let mut instant_times_included: HashSet<String> = HashSet::new();
    let mut valid_block_instants: Vec<String> = Vec::new();
    let mut block_time_to_compaction_block_time_map: HashMap<String, String> = HashMap::new();

    for i in (0..pass1.ordered_instants_list.len()).rev() {
        let instant_time = &pass1.ordered_instants_list[i];
        let instants_blocks = match pass1.instant_to_blocks_map.get(instant_time) {
            Some(blocks) if !blocks.is_empty() => blocks,
            _ => continue,
        };

        let first_block = &instants_blocks[0];

        // Check for compacted blocks (has COMPACTED_BLOCK_TIMES header)
        if let Some(compacted_times) = first_block
            .header
            .get(&BlockMetadataKey::CompactedBlockTimes)
        {
            for original_instant in compacted_times.split(',') {
                let original_instant = original_instant.trim().to_string();
                let final_instant = block_time_to_compaction_block_time_map
                    .get(instant_time)
                    .cloned()
                    .unwrap_or_else(|| instant_time.clone());
                block_time_to_compaction_block_time_map.insert(original_instant, final_instant);
            }
        } else {
            // Normal data block — check if it's been compacted
            let compacted_final = block_time_to_compaction_block_time_map.get(instant_time);

            if let Some(final_instant) = compacted_final {
                let final_instant = final_instant.clone();
                if instant_times_included.contains(&final_instant) {
                    continue;
                }
                if let Some(blocks) = pass1.instant_to_blocks_map.get(&final_instant) {
                    let mut reversed = blocks.clone();
                    reversed.reverse();
                    for block in reversed {
                        current_instant_log_blocks.push_back(block);
                    }
                }
                instant_times_included.insert(final_instant.clone());
                valid_block_instants.push(final_instant);
            } else {
                // Not compacted — add blocks directly
                // Java: Collections.reverse(logBlocks) then forEach(addLast)
                let blocks = pass1
                    .instant_to_blocks_map
                    .get(instant_time)
                    .cloned()
                    .unwrap_or_default();
                let mut reversed = blocks;
                reversed.reverse();
                for block in reversed {
                    current_instant_log_blocks.push_back(block);
                }
                instant_times_included.insert(instant_time.clone());
                valid_block_instants.push(instant_time.clone());
            }
        }
    }

    log::debug!(
        "[Pass2] complete: {} blocks in deque, valid_instants={:?}",
        current_instant_log_blocks.len(),
        valid_block_instants,
    );

    Pass2Result {
        current_instant_log_blocks,
        instant_times_included,
        valid_block_instants,
    }
}

/// State and statistics of one log scan. Mirrors Java's abstract `BaseHoodieLogRecordReader<T>`.
pub struct BaseHoodieLogRecordReader {
    pub reader_context: Arc<ReaderContext>,
    pub storage: Arc<Storage>,
    pub log_file_paths: Vec<String>,
    pub latest_instant_time: String,
    /// Mirrors Java's `private final Option<InstantRange> instantRange`.
    pub instant_range: Option<InstantRange>,
    /// Mirrors Java's `protected final boolean forceFullScan`.
    /// When true, scanning happens eagerly in the constructor.
    pub force_full_scan: bool,
    pub record_buffer: Box<dyn HoodieFileGroupRecordBuffer>,
    /// Nothing reads it. The completion gate below decides on inflight instants.
    #[expect(
        dead_code,
        reason = "Java's `allowInflightInstants` escape hatch for the completed/inflight check; `ReaderParameters` never sets it to true"
    )]
    pub allow_inflight_instants: bool,
    /// Inputs of Gate 3, set only below table version 8 and when the caller has a timeline.
    /// `None` makes the gate a no-op.
    pub completion_gate_inputs: Option<Arc<CompletionGateInputs>>,

    // ── Stats / state (mirrors Java's AtomicLong counters + progress) ──
    pub valid_block_instants: Vec<String>,
    pub total_log_files: u64,
    pub total_log_blocks: u64,
    pub total_log_records: u64,
    pub total_corrupt_blocks: u64,
    pub total_rollbacks: u64,
    /// Mirrors Java's `private float progress` (0.0 → 1.0).
    pub progress: f32,

    // ── Stage timings (perf harness) ──────────────────────
    /// Wall us spent walking log-block headers off storage (Pass 1).
    pub log_block_read_us: u64,
    /// Wall us spent fetching admitted blocks' content (Pass 3's prefetch).
    pub log_block_fetch_us: u64,
    /// Wall us spent decoding fetched bytes into arrow batches.
    pub log_block_decode_us: u64,
    /// Wall us spent upserting decoded records into the merge map.
    pub merge_upsert_us: u64,
    /// Wall us spent in Pass-3 block dispatch, spanning decode and upsert.
    pub merge_insert_us: u64,
}

/// Fetch headers in parallel while preserving the caller's log file order.
pub(crate) async fn walk_log_headers(
    hudi_configs: Arc<crate::config::HudiConfigs>,
    storage: Arc<crate::storage::Storage>,
    paths: Vec<String>,
) -> Result<Vec<Vec<LogBlock>>> {
    // One budget for all walks, since the budget of Pass 3 does not cover what they keep.
    let window_size = crate::storage::reader::stream_window_size(&hudi_configs)?;
    let resident_budget = Arc::new(ResidentBudget::new(
        window_size.saturating_mul(LOG_FILE_WALK_CONCURRENCY as u64),
    ));
    // Headers only: the gates decide what is admitted before its content is fetched or decoded.
    let files_partition = crate::util::path::is_metadata_table_path(storage.base_url.path())
        && paths.iter().all(|path| path.starts_with("files/"));
    let concurrency = if files_partition {
        FILES_PARTITION_LOG_FILE_WALK_CONCURRENCY
    } else {
        LOG_FILE_WALK_CONCURRENCY
    };
    let walks = paths.into_iter().map(|path: String| {
        let hudi_configs = hudi_configs.clone();
        let storage = storage.clone();
        let resident_budget = resident_budget.clone();
        async move {
            let mut reader = LogFileReader::new_streaming(hudi_configs, storage, &path).await?;
            let blocks = reader
                .read_all_blocks_metadata_only_within(&resident_budget)
                .await?;
            // The walk of a small file may never suspend, so yield once per file to keep the scan
            // cooperative on a single-worker runtime.
            tokio::task::yield_now().await;
            Ok::<_, crate::error::CoreError>(blocks)
        }
    });
    futures::stream::iter(walks)
        // In file order: a rollback removes only the blocks seen before it.
        .buffered(concurrency)
        .try_collect()
        .await
}

/// Decode the selected blocks lazily, preserving their data and delete batches.
pub(crate) fn decode_log_blocks(
    decoder: crate::file_group::log_file::content::Decoder,
    blocks: impl Iterator<Item = LogBlock> + Send + 'static,
) -> futures::stream::BoxStream<'static, Result<(BlockType, arrow_array::RecordBatch)>> {
    let decoder = Arc::new(decoder);
    futures::stream::iter(blocks)
        .then(move |mut block| {
            let decoder = decoder.clone();
            async move {
                block.load_content(&decoder).await?;
                let block_type = block.block_type;
                let records = block.content.into_records().ok_or_else(|| {
                    crate::error::CoreError::LogBlockError(
                        "changelog block has no Arrow records".into(),
                    )
                })?;
                Ok::<_, crate::error::CoreError>(futures::stream::iter(
                    records
                        .data_batches
                        .into_iter()
                        .chain(records.delete_batches.into_iter().map(|(batch, _)| batch))
                        .map(move |batch| Ok((block_type.clone(), batch))),
                ))
            }
        })
        .try_flatten()
        .boxed()
}

/// Apply the same instant, rollback and compaction selection for merged and
/// unmerged log readers.
pub(crate) fn select_log_blocks(
    blocks: Vec<LogBlock>,
    latest_instant_time: &str,
    instant_range: &Option<InstantRange>,
    timezone: &str,
    completion_gate: Option<&CompletionGate<'_>>,
) -> Result<(Pass1Result, Pass2Result)> {
    let mut pass1 = forward_scan_pass1(
        blocks,
        latest_instant_time,
        instant_range,
        timezone,
        completion_gate,
    )?;
    let pass2 = reverse_scan_pass2(&mut pass1);
    Ok((pass1, pass2))
}

impl BaseHoodieLogRecordReader {
    /// Run the scan. Mirrors Java's `scanInternal(Option<KeySpec>, boolean)`.
    /// With `skip_processing_blocks`, Pass 3 is skipped and no record is merged.
    pub async fn scan_internal(&mut self, skip_processing_blocks: bool) -> Result<()> {
        // Reset state (mirrors Java: currentInstantLogBlocks = new ArrayDeque<>(), progress = 0.0f, ...)
        self.valid_block_instants.clear();
        self.progress = 0.0;
        self.total_log_files = 0;
        self.total_log_blocks = 0;
        self.total_log_records = 0;
        self.total_corrupt_blocks = 0;
        self.total_rollbacks = 0;

        let timezone = self.reader_context.timezone();

        let hudi_configs = Arc::new(crate::config::HudiConfigs::new(
            self.reader_context.table_config.clone(),
        ));
        let walked = profile_once!(self.log_block_read_us, {
            walk_log_headers(
                hudi_configs.clone(),
                self.storage.clone(),
                self.log_file_paths.clone(),
            )
            .await?
        });
        self.total_log_files = walked.len() as u64;
        let all_blocks = walked.into_iter().flatten().collect();

        // Passes 1 and 2. Without `completion_gate_inputs`, Gate 3 is a no-op.
        let completion_gate = self
            .completion_gate_inputs
            .as_deref()
            .map(CompletionGate::new);
        let (pass1, mut pass2) = select_log_blocks(
            all_blocks,
            &self.latest_instant_time,
            &self.instant_range,
            &timezone,
            completion_gate.as_ref(),
        )?;

        self.total_log_blocks = pass1.total_log_blocks;
        self.total_corrupt_blocks = pass1.total_corrupt_blocks;
        self.total_rollbacks = pass1.total_rollbacks;

        self.valid_block_instants = pass2.valid_block_instants;

        log::debug!(
            "Pass 1+2 complete: {} blocks queued, {} valid instants",
            pass2.current_instant_log_blocks.len(),
            self.valid_block_instants.len()
        );

        // Pass 3: Process queued blocks (oldest → newest via pop_back).
        // Mirrors Java: if (!currentInstantLogBlocks.isEmpty() && !skipProcessingBlocks) { ... }
        if !pass2.current_instant_log_blocks.is_empty() && !skip_processing_blocks {
            log::debug!("Merging the final data blocks");
            // Oldest first. The order is taken up front so that content can be fetched a window at
            // a time, between the synchronous merges.
            let mut ordered: Vec<LogBlock> =
                Vec::with_capacity(pass2.current_instant_log_blocks.len());
            while let Some(block) = pass2.current_instant_log_blocks.pop_back() {
                ordered.push(block);
            }
            profile_once!(
                self.merge_insert_us,
                self.fetch_and_merge_windows(&hudi_configs, &mut ordered)
                    .await
            )?;
        }

        // Done
        self.progress = 1.0;
        self.total_log_records = self.record_buffer.get_total_log_records();

        Ok(())
    }

    /// Whether point lookups are enabled, which a full scan rules out.
    /// Mirrors Java's `shouldLookupRecords()`.
    #[expect(
        dead_code,
        reason = "Java's `shouldLookupRecords`, which tells the log reader to enable point lookups; this reader has no point-lookup path yet"
    )]
    pub fn should_lookup_records(&self) -> bool {
        !self.force_full_scan
    }

    // ── Getters (mirrors Java's getter methods on BaseHoodieLogRecordReader) ──

    /// Mirrors Java's `getProgress()`.
    #[expect(
        dead_code,
        reason = "Java's `getProgress` (Lombok `@Getter` on `progress`); no caller here reports scan progress yet"
    )]
    pub fn get_progress(&self) -> f32 {
        self.progress
    }

    /// Mirrors Java's `getTotalLogFiles()`.
    #[expect(
        dead_code,
        reason = "Java's `getTotalLogFiles`; the loader copies the stats fields into `HoodieReadStats` directly"
    )]
    pub fn get_total_log_files(&self) -> u64 {
        self.total_log_files
    }

    /// Mirrors Java's `getTotalLogRecords()`.
    #[expect(
        dead_code,
        reason = "Java's `getTotalLogRecords`; the loader copies the stats fields into `HoodieReadStats` directly"
    )]
    pub fn get_total_log_records(&self) -> u64 {
        self.total_log_records
    }

    /// Mirrors Java's `getTotalLogBlocks()`.
    #[expect(
        dead_code,
        reason = "Java's `getTotalLogBlocks`; the loader copies the stats fields into `HoodieReadStats` directly"
    )]
    pub fn get_total_log_blocks(&self) -> u64 {
        self.total_log_blocks
    }

    /// Mirrors Java's `getTotalRollbacks()`.
    #[expect(
        dead_code,
        reason = "Java's `getTotalRollbacks`; the loader copies the stats fields into `HoodieReadStats` directly"
    )]
    pub fn get_total_rollbacks(&self) -> u64 {
        self.total_rollbacks
    }

    /// Mirrors Java's `getTotalCorruptBlocks()`.
    #[expect(
        dead_code,
        reason = "Java's `getTotalCorruptBlocks`; the loader copies the stats fields into `HoodieReadStats` directly"
    )]
    pub fn get_total_corrupt_blocks(&self) -> u64 {
        self.total_corrupt_blocks
    }

    /// Mirrors Java's `getValidBlockInstants()`.
    #[expect(
        dead_code,
        reason = "Java's `getValidBlockInstants` (Lombok `@Getter`), which `LogScanningRecordBufferLoader` calls; here `HoodieMergedLogRecordReader::into_parts` moves the list out to the loader instead"
    )]
    pub fn get_valid_block_instants(&self) -> &[String] {
        &self.valid_block_instants
    }

    /// Fetch and merge the admitted blocks one window at a time, which bounds the content held.
    /// The window size is `hoodie.memory.dfs.buffer.max.size`.
    async fn fetch_and_merge_windows(
        &mut self,
        hudi_configs: &crate::config::HudiConfigs,
        ordered: &mut [LogBlock],
    ) -> Result<()> {
        let budget = crate::storage::reader::stream_window_size(hudi_configs)?;
        let decoder = self.block_decoder();
        let windows = Self::plan_content_windows(ordered, budget);
        log::debug!(
            "[Pass3] {} block(s) to merge in {} window(s), budget {budget} bytes",
            ordered.len(),
            windows.len(),
        );

        let mut block_num = 0u64;
        let mut cursor = 0usize;
        for window in windows {
            let mut fetched: HashMap<usize, bytes::Bytes> = HashMap::new();
            profile_add!(
                self.log_block_fetch_us,
                Self::fetch_window(ordered, &window, &mut fetched).await
            )?;
            // Merge through this window's last block, so that a block with nothing to fetch keeps
            // its place in the order.
            let through = *window
                .last()
                .expect("plan_content_windows never emits an empty window");
            self.merge_blocks(
                ordered,
                cursor..=through,
                &mut fetched,
                &decoder,
                &mut block_num,
            )?;
            cursor = through + 1;
            // `fetched` drops here: the next window is fetched against a fresh budget.
        }
        if cursor < ordered.len() {
            let mut none = HashMap::new();
            let last = ordered.len() - 1;
            self.merge_blocks(ordered, cursor..=last, &mut none, &decoder, &mut block_num)?;
        }
        Ok(())
    }

    /// Group the content reads into windows: blocks of one file, in merge order, within `budget`.
    /// A window is merged before the next is fetched, so reordering here changes the result.
    fn plan_content_windows(blocks: &[LogBlock], budget: u64) -> Vec<Vec<usize>> {
        use crate::file_group::log_file::log_block::DeferredContent;

        let mut windows: Vec<Vec<usize>> = Vec::new();
        let mut current: Vec<usize> = Vec::new();
        let mut current_file: Option<&object_store::path::Path> = None;
        let mut current_bytes: u64 = 0;

        for (idx, block) in blocks.iter().enumerate() {
            if !matches!(
                block.block_type,
                BlockType::AvroData
                    | BlockType::ParquetData
                    | BlockType::Delete
                    | BlockType::HfileData
            ) {
                continue;
            }
            // Holding its own bytes already: nothing to fetch for this one.
            if block.resident_content.is_some() {
                continue;
            }
            let Some(DeferredContent { fetcher, location }) = block.deferred_content.as_ref()
            else {
                continue;
            };
            let len = location.content_length;
            let file = fetcher.location();

            // A block whose start the walk kept is fetched on its own, so only
            // its remainder is read.
            if fetcher.held_prefix().is_some() {
                if !current.is_empty() {
                    windows.push(std::mem::take(&mut current));
                    current_bytes = 0;
                    current_file = None;
                }
                windows.push(vec![idx]);
                continue;
            }

            let spans_files = current_file.is_some_and(|f| f != file);
            let over_budget = !current.is_empty() && current_bytes.saturating_add(len) > budget;
            if spans_files || over_budget {
                windows.push(std::mem::take(&mut current));
                current_bytes = 0;
                current_file = None;
            }
            if current.is_empty() {
                current_file = Some(file);
            }
            current_bytes = current_bytes.saturating_add(len);
            current.push(idx);
        }
        if !current.is_empty() {
            windows.push(current);
        }
        windows
    }

    /// Read the content of one window's blocks into `out`, keyed by block index.
    /// A block alone in its window is read only past the start that the walk kept of it.
    async fn fetch_window(
        blocks: &mut [LogBlock],
        batch: &[usize],
        out: &mut HashMap<usize, bytes::Bytes>,
    ) -> Result<()> {
        use crate::file_group::log_file::log_block::DeferredContent;

        // A block alone in its window is one that is large or whose start the
        // walk kept: read what it lacks, in parallel parts when that is large.
        if let [idx] = batch {
            let Some(DeferredContent { fetcher, location }) =
                blocks[*idx].deferred_content.as_mut()
            else {
                return Ok(());
            };
            let prefix = fetcher.take_held_prefix();
            let bytes = fetcher
                .read_content_with_prefix(
                    location.content_position,
                    location.content_length,
                    prefix,
                )
                .await
                .map_err(crate::error::CoreError::ReadLogFileError)?;
            out.insert(*idx, bytes);
            return Ok(());
        }

        let Some(DeferredContent { fetcher, .. }) = blocks[batch[0]].deferred_content.as_ref()
        else {
            return Ok(());
        };
        let ranges: Vec<std::ops::Range<u64>> = batch
            .iter()
            .map(|idx| {
                let loc = &blocks[*idx]
                    .deferred_content
                    .as_ref()
                    .expect("filtered above to blocks with deferred content")
                    .location;
                loc.content_position..loc.content_position + loc.content_length
            })
            .collect();
        let bytes = fetcher
            .read_contents(&ranges)
            .await
            .map_err(crate::error::CoreError::ReadLogFileError)?;
        for (idx, b) in batch.iter().zip(bytes) {
            out.insert(*idx, b);
        }
        Ok(())
    }

    /// The bytes a queued block decodes from, or `None` when it already holds decoded content.
    /// A block with neither is an error, because passing it on would drop its records silently.
    fn queued_block_content(
        block: &mut LogBlock,
        fetched: Option<bytes::Bytes>,
    ) -> Result<Option<bytes::Bytes>> {
        // Taken, not borrowed, and checked before `fetched`, so that the walk's bytes are released
        // as each block is decoded.
        if let Some(bytes) = block.resident_content.take() {
            return Ok(Some(bytes));
        }
        match fetched {
            Some(bytes) => Ok(Some(bytes)),
            None if !block.content.is_empty() => Ok(None),
            None => Err(crate::error::CoreError::LogBlockError(format!(
                "no content was fetched for the {:?} block at instant {}, it holds none \
                 from the scan, and it carries none: nothing recorded where to read it from",
                block.block_type,
                block.instant_time().unwrap_or("unknown"),
            ))),
        }
    }

    /// The decoder for Pass 3, built once per scan because nothing it carries varies by block.
    fn block_decoder(&self) -> crate::file_group::log_file::content::Decoder {
        crate::file_group::log_file::content::Decoder::new(Arc::new(
            crate::config::HudiConfigs::new(self.reader_context.table_config.clone()),
        ))
        // The merge buffer takes Arrow and nothing else, so an HFile block's
        // records are decoded rather than handed over as key-value pairs.
        .with_hfile_as_records(true)
        // No gate, unlike the row filter below: the merge is per key, so a record of another key
        // cannot change the result.
        .with_key_predicate(self.reader_context.key_predicate.clone())
        // A log block exists only on a slice that merges, so `mor_pk_safe` alone decides whether
        // the filter may run before the merge.
        .with_row_filter(if self.reader_context.mor_pk_safe {
            self.reader_context.row_filter_builder.clone()
        } else {
            None
        })
        // Each parquet block is checked against this schema before the row filter is pushed into
        // it. Without a table schema the filter is withheld.
        .with_repair_table_schema(self.reader_context.schema_handler.table_schema.clone())
        .with_reader_schema(
            self.reader_context
                .schema_handler
                .reader_schema_json
                .clone(),
        )
        .with_projection(self.log_projection())
    }

    /// The columns a full Avro block is decoded to without a reader schema: the merge schema and
    /// the fields that can mark a record deleted. `None` decodes every column.
    fn log_projection(&self) -> Option<Arc<Vec<String>>> {
        let required = self
            .reader_context
            .schema_handler
            .required_schema
            .as_ref()?;
        let mut columns: Vec<String> = required.fields().iter().map(|f| f.name().clone()).collect();
        let mut keep = |name: &str| {
            if !columns.iter().any(|c| c.eq_ignore_ascii_case(name)) {
                columns.push(name.to_string());
            }
        };
        keep("_hoodie_is_deleted");
        keep("_hoodie_operation");
        // The delete context also synthesizes a legacy payload's marker on tables
        // below version 9, which no config key names.
        if let Some((field, _)) = self
            .reader_context
            .schema_handler
            .delete_context()
            .and_then(|d| d.custom_delete_marker.as_ref())
        {
            keep(field);
        }
        Some(Arc::new(columns))
    }

    /// Merge `range` of the queued blocks, oldest first, decoding from `fetched` by block index.
    /// Mirrors Java's `processQueuedBlocksForInstant`.
    fn merge_blocks(
        &mut self,
        ordered: &mut [LogBlock],
        range: std::ops::RangeInclusive<usize>,
        fetched: &mut HashMap<usize, bytes::Bytes>,
        block_decoder: &crate::file_group::log_file::content::Decoder,
        block_num: &mut u64,
    ) -> Result<()> {
        for idx in range {
            let block = &mut ordered[idx];
            *block_num += 1;
            let instant_time = block.instant_time().unwrap_or("unknown").to_string();
            log::debug!(
                "[Pass3] block #{block_num}: type={:?} instant={instant_time}",
                block.block_type,
            );

            // A block with nothing to decode also releases what the walk held for it.
            if !matches!(
                block.block_type,
                BlockType::AvroData
                    | BlockType::ParquetData
                    | BlockType::Delete
                    | BlockType::HfileData
            ) {
                block.resident_content = None;
                if let Some(deferred) = block.deferred_content.as_mut() {
                    deferred.fetcher.take_held_prefix();
                }
            }

            // Decode this block's content now that it is known to be admitted. A
            // block that already has content passes straight through.
            match block.block_type {
                BlockType::AvroData
                | BlockType::ParquetData
                | BlockType::Delete
                | BlockType::HfileData => {
                    if let Some(bytes) = Self::queued_block_content(block, fetched.remove(&idx))? {
                        profile_add!(
                            self.log_block_decode_us,
                            block.decode_fetched(block_decoder, bytes)
                        )?;
                    }
                }
                _ => {}
            }

            match block.block_type {
                BlockType::AvroData | BlockType::ParquetData | BlockType::HfileData => {
                    if let Some(projection) = &self.reader_context.schema_handler.variant_projection
                        && let crate::file_group::log_file::log_block::LogBlockContent::Records(
                            records,
                        ) = &mut block.content
                    {
                        for batch in &mut records.data_batches {
                            *batch = projection.project_batch(batch)?;
                        }
                    }
                    profile_add!(
                        self.merge_upsert_us,
                        self.record_buffer.process_data_block(block)
                    )?;
                    log::debug!(
                        "[Pass3] after processing data block #{block_num}: buffer size={}",
                        self.record_buffer.size(),
                    );
                }
                BlockType::Delete => {
                    profile_add!(
                        self.merge_upsert_us,
                        self.record_buffer.process_delete_block(block)
                    )?;
                }
                BlockType::Corrupted => {
                    log::warn!("Found corrupt block not rolled back");
                }
                _ => {}
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_group::log_file::log_block::{CommandBlock, LogBlockContent};
    use crate::file_group::log_file::log_format::LogFormatVersion;
    use crate::file_group::reader_v2::MAX_INSTANT_TIME;

    // ── Helpers ──────────────────────────────────────────────────────────

    /// A block with deferred content of `len` bytes in `file`, for planning tests.
    fn block_with_content(file: &str, position: u64, len: u64) -> LogBlock {
        use crate::file_group::log_file::log_block::{DeferredContent, LogBlockContentLocation};
        use crate::storage::reader::LogBlockFetcher;

        let mut block = make_data_block("20250101000000000");
        block.deferred_content = Some(DeferredContent {
            location: LogBlockContentLocation {
                content_position: position,
                content_length: len,
            },
            fetcher: LogBlockFetcher::new(
                std::sync::Arc::new(object_store::memory::InMemory::new()),
                object_store::path::Path::from(file),
            ),
        });
        block
    }

    /// Without the bound the prefetch would read a slice's whole admitted content at once.
    #[test]
    fn test_plan_content_windows_stops_at_the_byte_budget() {
        let blocks = vec![
            block_with_content("a.log", 0, 40),
            block_with_content("a.log", 40, 40),
            block_with_content("a.log", 80, 40),
        ];
        assert_eq!(
            BaseHoodieLogRecordReader::plan_content_windows(&blocks, 100),
            vec![vec![0, 1], vec![2]],
            "two blocks fit in 100 bytes, the third starts a new batch"
        );
        assert_eq!(
            BaseHoodieLogRecordReader::plan_content_windows(&blocks, 1_000),
            vec![vec![0, 1, 2]],
            "a budget above the total is one batch"
        );
    }

    /// Content has to be whole to decode, so an oversized block is neither split nor skipped.
    #[test]
    fn test_plan_content_windows_sends_an_oversized_block_alone() {
        let blocks = vec![
            block_with_content("a.log", 0, 10),
            block_with_content("a.log", 10, 5_000),
            block_with_content("a.log", 5_010, 10),
        ];
        assert_eq!(
            BaseHoodieLogRecordReader::plan_content_windows(&blocks, 100),
            vec![vec![0], vec![1], vec![2]],
            "the oversized block neither merges with its neighbours nor disappears"
        );
    }

    /// A fetcher reads one file. The two `a.log` blocks must not regroup across the `b.log` block,
    /// because that would merge them out of order.
    #[test]
    fn test_plan_content_windows_never_span_files() {
        let blocks = vec![
            block_with_content("a.log", 0, 10),
            block_with_content("b.log", 0, 10),
            block_with_content("a.log", 10, 10),
        ];
        let windows = BaseHoodieLogRecordReader::plan_content_windows(&blocks, 1_000);
        assert_eq!(
            windows,
            vec![vec![0], vec![1], vec![2]],
            "each file change closes the window; order is never traded for batching"
        );
    }

    /// Each window is merged before the next is fetched, so grouping by file first would let an
    /// older record win.
    #[test]
    fn test_plan_content_windows_follow_consumption_order() {
        // Instant-major order across two log files: A, B, A, B.
        let blocks = vec![
            block_with_content("a.log", 0, 10),
            block_with_content("b.log", 0, 10),
            block_with_content("a.log", 10, 10),
            block_with_content("b.log", 10, 10),
        ];
        // A budget far above the total, so any difference is grouping, not budget.
        let windows = BaseHoodieLogRecordReader::plan_content_windows(&blocks, u64::MAX);
        let flat: Vec<usize> = windows.into_iter().flatten().collect();
        assert_eq!(
            flat,
            vec![0, 1, 2, 3],
            "windows must visit blocks in consumption order; got {flat:?}"
        );
    }

    /// Command and corrupt blocks have no content to fetch, and a block whose
    /// content is already present has nothing deferred.
    #[test]
    fn test_plan_content_windows_skips_blocks_with_nothing_to_fetch() {
        let blocks = vec![
            make_rollback_block("20250101000000000", "20241231000000000"),
            make_corrupt_block(),
            make_data_block("20250101000000000"),
            block_with_content("a.log", 0, 10),
        ];
        assert_eq!(
            BaseHoodieLogRecordReader::plan_content_windows(&blocks, 1_000),
            vec![vec![3]],
            "only the block with deferred content is planned"
        );
    }

    /// Passing such a block on would drop its records silently.
    #[test]
    fn test_a_queued_block_with_neither_bytes_nor_content_is_refused() {
        use crate::file_group::record_batches::RecordBatches;

        let mut block = make_data_block("20250101000000000");
        let prefetched = bytes::Bytes::from_static(b"content");
        assert_eq!(
            BaseHoodieLogRecordReader::queued_block_content(&mut block, Some(prefetched.clone()))
                .unwrap(),
            Some(prefetched),
            "prefetched bytes are what the block decodes from"
        );

        let mut decoded = make_data_block("20250101000000000");
        decoded.content = LogBlockContent::Records(RecordBatches::new());
        assert_eq!(
            BaseHoodieLogRecordReader::queued_block_content(&mut decoded, None).unwrap(),
            None,
            "a block that already holds content needs no bytes"
        );

        let err = BaseHoodieLogRecordReader::queued_block_content(&mut block, None)
            .expect_err("a block with neither bytes nor content must be refused");
        assert!(
            err.to_string()
                .contains("nothing recorded where to read it from"),
            "the error must say why it cannot decode, got: {err}"
        );
    }

    /// Pass 3 does no I/O, so it refuses a block that the prefetch misses or keys wrongly.
    #[tokio::test]
    async fn test_prefetch_returns_content_for_every_admitted_block() {
        use crate::config::HudiConfigs;
        use crate::storage::Storage;
        use crate::storage::util::parse_uri;
        use std::path::PathBuf;

        // Two concatenated copies of a one-block fixture: a valid two-block file,
        // and the smallest input for which a batch is a batch.
        let dir = PathBuf::from("tests/data/log_files/valid_log_avro_data");
        let file_name =
            ".ff32ab89-5ad0-4968-83b4-89a34c95d32f-0_20250316025816068.log.1_0-54-122".to_string();
        let one = std::fs::read(std::fs::canonicalize(&dir).unwrap().join(&file_name)).unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let mut doubled = one.clone();
        doubled.extend_from_slice(&one);
        std::fs::write(tmp.path().join(&file_name), &doubled).unwrap();

        let configs = HudiConfigs::new(std::collections::HashMap::<String, String>::new());
        let storage =
            Storage::new_with_base_url(parse_uri(tmp.path().to_str().unwrap()).unwrap()).unwrap();
        let mut reader = crate::file_group::log_file::reader::LogFileReader::new_streaming(
            std::sync::Arc::new(HudiConfigs::new(
                std::collections::HashMap::<String, String>::new(),
            )),
            storage,
            &file_name,
        )
        .await
        .unwrap();
        // A zero residency budget defers every block. Otherwise the walk would keep the bytes and
        // `fetch_window` would never run.
        let mut blocks = reader.read_all_blocks_metadata_only(&mut 0).await.unwrap();
        let admitted = blocks
            .iter()
            .filter(|b| {
                matches!(
                    b.block_type,
                    BlockType::AvroData | BlockType::ParquetData | BlockType::Delete
                ) && b.deferred_content.is_some()
            })
            .count();
        assert_eq!(admitted, 2, "the doubled fixture must offer two blocks");

        let budget = crate::storage::reader::stream_window_size(&configs).unwrap();
        let mut fetched: HashMap<usize, bytes::Bytes> = HashMap::new();
        for window in BaseHoodieLogRecordReader::plan_content_windows(&blocks, budget) {
            BaseHoodieLogRecordReader::fetch_window(&mut blocks, &window, &mut fetched)
                .await
                .unwrap();
        }
        assert!(
            !blocks.iter().any(|b| b.resident_content.is_some()),
            "the zero budget must have left every block deferred, or the prefetch \
             below has nothing to do and this test proves nothing"
        );
        assert_eq!(
            fetched.len(),
            admitted,
            "every admitted block must come back with its content prefetched"
        );
        for (idx, bytes) in &fetched {
            let expected = blocks[*idx]
                .deferred_content
                .as_ref()
                .unwrap()
                .location
                .content_length;
            assert_eq!(
                bytes.len() as u64,
                expected,
                "block {idx} must get exactly its own range"
            );
        }
    }

    /// Grouped with a neighbour, the batched read would fetch the kept start again.
    #[tokio::test]
    async fn test_prefetch_reads_only_what_the_walk_did_not_keep() {
        use crate::config::HudiConfigs;
        use crate::storage::counting::CountingObjectStore;
        use std::path::PathBuf;

        // Two copies of a one-block fixture, each block longer than the window.
        let dir = PathBuf::from("tests/data/log_files/valid_log_avro_data");
        let one = std::fs::read(
            dir.join(".ff32ab89-5ad0-4968-83b4-89a34c95d32f-0_20250316025816068.log.1_0-54-122"),
        )
        .unwrap();
        let mut doubled = one.clone();
        doubled.extend_from_slice(&one);
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("doubled.log"), &doubled).unwrap();
        let base_url = url::Url::from_directory_path(tmp.path()).unwrap();
        let window: u64 = 1024;
        assert!(
            one.len() as u64 > window,
            "each block must outgrow the window"
        );
        let configs = Arc::new(HudiConfigs::new([(
            crate::storage::reader::CONFIG_DFS_BUFFER_MAX_SIZE,
            window.to_string(),
        )]));
        let (store, counts) =
            CountingObjectStore::new(Arc::new(object_store::local::LocalFileSystem::new()));
        let storage = Storage::new_with_object_store(base_url, store, configs.clone());
        let mut reader = LogFileReader::new_streaming(configs, storage, "doubled.log")
            .await
            .unwrap();
        let mut blocks = reader
            .read_all_blocks_metadata_only_within(&ResidentBudget::new(u64::MAX))
            .await
            .unwrap();
        let kept: Vec<u64> = blocks
            .iter()
            .map(|b| {
                let fetcher = &b.deferred_content.as_ref().unwrap().fetcher;
                fetcher.held_prefix().map_or(0, |p| p.len() as u64)
            })
            .collect();
        assert_eq!(kept.len(), 2);
        assert!(
            kept.iter().all(|k| *k > 0),
            "the walk keeps each block's start"
        );
        let walked = counts.bytes_read() as u64;

        // A budget both blocks fit in, so only the kept start sends each alone.
        let windows = BaseHoodieLogRecordReader::plan_content_windows(&blocks, u64::MAX);
        assert_eq!(windows, vec![vec![0], vec![1]]);
        let mut fetched: HashMap<usize, bytes::Bytes> = HashMap::new();
        for window in windows {
            BaseHoodieLogRecordReader::fetch_window(&mut blocks, &window, &mut fetched)
                .await
                .unwrap();
        }

        let mut rest = 0;
        for (idx, block) in blocks.iter().enumerate() {
            let loc = &block.deferred_content.as_ref().unwrap().location;
            rest += loc.content_length - kept[idx];
            let range =
                loc.content_position as usize..(loc.content_position + loc.content_length) as usize;
            assert_eq!(
                fetched[&idx][..],
                doubled[range],
                "block {idx} comes back whole"
            );
            assert!(
                block
                    .deferred_content
                    .as_ref()
                    .unwrap()
                    .fetcher
                    .held_prefix()
                    .is_none(),
                "block {idx} gives up its start"
            );
        }
        assert_eq!(
            counts.bytes_read() as u64 - walked,
            rest,
            "only what the walk did not keep is read"
        );
    }

    /// Create a data block with given instant time and a tag for identification.
    fn make_data_block(instant_time: &str) -> LogBlock {
        let mut header = HashMap::new();
        header.insert(BlockMetadataKey::InstantTime, instant_time.to_string());
        LogBlock::new(
            LogFormatVersion::V1,
            BlockType::AvroData,
            header,
            LogBlockContent::Empty,
            HashMap::new(),
        )
    }

    /// Create a delete block with given instant time.
    fn make_delete_block(instant_time: &str) -> LogBlock {
        let mut header = HashMap::new();
        header.insert(BlockMetadataKey::InstantTime, instant_time.to_string());
        LogBlock::new(
            LogFormatVersion::V1,
            BlockType::Delete,
            header,
            LogBlockContent::Empty,
            HashMap::new(),
        )
    }

    /// Create a corrupt block.
    fn make_corrupt_block() -> LogBlock {
        LogBlock::new(
            LogFormatVersion::V1,
            BlockType::Corrupted,
            HashMap::new(),
            LogBlockContent::Empty,
            HashMap::new(),
        )
    }

    /// Create a rollback command block targeting the given instant.
    fn make_rollback_block(instant_time: &str, target_instant: &str) -> LogBlock {
        let mut header = HashMap::new();
        header.insert(BlockMetadataKey::InstantTime, instant_time.to_string());
        header.insert(
            BlockMetadataKey::TargetInstantTime,
            target_instant.to_string(),
        );
        header.insert(
            BlockMetadataKey::CommandBlockType,
            (CommandBlock::Rollback as u32).to_string(),
        );
        LogBlock::new(
            LogFormatVersion::V1,
            BlockType::Command,
            header,
            LogBlockContent::Empty,
            HashMap::new(),
        )
    }

    /// Create a compacted block with COMPACTED_BLOCK_TIMES header.
    fn make_compacted_block(instant_time: &str, compacted_times: &str) -> LogBlock {
        let mut header = HashMap::new();
        header.insert(BlockMetadataKey::InstantTime, instant_time.to_string());
        header.insert(
            BlockMetadataKey::CompactedBlockTimes,
            compacted_times.to_string(),
        );
        LogBlock::new(
            LogFormatVersion::V1,
            BlockType::AvroData,
            header,
            LogBlockContent::Empty,
            HashMap::new(),
        )
    }

    fn get_instant(block: &LogBlock) -> String {
        block.instant_time().unwrap().to_string()
    }

    // ── Pass 1: the gates ────────────────────────────────────────────────

    #[test]
    fn test_pass1_gate1_corrupt_block_skipped() {
        let blocks = vec![make_corrupt_block(), make_data_block("20250101")];

        let result = forward_scan_pass1(blocks, MAX_INSTANT_TIME, &None, "utc", None).unwrap();

        assert_eq!(result.total_corrupt_blocks, 1);
        assert_eq!(result.ordered_instants_list, vec!["20250101"]);
        assert_eq!(result.instant_to_blocks_map.len(), 1);
    }

    #[test]
    fn test_pass1_gate2_future_block_skipped() {
        let blocks = vec![
            make_data_block("20250101"),
            make_data_block("20250105"), // future
        ];

        let result = forward_scan_pass1(blocks, "20250103", &None, "utc", None).unwrap();

        assert_eq!(result.ordered_instants_list, vec!["20250101"]);
        assert!(!result.instant_to_blocks_map.contains_key("20250105"));
    }

    #[test]
    fn test_pass1_gate4_instant_range_filter() {
        let blocks = vec![
            make_data_block("20250101000000000"),
            make_data_block("20250103000000000"), // out of range
        ];
        let range = Some(InstantRange::up_to("20250102000000000", "utc"));

        let result = forward_scan_pass1(blocks, MAX_INSTANT_TIME, &range, "utc", None).unwrap();

        assert_eq!(result.ordered_instants_list, vec!["20250101000000000"]);
    }

    /// `20250102` sorts below the latest completed instant, so Gate 2 admits it, and no rollback
    /// block targets it. Only Gate 3 can exclude it.
    #[test]
    fn test_pass1_gate3_excludes_uncommitted_straddling_instant_c_inflight_delta() {
        let blocks = vec![
            make_data_block("20250101"), // committed
            make_data_block("20250102"), // UNCOMMITTED (inflight/failed), straddling, no rollback
            make_data_block("20250103"), // committed, latest
        ];

        let gate_inputs = CompletionGateInputs {
            completed_instants: ["20250101".to_string(), "20250103".to_string()]
                .into_iter()
                .collect(),
            inflight_instants: ["20250102".to_string()].into_iter().collect(),
            archived_boundary: None,
        };
        let gate = CompletionGate::new(&gate_inputs);

        // high-watermark = latest completed = 20250103; no incremental range (snapshot read).
        let result = forward_scan_pass1(blocks, "20250103", &None, "utc", Some(&gate)).unwrap();

        // FIXED: the uncommitted straddling instant is excluded; only committed instants remain.
        assert!(
            !result.instant_to_blocks_map.contains_key("20250102"),
            "C-INFLIGHT-DELTA: uncommitted straddling instant 20250102 must be excluded"
        );
        assert_eq!(
            result.ordered_instants_list,
            vec!["20250101", "20250103"],
            "only the two committed instants remain"
        );
    }

    /// The case of table version 8 and later, where the file slice already leaves out the log
    /// files of uncommitted instants.
    #[test]
    fn test_pass1_gate3_absent_gate_admits_straddling_instant() {
        let blocks = vec![
            make_data_block("20250101"),
            make_data_block("20250102"), // uncommitted, but no gate supplied
            make_data_block("20250103"),
        ];

        let result = forward_scan_pass1(blocks, "20250103", &None, "utc", None).unwrap();

        assert!(result.instant_to_blocks_map.contains_key("20250102"));
        assert_eq!(
            result.ordered_instants_list,
            vec!["20250101", "20250102", "20250103"]
        );
    }

    /// The gate applies to incremental reads as well. It only excludes, so it never adds a block
    /// that the window left out.
    #[test]
    fn test_pass1_gate3_and_the_incremental_window_only_ever_subtract() {
        let blocks = vec![
            make_data_block("20250101000000000"), // committed, inside the window
            make_data_block("20250102000000000"), // PENDING, inside the window
            make_data_block("20250104000000000"), // committed, outside the window
        ];
        let range = Some(InstantRange::up_to("20250103000000000", "utc"));

        let gate_inputs = CompletionGateInputs {
            completed_instants: [
                "20250101000000000".to_string(),
                "20250104000000000".to_string(),
            ]
            .into_iter()
            .collect(),
            inflight_instants: ["20250102000000000".to_string()].into_iter().collect(),
            archived_boundary: None,
        };
        let gate = CompletionGate::new(&gate_inputs);

        let result =
            forward_scan_pass1(blocks, MAX_INSTANT_TIME, &range, "utc", Some(&gate)).unwrap();

        assert_eq!(
            result.ordered_instants_list,
            vec!["20250101000000000"],
            "pending 20250102 excluded by Gate 3 despite being in range; \
             committed 20250104 excluded by Gate 4 despite Gate 3 admitting it"
        );
    }

    /// Archival removes only completed instants, so one below the boundary counts as committed.
    #[test]
    fn test_pass1_gate3_archived_boundary_is_committed() {
        let blocks = vec![
            make_data_block("20250101"), // archived (before boundary) -> committed
            make_data_block("20250102"), // inflight -> excluded
            make_data_block("20250103"), // completed
        ];

        let gate_inputs = CompletionGateInputs {
            completed_instants: ["20250103".to_string()].into_iter().collect(),
            inflight_instants: ["20250102".to_string()].into_iter().collect(),
            archived_boundary: Some("20250102".to_string()),
        };
        let gate = CompletionGate::new(&gate_inputs);

        let result = forward_scan_pass1(blocks, "20250103", &None, "utc", Some(&gate)).unwrap();

        assert_eq!(
            result.ordered_instants_list,
            vec!["20250101", "20250103"],
            "archived 20250101 admitted, inflight 20250102 excluded"
        );
    }

    #[test]
    fn test_completion_gate_admits_committed_excludes_uncommitted_straddling() {
        let gate_inputs = CompletionGateInputs {
            completed_instants: ["20250101".to_string(), "20250103".to_string()]
                .into_iter()
                .collect(),
            inflight_instants: ["20250102".to_string()].into_iter().collect(),
            archived_boundary: None,
        };
        let gate = CompletionGate::new(&gate_inputs);

        assert!(
            gate.admits("20250101"),
            "a committed instant below the watermark is admitted"
        );
        assert!(
            gate.admits("20250103"),
            "the latest committed instant is admitted"
        );
        assert!(
            !gate.admits("20250102"),
            "the uncommitted (inflight) straddling instant is excluded"
        );
        assert!(
            !gate.admits("20250104"),
            "an unknown instant absent from the completed set is excluded"
        );
    }

    /// Excluding everything would drop every committed log block and return base rows only.
    #[test]
    fn test_completion_gate_empty_completed_set_admits_all() {
        let gate_inputs = CompletionGateInputs::default();
        let gate = CompletionGate::new(&gate_inputs);
        assert!(
            gate.admits("20250102"),
            "an empty/None gate must be a no-op (admit-all), not exclude-all"
        );

        // An inflight set does not change that: without a committed reference, excluding could
        // drop committed blocks.
        let with_inflight = CompletionGateInputs {
            completed_instants: HashSet::new(),
            inflight_instants: ["20250102".to_string()].into_iter().collect(),
            archived_boundary: None,
        };
        let gate = CompletionGate::new(&with_inflight);
        assert!(
            gate.admits("20250102"),
            "no completed reference -> admit-all fallback (do not silently drop committed data)"
        );

        // But an archived boundary alone IS positive information: instants at/after
        // it (and absent from the empty completed set) are correctly excluded.
        let with_boundary = CompletionGateInputs {
            completed_instants: HashSet::new(),
            inflight_instants: HashSet::new(),
            archived_boundary: Some("20250101".to_string()),
        };
        let gate = CompletionGate::new(&with_boundary);
        assert!(
            gate.admits("20250100"),
            "archived (< boundary) -> committed"
        );
        assert!(
            !gate.admits("20250102"),
            "at/after the boundary and not in the (empty) completed set -> excluded"
        );
    }

    /// `is_unpopulated` distinguishes a mis-wired (enabled-but-empty) gate — which
    /// `forward_scan_pass1` warns about — from a gate carrying positive completion info.
    #[test]
    fn test_completion_gate_is_unpopulated() {
        let empty = CompletionGateInputs::default();
        assert!(
            CompletionGate::new(&empty).is_unpopulated(),
            "empty completed set + no boundary -> unpopulated (mis-wire signal)"
        );

        // An inflight-only set is still unpopulated: it carries no committed reference.
        let inflight_only = CompletionGateInputs {
            completed_instants: HashSet::new(),
            inflight_instants: ["20250102".to_string()].into_iter().collect(),
            archived_boundary: None,
        };
        assert!(
            CompletionGate::new(&inflight_only).is_unpopulated(),
            "inflight-only (no completed, no boundary) -> unpopulated"
        );

        // Either a non-empty completed set OR an archived boundary is positive info.
        let with_completed = CompletionGateInputs {
            completed_instants: ["20250101".to_string()].into_iter().collect(),
            inflight_instants: HashSet::new(),
            archived_boundary: None,
        };
        assert!(
            !CompletionGate::new(&with_completed).is_unpopulated(),
            "a non-empty completed set is positive info -> populated"
        );
        let with_boundary = CompletionGateInputs {
            completed_instants: HashSet::new(),
            inflight_instants: HashSet::new(),
            archived_boundary: Some("20250101".to_string()),
        };
        assert!(
            !CompletionGate::new(&with_boundary).is_unpopulated(),
            "an archived boundary is positive info -> populated"
        );
    }

    #[test]
    fn test_pass1_rollback_removes_instant() {
        let blocks = vec![
            make_data_block("20250101"),
            make_data_block("20250102"),
            make_rollback_block("20250103", "20250102"),
        ];

        let result = forward_scan_pass1(blocks, MAX_INSTANT_TIME, &None, "utc", None).unwrap();

        assert_eq!(result.total_rollbacks, 1);
        assert_eq!(result.ordered_instants_list, vec!["20250101"]);
        assert!(!result.instant_to_blocks_map.contains_key("20250102"));
    }

    #[test]
    fn test_pass1_ordered_instants_no_duplicates() {
        let blocks = vec![
            make_data_block("20250101"),
            make_data_block("20250101"), // same instant
        ];

        let result = forward_scan_pass1(blocks, MAX_INSTANT_TIME, &None, "utc", None).unwrap();

        assert_eq!(result.ordered_instants_list, vec!["20250101"]);
        assert_eq!(result.instant_to_blocks_map["20250101"].len(), 2);
    }

    #[test]
    fn test_pass1_list_and_map_key_parity() {
        let blocks = vec![
            make_data_block("20250101"),
            make_data_block("20250102"),
            make_data_block("20250103"),
        ];

        let result = forward_scan_pass1(blocks, MAX_INSTANT_TIME, &None, "utc", None).unwrap();

        let list_set: HashSet<&String> = result.ordered_instants_list.iter().collect();
        let map_set: HashSet<&String> = result.instant_to_blocks_map.keys().collect();
        assert_eq!(list_set, map_set);
    }

    // ── Pass 2: the reverse scan and the deque ───────────────────────────

    #[test]
    fn test_pass2_invariant1_included_equals_valid() {
        let blocks = vec![
            make_data_block("t1"),
            make_data_block("t2"),
            make_data_block("t3"),
        ];
        let mut pass1 = forward_scan_pass1(blocks, "z", &None, "utc", None).unwrap();
        let pass2 = reverse_scan_pass2(&mut pass1);

        let included: HashSet<&String> = pass2.instant_times_included.iter().collect();
        let valid: HashSet<&String> = pass2.valid_block_instants.iter().collect();
        assert_eq!(included, valid, "Invariant 1: included == valid");
    }

    #[test]
    fn test_pass2_invariant2_blocks_match_instants() {
        let blocks = vec![
            make_data_block("t1"),
            make_data_block("t2"),
            make_data_block("t2"), // 2 blocks for t2
            make_data_block("t3"),
        ];
        let mut pass1 = forward_scan_pass1(blocks, "z", &None, "utc", None).unwrap();
        let pass2 = reverse_scan_pass2(&mut pass1);

        // All blocks in deque belong to valid instants
        for block in &pass2.current_instant_log_blocks {
            let instant = get_instant(block);
            assert!(
                pass2.instant_times_included.contains(&instant),
                "Block instant {instant} should be in instant_times_included"
            );
        }
        // Every valid instant has at least one block in deque
        for instant in &pass2.valid_block_instants {
            let has_block = pass2
                .current_instant_log_blocks
                .iter()
                .any(|b| get_instant(b) == *instant);
            assert!(
                has_block,
                "Valid instant {instant} should have blocks in deque"
            );
        }
    }

    /// Only `i3`, the compacted form of `i1` and `i2`, is queued.
    #[test]
    fn test_pass2_invariant3_compaction_dedup() {
        let blocks = vec![
            make_data_block("i1"),
            make_data_block("i2"),
            make_compacted_block("i3", "i1,i2"),
        ];
        let mut pass1 = forward_scan_pass1(blocks, "z", &None, "utc", None).unwrap();
        let pass2 = reverse_scan_pass2(&mut pass1);

        // Only i3 (compacted) should be in valid_block_instants
        assert_eq!(pass2.valid_block_instants, vec!["i3"]);
        assert_eq!(pass2.instant_times_included.len(), 1);
        assert!(pass2.instant_times_included.contains("i3"));

        // Deque should only have i3's block
        assert_eq!(pass2.current_instant_log_blocks.len(), 1);
        let block = &pass2.current_instant_log_blocks[0];
        assert_eq!(get_instant(block), "i3");
    }

    #[test]
    fn test_pass2_invariant4_deque_ordering() {
        let blocks = vec![
            make_data_block("t1"),
            make_data_block("t2"),
            make_data_block("t3"),
        ];
        let mut pass1 = forward_scan_pass1(blocks, "z", &None, "utc", None).unwrap();
        let mut pass2 = reverse_scan_pass2(&mut pass1);

        // pop_back drains tail-first = oldest first
        let first = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(
            get_instant(&first),
            "t1",
            "First pop_back should be oldest (t1)"
        );

        let second = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(get_instant(&second), "t2", "Second pop_back should be t2");

        let third = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(
            get_instant(&third),
            "t3",
            "Third pop_back should be newest (t3)"
        );

        assert!(pass2.current_instant_log_blocks.is_empty());
    }

    /// Blocks are reversed within an instant too, so `pop_back` restores their order in the file.
    #[test]
    fn test_pass2_multi_block_instant_order() {
        // t1: 1 block, t2: 2 blocks (B seen first, then C)
        let blocks = vec![
            make_data_block("t1"),   // A
            make_data_block("t2"),   // B
            make_delete_block("t2"), // C (delete block for same instant)
        ];
        let mut pass1 = forward_scan_pass1(blocks, "z", &None, "utc", None).unwrap();

        // Verify pass1 accumulated correctly
        assert_eq!(pass1.instant_to_blocks_map["t2"].len(), 2);

        let mut pass2 = reverse_scan_pass2(&mut pass1);

        // Drain via pop_back: should be t1's blocks, then t2's in original order
        let b1 = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(get_instant(&b1), "t1");
        assert_eq!(b1.block_type, BlockType::AvroData);

        let b2 = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(get_instant(&b2), "t2");
        assert_eq!(b2.block_type, BlockType::AvroData); // B was first

        let b3 = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(get_instant(&b3), "t2");
        assert_eq!(b3.block_type, BlockType::Delete); // C was second
    }

    /// One rollback of an instant that has two blocks, followed through both passes.
    #[test]
    fn test_concrete_trace_from_docs() {
        let blocks = vec![
            make_data_block("20250101"),                 // B1
            make_data_block("20250102"),                 // B2
            make_data_block("20250102"),                 // B3
            make_data_block("20250103"),                 // B4
            make_rollback_block("20250104", "20250102"), // R1: rollback 20250102
        ];

        let mut pass1 = forward_scan_pass1(blocks, MAX_INSTANT_TIME, &None, "utc", None).unwrap();

        assert_eq!(pass1.ordered_instants_list, vec!["20250101", "20250103"]);
        assert!(!pass1.instant_to_blocks_map.contains_key("20250102"));

        let mut pass2 = reverse_scan_pass2(&mut pass1);

        // pop_back: B1(20250101) first, then B4(20250103)
        let first = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(get_instant(&first), "20250101");

        let second = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(get_instant(&second), "20250103");

        assert!(pass2.current_instant_log_blocks.is_empty());
    }

    /// Three instants with two, one and two blocks.
    #[test]
    fn test_five_block_example_from_docs() {
        // Simulate: t1→[A,B], t2→[C], t3→[D,E]
        let blocks = vec![
            make_data_block("t1"),   // A
            make_data_block("t1"),   // B
            make_data_block("t2"),   // C
            make_data_block("t3"),   // D
            make_delete_block("t3"), // E (different block type to distinguish)
        ];

        let mut pass1 = forward_scan_pass1(blocks, "z", &None, "utc", None).unwrap();
        assert_eq!(pass1.ordered_instants_list, vec!["t1", "t2", "t3"]);
        assert_eq!(pass1.instant_to_blocks_map["t1"].len(), 2);
        assert_eq!(pass1.instant_to_blocks_map["t2"].len(), 1);
        assert_eq!(pass1.instant_to_blocks_map["t3"].len(), 2);

        let mut pass2 = reverse_scan_pass2(&mut pass1);

        // Deque has 5 blocks. pop_back should produce: A,B,C,D,E
        assert_eq!(pass2.current_instant_log_blocks.len(), 5);

        let a = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(get_instant(&a), "t1");
        assert_eq!(a.block_type, BlockType::AvroData); // A

        let b = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(get_instant(&b), "t1");
        assert_eq!(b.block_type, BlockType::AvroData); // B

        let c = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(get_instant(&c), "t2"); // C

        let d = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(get_instant(&d), "t3");
        assert_eq!(d.block_type, BlockType::AvroData); // D

        let e = pass2.current_instant_log_blocks.pop_back().unwrap();
        assert_eq!(get_instant(&e), "t3");
        assert_eq!(e.block_type, BlockType::Delete); // E
    }

    // ── Commit-time ordering, from log file order to the merged records ──

    use crate::config::table::HudiTableConfig;
    use crate::file_group::reader_v2::buffer::key_based::KeyBasedFileGroupRecordBuffer;
    use crate::file_group::reader_v2::schema_handler::FileGroupReaderSchemaHandler;
    use crate::file_group::record_batches::RecordBatches;
    use arrow_array::{Int32Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    fn test_schema() -> std::sync::Arc<Schema> {
        std::sync::Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("counter", DataType::Int32, false),
            Field::new("ts", DataType::Int64, false),
        ]))
    }

    fn test_batch(records: &[(&str, i32, i64)]) -> RecordBatch {
        let schema = test_schema();
        let keys: Vec<&str> = records.iter().map(|(k, _, _)| *k).collect();
        let counters: Vec<i32> = records.iter().map(|(_, c, _)| *c).collect();
        let timestamps: Vec<i64> = records.iter().map(|(_, _, t)| *t).collect();
        RecordBatch::try_new(
            schema,
            vec![
                std::sync::Arc::new(StringArray::from(keys)),
                std::sync::Arc::new(Int32Array::from(counters)),
                std::sync::Arc::new(Int64Array::from(timestamps)),
            ],
        )
        .unwrap()
    }

    /// Create a data block with actual RecordBatch content for a given instant.
    fn make_data_block_with_content(instant_time: &str, records: &[(&str, i32, i64)]) -> LogBlock {
        let mut header = HashMap::new();
        header.insert(BlockMetadataKey::InstantTime, instant_time.to_string());
        let batch = test_batch(records);
        let mut rb = RecordBatches::new();
        rb.push_data_batch(batch);
        LogBlock::new(
            LogFormatVersion::V1,
            BlockType::AvroData,
            header,
            LogBlockContent::Records(rb),
            HashMap::new(),
        )
    }

    fn make_test_buffer() -> Box<KeyBasedFileGroupRecordBuffer> {
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "ts".to_string(),
        );
        ctx.rebuild_record_context(String::new());
        // Prepare schema handler with DeleteContext so buffer construction succeeds.
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(test_schema())
            .with_data_schema(test_schema());
        let key_field = ctx.record_key_field().to_string();
        let ordering = ctx.record_context.ordering_field_names.clone();
        handler
            .prepare_required_schema(
                true,
                &[key_field],
                &ordering,
                &ctx.table_config,
                false,
                "COMMIT_TIME_ORDERING",
            )
            .unwrap();
        ctx.schema_handler = handler;
        let ctx = std::sync::Arc::new(ctx);
        Box::new(
            KeyBasedFileGroupRecordBuffer::new(ctx, "COMMIT_TIME_ORDERING".to_string(), false)
                .unwrap(),
        )
    }

    #[test]
    fn test_commit_time_ordering_newest_instant_wins() {
        let blocks = vec![
            make_data_block_with_content("t1", &[("K", 1, 10)]),
            make_data_block_with_content("t2", &[("K", 2, 20)]),
            make_data_block_with_content("t3", &[("K", 3, 30)]),
        ];

        let mut pass1 = forward_scan_pass1(blocks, "z", &None, "utc", None).unwrap();
        assert_eq!(pass1.ordered_instants_list, vec!["t1", "t2", "t3"]);

        let mut pass2 = reverse_scan_pass2(&mut pass1);

        // Verify deque ordering: pop_back gives t1, t2, t3 (oldest first)
        let mut buffer = make_test_buffer();
        let mut order = Vec::new();
        while let Some(mut block) = pass2.current_instant_log_blocks.pop_back() {
            let instant = block.instant_time().unwrap().to_string();
            order.push(instant.clone());
            // Process through the buffer (same as processQueuedBlocksForInstant)
            buffer.process_data_block(&mut block).unwrap();
        }

        // Verify processing order: oldest → newest
        assert_eq!(order, vec!["t1", "t2", "t3"]);

        // Verify running map final state: newest instant (t3) wins
        assert_eq!(buffer.size(), 1);
        let record = buffer.get_log_records().get("K").unwrap();
        // For COMMIT_TIME_ORDERING, the last writer (t3) always wins
        assert!(!record.is_delete());

        // Verify through merge_and_collect
        buffer.set_base_file_iterator(vec![]);
        let result = buffer.merge_and_collect().unwrap();
        let keys = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let counters = result
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let timestamps = result
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(keys.value(0), "K");
        assert_eq!(counters.value(0), 3); // t3's value
        assert_eq!(timestamps.value(0), 30); // t3's timestamp
    }

    /// `t1` writes the key twice, in two blocks that have to merge in file order.
    #[test]
    fn test_commit_time_within_instant_file_read_order() {
        let blocks = vec![
            make_data_block_with_content("t1", &[("K", 1, 10)]), // blockA
            make_data_block_with_content("t1", &[("K", 2, 20)]), // blockB (same instant)
            make_data_block_with_content("t2", &[("K", 3, 30)]), // blockC
        ];

        let mut pass1 = forward_scan_pass1(blocks, "z", &None, "utc", None).unwrap();
        assert_eq!(pass1.instant_to_blocks_map["t1"].len(), 2);

        let mut pass2 = reverse_scan_pass2(&mut pass1);

        let mut buffer = make_test_buffer();
        let mut order_instants = Vec::new();
        let mut order_values = Vec::new();
        while let Some(mut block) = pass2.current_instant_log_blocks.pop_back() {
            let instant = block.instant_time().unwrap().to_string();
            order_instants.push(instant.clone());
            // Peek at content to record ordering before processing
            if let LogBlockContent::Records(ref rb) = block.content {
                for batch in &rb.data_batches {
                    let counters = batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<Int32Array>()
                        .unwrap();
                    order_values.push(counters.value(0));
                }
            }
            buffer.process_data_block(&mut block).unwrap();
        }

        // Processing order: blockA(t1) → blockB(t1) → blockC(t2)
        assert_eq!(order_instants, vec!["t1", "t1", "t2"]);
        assert_eq!(order_values, vec![1, 2, 3]); // file-read order within t1

        // Final map state: t2's blockC wins (newest instant)
        buffer.set_base_file_iterator(vec![]);
        let result = buffer.merge_and_collect().unwrap();
        let counters = result
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(counters.value(0), 3); // t2's value wins
    }

    #[test]
    fn test_delta_merge_chain_three_instants() {
        let mut buffer = make_test_buffer();

        // Simulate oldest→newest processing (as pollLast produces)
        let mut block_t1 = make_data_block_with_content("t1", &[("K", 1, 10)]);
        buffer.process_data_block(&mut block_t1).unwrap();
        assert_eq!(buffer.size(), 1);

        let mut block_t2 = make_data_block_with_content("t2", &[("K", 2, 20)]);
        buffer.process_data_block(&mut block_t2).unwrap();
        assert_eq!(buffer.size(), 1); // same key, overwritten

        let mut block_t3 = make_data_block_with_content("t3", &[("K", 3, 30)]);
        buffer.process_data_block(&mut block_t3).unwrap();
        assert_eq!(buffer.size(), 1);

        // All 3 records were processed
        assert_eq!(buffer.get_total_log_records(), 3);

        // Final value is from t3 (newest)
        buffer.set_base_file_iterator(vec![]);
        let result = buffer.merge_and_collect().unwrap();
        let counters = result
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(result.num_rows(), 1);
        assert_eq!(counters.value(0), 3);
    }

    #[test]
    fn test_commit_time_multiple_keys_across_instants() {
        let blocks = vec![
            make_data_block_with_content("t1", &[("A", 1, 10), ("B", 1, 10)]),
            make_data_block_with_content("t2", &[("A", 2, 20), ("C", 1, 20)]),
            make_data_block_with_content("t3", &[("B", 3, 30)]),
        ];

        let mut pass1 = forward_scan_pass1(blocks, "z", &None, "utc", None).unwrap();
        let mut pass2 = reverse_scan_pass2(&mut pass1);

        let mut buffer = make_test_buffer();
        while let Some(mut block) = pass2.current_instant_log_blocks.pop_back() {
            buffer.process_data_block(&mut block).unwrap();
        }

        // Verify map state
        assert_eq!(buffer.size(), 3); // A, B, C

        buffer.set_base_file_iterator(vec![]);
        let result = buffer.merge_and_collect().unwrap();
        assert_eq!(result.num_rows(), 3);

        let keys = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let counters = result
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();

        // Sort by key for deterministic checking
        let mut kv: Vec<(String, i32)> = (0..result.num_rows())
            .map(|i| (keys.value(i).to_string(), counters.value(i)))
            .collect();
        kv.sort_by(|a, b| a.0.cmp(&b.0));

        assert_eq!(kv[0], ("A".to_string(), 2)); // t2 wins for A
        assert_eq!(kv[1], ("B".to_string(), 3)); // t3 wins for B
        assert_eq!(kv[2], ("C".to_string(), 1)); // only in t2
    }

    #[test]
    fn test_commit_time_full_chain_with_base_merge() {
        let blocks = vec![
            make_data_block_with_content("t1", &[("K", 1, 10)]),
            make_data_block_with_content("t2", &[("K", 2, 20)]),
        ];

        let mut pass1 = forward_scan_pass1(blocks, "z", &None, "utc", None).unwrap();
        let mut pass2 = reverse_scan_pass2(&mut pass1);

        let mut buffer = make_test_buffer();
        while let Some(mut block) = pass2.current_instant_log_blocks.pop_back() {
            buffer.process_data_block(&mut block).unwrap();
        }

        // Set base file with original value for K
        let base = test_batch(&[("K", 0, 0)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = buffer.merge_and_collect().unwrap();
        assert_eq!(result.num_rows(), 1);

        let counters = result
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        // Log record from t2 wins over both base and t1
        assert_eq!(counters.value(0), 2);
    }

    /// The inflight delta sorts below the latest completed instant. It is excluded, and the
    /// committed delta after it still overrides the base.
    #[test]
    fn test_c_inflight_committed_straddling_delta_applied_value_level() {
        // File-read order: t1 (older) then t2 (newer).
        let blocks = vec![
            make_data_block_with_content("20250102", &[("2", 9999, 20)]), // t1 INFLIGHT (straddling)
            make_data_block_with_content("20250103", &[("1", 1500, 30)]), // t2 COMMITTED (latest)
        ];

        let gate_inputs = CompletionGateInputs {
            completed_instants: ["20250101".to_string(), "20250103".to_string()]
                .into_iter()
                .collect(),
            inflight_instants: ["20250102".to_string()].into_iter().collect(),
            archived_boundary: None,
        };
        let gate = CompletionGate::new(&gate_inputs);

        // high-watermark = latest completed = 20250103 (snapshot read, no incremental range).
        let mut pass1 = forward_scan_pass1(blocks, "20250103", &None, "utc", Some(&gate)).unwrap();
        // Gate 3 drops the inflight straddling t1, keeps the committed t2.
        assert_eq!(pass1.ordered_instants_list, vec!["20250103"]);
        assert!(!pass1.instant_to_blocks_map.contains_key("20250102"));

        let mut pass2 = reverse_scan_pass2(&mut pass1);
        let mut buffer = make_test_buffer();
        while let Some(mut block) = pass2.current_instant_log_blocks.pop_back() {
            buffer.process_data_block(&mut block).unwrap();
        }

        // Base file (t0): id=1 age=1000.
        let base = test_batch(&[("1", 1000, 0)]);
        buffer.set_base_file_iterator(vec![base]);
        let result = buffer.merge_and_collect().unwrap();

        let keys = result
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let counters = result
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let kv: Vec<(String, i32)> = (0..result.num_rows())
            .map(|i| (keys.value(i).to_string(), counters.value(i)))
            .collect();

        // Only id=1 remains, with t2's committed value 1500 (NOT the base 1000, NOT dropped).
        assert_eq!(result.num_rows(), 1, "only the committed key must survive");
        assert_eq!(
            kv[0],
            ("1".to_string(), 1500),
            "committed straddling delta t2 must override the base (1000 -> 1500)"
        );
        assert!(
            !kv.iter().any(|(k, _)| k == "2"),
            "inflight straddling delta t1 (id=2) must be excluded"
        );
    }

    /// The same blocks with and without the gate. `T1_inflight` sorts below `latest_instant_time`,
    /// so no other gate excludes it.
    #[test]
    fn test_pass1_admits_an_uncommitted_instant_without_the_completion_gate() {
        let blocks = vec![make_data_block("T1_inflight"), make_data_block("T2_done")];

        // No gate — what every production read did before the gate was wired.
        let ungated = forward_scan_pass1(blocks.clone(), "T2_done", &None, "UTC", None).unwrap();
        assert!(
            ungated.instant_to_blocks_map.contains_key("T1_inflight"),
            "without a gate an inflight instant's blocks are merged: {:?}",
            ungated.ordered_instants_list
        );

        // With the timeline's own sets, the inflight instant is excluded.
        let inputs = CompletionGateInputs {
            completed_instants: HashSet::from(["T2_done".to_string()]),
            inflight_instants: HashSet::from(["T1_inflight".to_string()]),
            archived_boundary: Some("T0".to_string()),
        };
        let gate = CompletionGate::new(&inputs);
        let gated = forward_scan_pass1(blocks, "T2_done", &None, "UTC", Some(&gate)).unwrap();

        assert!(
            !gated.instant_to_blocks_map.contains_key("T1_inflight"),
            "the gate must skip an instant that never completed"
        );
        assert!(
            gated.instant_to_blocks_map.contains_key("T2_done"),
            "the committed instant must still be merged"
        );
    }

    /// A reader whose context carries `row_filter` under `mor_pk_safe`, to see what
    /// `block_decoder` installs.
    fn reader_with(
        mor_pk_safe: bool,
        row_filter: Option<crate::storage::RowFilterBuilder>,
    ) -> BaseHoodieLogRecordReader {
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            crate::config::table::HudiTableConfig::OrderingFields
                .as_ref()
                .to_string(),
            "ts".to_string(),
        );
        ctx.rebuild_record_context(String::new());
        ctx.mor_pk_safe = mor_pk_safe;
        ctx.row_filter_builder = row_filter;
        BaseHoodieLogRecordReader {
            reader_context: Arc::new(ctx),
            storage: Storage::new_with_base_url(
                crate::storage::util::parse_uri("file:///tmp").unwrap(),
            )
            .unwrap(),
            log_file_paths: vec![],
            latest_instant_time: "20260101000000000".to_string(),
            instant_range: None,
            force_full_scan: false,
            record_buffer: make_test_buffer(),
            allow_inflight_instants: false,
            completion_gate_inputs: None,
            valid_block_instants: vec![],
            total_log_files: 0,
            total_log_blocks: 0,
            total_log_records: 0,
            total_corrupt_blocks: 0,
            total_rollbacks: 0,
            progress: 0.0,
            log_block_read_us: 0,
            log_block_fetch_us: 0,
            log_block_decode_us: 0,
            merge_upsert_us: 0,
            merge_insert_us: 0,
        }
    }

    /// The delete context derives `Op` from the payload class. Neither the base file schema nor
    /// the merge schema has that column here.
    #[test]
    fn log_projection_keeps_the_delete_marker_the_delete_context_resolves() {
        use crate::file_group::reader_v2::schema_handler::FileGroupReaderSchemaHandler;
        use arrow_schema::{DataType, Field, Schema};

        let mut ctx = ReaderContext::empty();
        for (k, v) in [
            ("hoodie.table.version", "8"),
            (
                "hoodie.compaction.payload.class",
                "org.apache.hudi.common.model.AWSDmsAvroPayload",
            ),
            ("hoodie.table.recordkey.fields", "id"),
            ("hoodie.table.ordering.fields", "ts"),
        ] {
            ctx.table_config.insert(k.to_string(), v.to_string());
        }
        ctx.rebuild_record_context(String::new());
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("id", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("val", DataType::Utf8, true),
        ]));
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(schema.clone())
            .with_data_schema(schema)
            .with_requested_schema(Arc::new(Schema::new(vec![Field::new(
                "val",
                DataType::Utf8,
                true,
            )])));
        let key_field = ctx.record_key_field().to_string();
        let ordering = ctx.record_context.ordering_field_names.clone();
        handler
            .prepare_required_schema(
                true,
                &[key_field],
                &ordering,
                &ctx.table_config,
                false,
                "EVENT_TIME_ORDERING",
            )
            .unwrap();
        ctx.schema_handler = handler;
        let mut reader = reader_with(false, None);
        reader.reader_context = Arc::new(ctx);

        let projection = reader
            .log_projection()
            .expect("a merge schema narrows the decode");
        assert!(
            projection.iter().any(|c| c == "Op"),
            "projection {projection:?} must keep the delete marker"
        );
    }

    /// The first file's block cannot be decoded, and its reads are delayed so that the walk of the
    /// second file, which holds the rollback, finishes first.
    #[tokio::test]
    async fn concurrent_walks_apply_a_later_files_rollback_in_order() {
        use crate::file_group::log_file::writer::write_log_block;
        use crate::storage::counting::CountingObjectStore;
        use object_store::{ObjectStoreExt, PutPayload};

        let data_instant = "20250101000001000";
        let rollback_instant = "20250101000002000";
        let first = ".fg-0_20250101000000000.log.1_0-1-1";
        let second = ".fg-0_20250101000000000.log.2_0-1-1";
        let data = write_log_block(
            BlockType::AvroData,
            HashMap::from([
                (BlockMetadataKey::InstantTime, data_instant.to_string()),
                (
                    BlockMetadataKey::Schema,
                    r#"{"type":"record","name":"r","fields":[{"name":"a","type":"int"}]}"#
                        .to_string(),
                ),
            ]),
            b"not an avro block",
        );
        let rollback = write_log_block(
            BlockType::Command,
            HashMap::from([
                (BlockMetadataKey::InstantTime, rollback_instant.to_string()),
                (
                    BlockMetadataKey::TargetInstantTime,
                    data_instant.to_string(),
                ),
                (
                    BlockMetadataKey::CommandBlockType,
                    (CommandBlock::Rollback as u32).to_string(),
                ),
            ]),
            b"",
        );
        let memory = object_store::memory::InMemory::new();
        for (name, bytes) in [(first, data), (second, rollback)] {
            memory
                .put(
                    &object_store::path::Path::from(format!("table/{name}")),
                    PutPayload::from(bytes),
                )
                .await
                .unwrap();
        }
        let (store, _) = CountingObjectStore::new(Arc::new(memory));
        store.delay_reads(first, std::time::Duration::from_millis(300));

        let mut reader = reader_with(false, None);
        reader.storage = Storage::new_with_object_store(
            url::Url::parse("memory:///table/").unwrap(),
            store,
            Arc::new(crate::config::HudiConfigs::empty()),
        );
        reader.log_file_paths = vec![first.to_string(), second.to_string()];
        reader.scan_internal(false).await.unwrap();
        assert_eq!(reader.total_log_files, 2);
        assert_eq!(reader.total_rollbacks, 1);
        assert!(
            !reader
                .valid_block_instants
                .iter()
                .any(|i| i == data_instant),
            "the rolled-back instant is not merged"
        );
    }

    fn a_row_filter_builder() -> crate::storage::RowFilterBuilder {
        Arc::new(|_, _| None)
    }

    /// The required schema is no substitute for the table schema: without a table schema the row
    /// filter is withheld.
    #[test]
    fn log_block_decoder_checks_parquet_blocks_against_the_table_schema() {
        let schema = |name: &str| {
            Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                name,
                arrow_schema::DataType::Utf8,
                true,
            )]))
        };
        let with_schemas = |table: Option<arrow_schema::SchemaRef>,
                            required: Option<arrow_schema::SchemaRef>| {
            let mut reader = reader_with(true, Some(a_row_filter_builder()));
            let mut ctx = (*reader.reader_context).clone();
            ctx.schema_handler.table_schema = table;
            ctx.schema_handler.required_schema = required;
            reader.reader_context = Arc::new(ctx);
            reader.block_decoder().repair_table_schema().cloned()
        };

        assert_eq!(
            with_schemas(Some(schema("table")), Some(schema("required"))),
            Some(schema("table"))
        );
        assert_eq!(with_schemas(None, Some(schema("required"))), None);
        assert_eq!(with_schemas(None, None), None);
    }
}
