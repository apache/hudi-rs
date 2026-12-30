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

//! Statistics of a file group read. Mirrors `org.apache.hudi.common.table.read.HoodieReadStats`.

/// Mutable accumulator for file group read statistics.
#[derive(Debug, Clone, Default)]
pub struct HoodieReadStats {
    pub num_inserts: u64,
    pub num_updates: u64,
    pub num_deletes: u64,
    pub total_log_read_time_us: u64,
    pub total_log_records: u64,
    pub total_log_files_compacted: u64,
    pub total_log_blocks: u64,
    pub total_corrupt_log_blocks: u64,
    pub total_rollback_blocks: u64,
    /// Merge columns left unread from the base file because the merge and the
    /// output do without them (the record key under a position-based merge).
    pub base_columns_skipped: u64,

    /// Wall us spent opening the base file. Its row groups are decoded later, while the merge
    /// pulls them, and that time is not counted.
    pub base_read_us: u64,
    /// Wall us spent reading log-block metadata + bytes off storage during the
    /// log scan Pass-1 (`BaseHoodieLogRecordReader::scan_internal`).
    pub log_block_read_us: u64,
    /// Wall us spent fetching the content of admitted log blocks (`fetch_window`). Zero when the
    /// header walk already held it, which counts in `log_block_read_us`.
    pub log_block_fetch_us: u64,
    /// Wall us spent decoding fetched log blocks into Arrow batches (`LogBlock::decode_fetched`).
    pub log_block_decode_us: u64,
    /// Wall us spent adding decoded records to the merge map (`process_data_block` and
    /// `process_delete_block`).
    pub merge_upsert_us: u64,
    /// Wall us spent fetching, decoding and upserting admitted log blocks. Includes the dispatch
    /// around the three, so it exceeds their sum.
    pub merge_insert_us: u64,
    /// Wall us spent merging base batches with the log records and draining the log-only inserts.
    pub final_merge_us: u64,
    /// Wall us spent projecting merged chunks to the output schema (`OutputConverter`).
    pub output_build_us: u64,
    /// Peak number of entries held in the merge map during the log scan.
    pub merge_map_peak_entries: u64,

    /// Whether the merge map spilled any entry to disk during the scan.
    pub merge_map_spilled: bool,
    /// Peak bytes that the merge map held in memory. A pinned source batch counts whole, because a
    /// share per row would understate what is resident.
    pub merge_map_peak_in_memory_bytes: u64,
}
