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

#![allow(unused_imports)]

//! Record buffers of the merge-on-read reader: the shared trait and its implementations.
//! Mirrors the Java package `org.apache.hudi.common.table.read.buffer`.

pub mod key_based;
pub mod loader;
pub mod position_based;
pub mod record_buffer;
pub mod record_positions;
pub mod row_extraction;
pub mod spillable_map;

pub use record_buffer::FileGroupRecordBuffer;
pub use spillable_map::{MergeMap, SpillableRecordMap};

use crate::Result;
use crate::file_group::log_file::log_block::LogBlock;
use crate::file_group::reader_v2::buffered_record::{BufferedRecord, DeleteRecord};
use crate::file_group::reader_v2::update_processor::UpdateStats;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

/// The type of merge buffer in use. Mirrors Java's `HoodieFileGroupRecordBuffer.BufferType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BufferType {
    /// Key-based merge: matches base rows to log records by record key.
    KeyBasedMerge,
    /// Position-based merge: matches base rows to log records by base-file row position.
    PositionBasedMerge,
    /// Unmerged: skips merge (not yet implemented).
    #[expect(
        dead_code,
        reason = "Java's `BufferType.UNMERGED`; the unmerged buffer is not yet implemented, so nothing constructs it"
    )]
    Unmerged,
}

/// A buffer that merges log records with base rows. Mirrors Java's
/// `HoodieFileGroupRecordBuffer`. Not `Sync`, because it can hold a `RecordBatchReader`.
pub trait HoodieFileGroupRecordBuffer: Send + std::fmt::Debug {
    /// Returns the buffer type.
    fn get_buffer_type(&self) -> BufferType;

    /// Buffers the records of a decoded data block, taking the content out of `block`.
    fn process_data_block(&mut self, block: &mut LogBlock) -> Result<()>;

    /// Merges one data record into the buffer under `key`: a record key, or a row position.
    fn process_next_data_record(&mut self, record: BufferedRecord, key: &str) -> Result<()>;

    /// Buffers the records of a decoded delete block, taking the content out of `block`.
    fn process_delete_block(&mut self, block: &mut LogBlock) -> Result<()>;

    /// Merges one deleted record into the buffer under `key`. Fails when the spill tier does.
    fn process_next_deleted_record(&mut self, delete_record: DeleteRecord, key: &str)
    -> Result<()>;

    /// Whether a log record with `record_key` is buffered.
    #[cfg(test)]
    fn contains_log_record(&self, record_key: &str) -> bool;

    /// Returns the number of records in the buffer.
    fn size(&self) -> usize;

    /// Returns the total number of log records processed.
    fn get_total_log_records(&self) -> u64;

    /// Stage stat (perf harness): peak number of entries the merge map
    /// held during the scan. Default 0 for buffers that don't track it.
    fn merge_map_peak_entries(&self) -> u64 {
        0
    }

    /// Whether the merge map spilled to disk during the scan.
    fn merge_map_spilled(&self) -> bool {
        false
    }

    /// Spill stat: peak bytes the buffer held in memory for the merge. Default 0.
    fn merge_map_peak_in_memory_bytes(&self) -> u64 {
        0
    }

    /// Bytes the buffer holds in memory at this moment, not the peak.
    #[cfg(test)]
    fn current_in_memory_bytes(&self) -> u64 {
        0
    }

    /// The insert, update and delete counts so far, read without consuming the buffer.
    fn update_stats_snapshot(&self) -> UpdateStats {
        UpdateStats::default()
    }

    /// Returns the underlying records map.
    fn get_log_records(&self) -> &MergeMap;

    /// Sets the reader schema, which is the first choice for the merged output's schema.
    #[cfg(test)]
    fn set_reader_schema(&mut self, schema: SchemaRef);

    /// Sets the base file source of the row-at-a-time merge, which is pulled batch by batch.
    fn set_base_file_source(&mut self, source: Box<dyn arrow_array::RecordBatchReader + Send>);

    /// Wraps `batches` in a reader for [`Self::set_base_file_source`]. Mirrors Java's
    /// `setBaseFileIterator`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Java's pull-style merge, where the buffer owns the base file iterator, which only the buffer tests use"
        )
    )]
    fn set_base_file_iterator(&mut self, batches: Vec<RecordBatch>) {
        let schema = batches
            .first()
            .map(|b| b.schema())
            .unwrap_or_else(|| std::sync::Arc::new(arrow_schema::Schema::empty()));
        let iter = arrow_array::RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
        self.set_base_file_source(Box::new(iter));
    }

    /// Copies the survivors of sparsely used source batches, so that those batches are freed.
    /// Called once, between the log scan and the drain.
    fn compact_pinned_batches(&mut self) -> Result<()> {
        Ok(())
    }

    /// Whether another merged record exists. Mirrors Java's `hasNext()`.
    fn has_next(&mut self) -> Result<bool>;

    /// Returns the next merged record. Mirrors Java's `next()`.
    fn next(&mut self) -> Option<BufferedRecord>;

    /// Consumes the buffer and returns the merged output with its update counts.
    fn merge_and_collect_with_stats(self: Box<Self>) -> Result<(RecordBatch, UpdateStats)>;

    /// [`Self::merge_and_collect_with_stats`] without the counts.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "convenience over `merge_and_collect_with_stats` for the pull-style merge; only the buffer tests call it"
        )
    )]
    fn merge_and_collect(self: Box<Self>) -> Result<RecordBatch> {
        self.merge_and_collect_with_stats().map(|(batch, _)| batch)
    }

    /// Pulls the next non-empty base batch from the buffer's own source and merges it.
    /// `Ok(None)` means that the source has ended.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "pulls from the base source set by `set_base_file_iterator`; only the buffer tests call it"
        )
    )]
    fn next_merged_base_batch(&mut self, target_schema: &SchemaRef) -> Result<Option<RecordBatch>>;

    /// Merges one base batch, supplied by the caller, against the log records.
    /// `Ok(None)` or an empty batch means it contributed no rows, not that the base has ended.
    fn merge_base_batch(
        &mut self,
        base: &RecordBatch,
        target_schema: &SchemaRef,
    ) -> Result<Option<RecordBatch>>;

    /// Returns the next chunk, at most `DEFAULT_BATCH_SIZE` rows, of the log records that no
    /// base row matched. Call it until `Ok(None)`, or the remaining rows are lost.
    fn drain_log_only_inserts(&mut self, target_schema: &SchemaRef) -> Result<Option<RecordBatch>>;

    /// Columns of `merge_schema` that the merge does not need from the base file, once the logs
    /// are scanned. The reader may leave them unread and fill them in.
    fn base_columns_unneeded(&mut self, merge_schema: &SchemaRef) -> Result<Vec<String>> {
        let _ = merge_schema;
        Ok(Vec::new())
    }

    /// Whether base batches are merged by row position as a whole, once the logs are scanned,
    /// so that the base may be read in larger batches.
    fn merges_base_by_position(&mut self, merge_schema: &SchemaRef) -> Result<bool> {
        let _ = merge_schema;
        Ok(false)
    }
}
