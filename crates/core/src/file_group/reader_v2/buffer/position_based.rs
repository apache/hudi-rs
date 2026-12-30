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

//! Record buffer that matches base rows to log records by row position in the base file.
//! Mirrors Java's `PositionBasedFileGroupRecordBuffer`, wrapping the key-based buffer.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_buffer::BooleanBufferBuilder;
use arrow_schema::{DataType, SchemaRef};

use crate::Result;
use crate::error::CoreError;
use crate::file_group::log_file::content::PARTIAL_UPDATE_SCHEMA_KEY;
use crate::file_group::log_file::log_block::{LogBlock, LogBlockContent};
use crate::file_group::reader_v2::buffer::key_based::{BaseMatch, KeyBasedFileGroupRecordBuffer};
use crate::file_group::reader_v2::buffer::record_positions::{
    base_row_position_array, decode_record_positions,
};
use crate::file_group::reader_v2::buffer::row_extraction::{
    reconcile_batch_to_schema, records_to_batch,
};
use crate::file_group::reader_v2::buffer::spillable_map::{SpillConfig, SpillableRecordMap};
use crate::file_group::reader_v2::buffer::{BufferType, HoodieFileGroupRecordBuffer};
use crate::file_group::reader_v2::buffered_record::{BufferedRecord, DeleteRecord, OrderingValue};
use crate::file_group::reader_v2::delete_context::{DeleteContext, built_in_delete_column};
use crate::file_group::reader_v2::merge_iterator::DEFAULT_BATCH_SIZE;
use crate::file_group::reader_v2::reader_context::ReaderContext;
use crate::file_group::reader_v2::update_processor::UpdateStats;
use crate::util::arrow::nested_column;

/// Merges by base-file row position through a wrapped [`KeyBasedFileGroupRecordBuffer`], and
/// falls back to merging by record key when a block's positions cannot be used.
#[derive(Debug)]
pub struct PositionBasedFileGroupRecordBuffer {
    /// Holds the record map and the merge kernels. The map is keyed by position until a
    /// fallback, and by record key after it.
    inner: KeyBasedFileGroupRecordBuffer,
    /// Commit time of the base file. A block's positions hold only when its
    /// `BASE_FILE_INSTANT_TIME_OF_RECORD_POSITIONS` header equals it.
    base_file_instant_time: String,
    /// Whether the merge is still by position. The first fallback clears it for good.
    should_use_position: bool,
    /// Java's strategy for deletes that have a position but no record key. Nothing sets it.
    needs_hybrid_strategy: bool,
    /// The deletes of [`needs_hybrid_strategy`](Self::needs_hybrid_strategy), by position.
    /// Always empty.
    hybrid_deletes: HashMap<u64, BufferedRecord>,
    /// The vectorized merge's state while it applies; `None` once the buffer
    /// merges through the record map.
    vectorized: Option<VectorizedPositionMerge>,
}

/// Log blocks kept for the vectorized merge, and the position list built from them.
#[derive(Debug)]
struct VectorizedPositionMerge {
    blocks: Vec<PositionMergeBlock>,
    index: Option<PositionMergeIndex>,
    /// Bytes kept: the log batches, [`POSITION_MERGE_ENTRY_BYTES`] per record, the copied
    /// ordering values and, once the index is built, the reconciled copies.
    bytes: usize,
    /// The merge map's memory budget, or its hard cap when that is lower. Kept blocks cannot
    /// spill, so past it they go to the record map.
    budget: u64,
}

/// Estimated bytes that [`reconcile_batch_to_schema`] copies: the columns of `batch` whose
/// type differs from `target`'s. A number written as text takes up to 40 characters.
fn reconcile_copy_bytes(batch: &RecordBatch, target: &arrow_schema::Schema) -> usize {
    let schema = batch.schema();
    target
        .fields()
        .iter()
        .filter_map(|field| {
            let (i, source) = schema.column_with_name(field.name())?;
            (source.data_type() != field.data_type()).then(|| {
                let column = batch.column(i);
                match (field.data_type(), source.data_type().primitive_width()) {
                    (target, _) if target.primitive_width().is_some() => {
                        column.len() * target.primitive_width().unwrap_or_default()
                    }
                    (arrow_schema::DataType::Utf8 | arrow_schema::DataType::LargeUtf8, Some(_)) => {
                        column.len() * (8 + 40)
                    }
                    _ => column.get_array_memory_size(),
                }
            })
        })
        .sum()
}

/// Bytes charged for each kept log record on top of its batch: its position, and twice its
/// entry in the position list, for the time in which the list is built.
const POSITION_MERGE_ENTRY_BYTES: usize = std::mem::size_of::<u64>()
    + 2 * std::mem::size_of::<(u64, (PositionMergeSlot, Option<OrderingValue>))>();

/// Heap bytes of the event-time ordering values that the position list copies out of a
/// block: string values, and the elements of composite ones.
fn owned_ordering_bytes(block: &PositionMergeBlock, ordering_fields: &[String]) -> usize {
    let composite = if ordering_fields.len() > 1 {
        ordering_fields.len() * std::mem::size_of::<OrderingValue>()
    } else {
        0
    };
    match block {
        PositionMergeBlock::Data { batches, .. } => batches
            .iter()
            .map(|batch| {
                let strings: usize = ordering_fields
                    .iter()
                    .filter_map(|field| nested_column(batch, field).ok().flatten())
                    .map(|column| string_value_bytes(column.as_ref()))
                    .sum();
                strings + batch.num_rows() * composite
            })
            .sum(),
        PositionMergeBlock::Delete { batches, .. } => batches
            .iter()
            .map(|(batch, _)| {
                let strings = if batch.num_columns() > 2 {
                    string_value_bytes(batch.column(2).as_ref())
                } else {
                    0
                };
                strings + batch.num_rows() * composite
            })
            .sum(),
    }
}

/// Bytes of the string values in a column, nested ones included; 0 without strings.
fn string_value_bytes(column: &dyn Array) -> usize {
    match column.data_type() {
        DataType::Utf8 => {
            let offsets = column.as_string::<i32>().value_offsets();
            (offsets[offsets.len() - 1] - offsets[0]) as usize
        }
        DataType::LargeUtf8 => {
            let offsets = column.as_string::<i64>().value_offsets();
            (offsets[offsets.len() - 1] - offsets[0]) as usize
        }
        DataType::Struct(_) => column
            .as_struct()
            .columns()
            .iter()
            .map(|child| string_value_bytes(child.as_ref()))
            .sum(),
        DataType::Union(fields, _) => {
            let union = column.as_union();
            fields
                .iter()
                .map(|(type_id, _)| string_value_bytes(union.child(type_id).as_ref()))
                .sum()
        }
        DataType::List(_) => string_value_bytes(column.as_list::<i32>().values().as_ref()),
        _ => 0,
    }
}

/// One log block as it arrived, with its validated record positions.
#[derive(Debug)]
enum PositionMergeBlock {
    Data {
        positions: Vec<u64>,
        batches: Vec<RecordBatch>,
    },
    Delete {
        positions: Vec<u64>,
        batches: Vec<(RecordBatch, String)>,
    },
}

/// What the newest log record at a position does to the base row there.
#[derive(Clone, Copy, Debug)]
enum PositionMergeSlot {
    /// Replace it with row `row` of `PositionMergeIndex::data[batch]`.
    Update { batch: u32, row: u32 },
    /// Remove it.
    Delete,
}

/// The kept log blocks folded into one list, sorted by position.
#[derive(Debug)]
struct PositionMergeIndex {
    entries: Vec<(u64, PositionMergeSlot)>,
    /// Whether entry `i` met its base row; an update that never did is emitted
    /// on its own when the base is exhausted, as the record map would.
    consumed: Vec<bool>,
    /// The log data batches, reconciled to the merge schema.
    data: Vec<RecordBatch>,
    /// Under event-time ordering, each entry's ordering value (aligned with
    /// `entries`); empty under commit-time ordering, which never compares.
    orderings: Vec<Option<OrderingValue>>,
    /// The next entry the drain of unmatched updates looks at.
    drain_from: usize,
    /// Counts for the read's update statistics, as the record map keeps them.
    stats: UpdateStats,
}

impl PositionBasedFileGroupRecordBuffer {
    /// Creates the buffer. `base_file_instant_time` is the commit time of the slice's base file,
    /// which a block has to name for its positions to be used.
    pub fn new(
        reader_context: Arc<ReaderContext>,
        merge_mode: String,
        emit_delete: bool,
        base_file_instant_time: String,
    ) -> Result<Self> {
        let mut inner =
            KeyBasedFileGroupRecordBuffer::new(reader_context, merge_mode, emit_delete)?;
        inner.position_filter = Some(roaring::RoaringTreemap::new());
        let vectorized = if vectorized_merge_applies(&inner, emit_delete) {
            let spill = SpillConfig::from_config(&inner.reader_context.hoodie_reader_config)?;
            let budget = spill
                .max_peak_in_memory_size
                .map_or(spill.max_in_memory_size, |cap| {
                    cap.min(spill.max_in_memory_size)
                });
            Some(VectorizedPositionMerge {
                blocks: Vec::new(),
                index: None,
                bytes: 0,
                budget,
            })
        } else {
            None
        };
        Ok(Self {
            inner,
            base_file_instant_time,
            should_use_position: true,
            needs_hybrid_strategy: false,
            hybrid_deletes: HashMap::new(),
            vectorized,
        })
    }

    /// The map key of a position: its decimal string.
    fn position_key(position: u64) -> String {
        position.to_string()
    }

    /// Record that `position` has a buffered log record, so the merge kernel
    /// looks base rows at that position up in the merge map.
    fn note_position(&mut self, position: u64) {
        if let Some(filter) = self.inner.position_filter.as_mut() {
            filter.insert(position);
        }
    }

    /// [`Self::note_position`] for a key from outside the block loops. A key that is not a
    /// position drops the filter, so that every base row is looked up.
    fn note_position_key(&mut self, key: &str) {
        if !self.should_use_position {
            return;
        }
        match key.parse::<u64>() {
            Ok(position) => self.note_position(position),
            Err(_) => self.inner.position_filter = None,
        }
    }

    /// Buffer a data block's records in the record map, keyed by position.
    fn ingest_data_records(&mut self, positions: &[u64], batches: Vec<RecordBatch>) -> Result<()> {
        let mut pos_idx = 0usize;
        for batch in batches {
            let batch = Arc::new(batch);
            // The owned `records` end both borrows of `inner` before the `&mut` calls below.
            let records = self
                .inner
                .record_context
                .batch_to_buffered_records(&batch, self.inner.base.delete_context.as_ref())?;
            // Positions are ascending, and writers sort a block's records by position, so the n-th
            // position belongs to the n-th record.
            for (_record_key, record) in records {
                let position = positions[pos_idx];
                pos_idx += 1;
                self.note_position(position);
                self.inner
                    .process_next_data_record(record, &Self::position_key(position))?;
            }
        }
        Ok(())
    }

    /// Buffer a delete block's records in the record map, keyed by position.
    fn ingest_delete_records(
        &mut self,
        positions: &[u64],
        batches: Vec<(RecordBatch, String)>,
    ) -> Result<()> {
        let mut pos_idx = 0usize;
        for (batch, _inst) in batches {
            let delete_entries = self
                .inner
                .record_context
                .delete_batch_to_keys_with_ordering(&batch)?;
            // Same ascending-order index-zip invariant as for data records.
            for (record_key, ordering_value) in delete_entries {
                let position = positions[pos_idx];
                pos_idx += 1;
                // Keyed by position; the delete keeps its record key for a later fallback.
                let delete_record = DeleteRecord {
                    record_key,
                    ordering_value,
                };
                self.note_position(position);
                self.inner
                    .process_next_deleted_record(delete_record, &Self::position_key(position))?;
            }
        }
        Ok(())
    }

    /// Keeps a block for the vectorized merge while that applies and fits the budget, and
    /// otherwise buffers it in the record map.
    fn keep_or_ingest(&mut self, block: PositionMergeBlock, bytes: usize) -> Result<()> {
        let ordering_bytes = if self.vectorized.is_some()
            && self.inner.base.record_merge_mode == "EVENT_TIME_ORDERING"
        {
            owned_ordering_bytes(&block, &self.inner.record_context.ordering_field_names)
        } else {
            0
        };
        if let Some(vectorized) = self.vectorized.as_mut() {
            let records = match &block {
                PositionMergeBlock::Data { positions, .. }
                | PositionMergeBlock::Delete { positions, .. } => positions.len(),
            };
            vectorized.bytes += bytes + records * POSITION_MERGE_ENTRY_BYTES + ordering_bytes;
            vectorized.blocks.push(block);
            if vectorized.bytes as u64 > vectorized.budget {
                self.leave_position_merge()?;
            }
            return Ok(());
        }
        match block {
            PositionMergeBlock::Data { positions, batches } => {
                self.ingest_data_records(&positions, batches)
            }
            PositionMergeBlock::Delete { positions, batches } => {
                self.ingest_delete_records(&positions, batches)
            }
        }
    }

    /// Leaves the vectorized merge by replaying the kept blocks into the record map, in arrival
    /// order. An error once the position list is built, because the blocks are gone by then.
    fn leave_position_merge(&mut self) -> Result<()> {
        let Some(vectorized) = self.vectorized.take() else {
            return Ok(());
        };
        if vectorized.index.is_some() {
            return Err(CoreError::ReadFileSliceError(
                "internal: the vectorized position-based merge was left after its position list was built"
                    .to_string(),
            ));
        }
        for block in vectorized.blocks {
            match block {
                PositionMergeBlock::Data { positions, batches } => {
                    self.ingest_data_records(&positions, batches)?
                }
                PositionMergeBlock::Delete { positions, batches } => {
                    self.ingest_delete_records(&positions, batches)?
                }
            }
        }
        Ok(())
    }

    /// Folds the kept blocks into the position list, once. Returns `false`, after leaving the
    /// vectorized merge, when a block lacks a merge column or the copies exceed the budget.
    fn build_position_merge_index(&mut self, target_schema: &SchemaRef) -> Result<bool> {
        let Some(vectorized) = self.vectorized.as_ref() else {
            return Ok(false);
        };
        if vectorized.index.is_some() {
            return Ok(true);
        }
        let complete = vectorized.blocks.iter().all(|block| match block {
            PositionMergeBlock::Data { batches, .. } => batches.iter().all(|b| {
                let schema = b.schema();
                target_schema
                    .fields()
                    .iter()
                    .all(|f| schema.column_with_name(f.name()).is_some())
            }),
            PositionMergeBlock::Delete { .. } => true,
        });
        // The position list holds each data batch reconciled to the merge
        // schema; a batch that needs a cast is a second copy beside the kept one.
        let copies: usize = vectorized
            .blocks
            .iter()
            .map(|block| match block {
                PositionMergeBlock::Data { batches, .. } => batches
                    .iter()
                    .map(|b| reconcile_copy_bytes(b, target_schema))
                    .sum(),
                PositionMergeBlock::Delete { .. } => 0,
            })
            .sum();
        if !complete || (vectorized.bytes + copies) as u64 > vectorized.budget {
            self.leave_position_merge()?;
            return Ok(false);
        }
        let vectorized = self.vectorized.as_mut().expect("checked above");
        vectorized.bytes += copies;
        let total: usize = vectorized
            .blocks
            .iter()
            .map(|b| match b {
                PositionMergeBlock::Data { positions, .. }
                | PositionMergeBlock::Delete { positions, .. } => positions.len(),
            })
            .sum();
        let event_time = self.inner.base.record_merge_mode == "EVENT_TIME_ORDERING";
        let record_context = &self.inner.record_context;
        let delete_context = self.inner.base.delete_context.as_ref();
        let mut slots: HashMap<u64, (PositionMergeSlot, Option<OrderingValue>)> =
            HashMap::with_capacity(total);
        let mut data: Vec<RecordBatch> = Vec::new();
        for block in &vectorized.blocks {
            match block {
                PositionMergeBlock::Data { positions, batches } => {
                    let mut pos_idx = 0usize;
                    for batch in batches {
                        let deleted = built_in_delete_column(batch, delete_context);
                        let orderings = if event_time {
                            Some(record_context.ordering_accessor(batch)?)
                        } else {
                            None
                        };
                        let batch_idx = data.len() as u32;
                        data.push(reconcile_batch_to_schema(batch, target_schema)?);
                        for row in 0..batch.num_rows() {
                            let slot = match &deleted {
                                Some(mask) if mask.is_valid(row) && mask.value(row) => {
                                    PositionMergeSlot::Delete
                                }
                                _ => PositionMergeSlot::Update {
                                    batch: batch_idx,
                                    row: row as u32,
                                },
                            };
                            let ordering = orderings.as_ref().and_then(|o| o.value_at(row));
                            fold_slot(
                                &mut slots,
                                positions[pos_idx],
                                slot,
                                ordering,
                                event_time,
                                LogSource::DataBlock,
                            );
                            pos_idx += 1;
                        }
                    }
                }
                PositionMergeBlock::Delete { positions, batches } => {
                    if event_time {
                        let mut pos_idx = 0usize;
                        for (batch, _) in batches {
                            for (_, ordering) in
                                record_context.delete_batch_to_keys_with_ordering(batch)?
                            {
                                fold_slot(
                                    &mut slots,
                                    positions[pos_idx],
                                    PositionMergeSlot::Delete,
                                    ordering,
                                    true,
                                    LogSource::DeleteBlock,
                                );
                                pos_idx += 1;
                            }
                        }
                    } else {
                        for &position in positions {
                            slots.insert(position, (PositionMergeSlot::Delete, None));
                        }
                    }
                }
            }
        }
        let mut folded: Vec<(u64, (PositionMergeSlot, Option<OrderingValue>))> =
            slots.into_iter().collect();
        folded.sort_unstable_by_key(|(position, _)| *position);
        let mut entries: Vec<(u64, PositionMergeSlot)> = Vec::with_capacity(folded.len());
        let mut orderings: Vec<Option<OrderingValue>> = if event_time {
            Vec::with_capacity(folded.len())
        } else {
            Vec::new()
        };
        for (position, (slot, ordering)) in folded {
            entries.push((position, slot));
            if event_time {
                orderings.push(ordering);
            }
        }
        let consumed = vec![false; entries.len()];
        vectorized.blocks.clear();
        vectorized.index = Some(PositionMergeIndex {
            entries,
            consumed,
            data,
            orderings,
            drain_from: 0,
            stats: UpdateStats::default(),
        });
        Ok(true)
    }

    /// Merge one base batch by position: mask out the rows the position list
    /// names and append the log rows that replace them.
    fn vectorized_position_merge(
        &mut self,
        base: &RecordBatch,
        target_schema: &SchemaRef,
    ) -> Result<Option<RecordBatch>> {
        let num_rows = base.num_rows();
        if num_rows == 0 {
            return Ok(None);
        }
        let positions = base_row_position_array(base)?;
        let event_time = self.inner.base.record_merge_mode == "EVENT_TIME_ORDERING";
        let mut base_orderings = None;
        let index = self
            .vectorized
            .as_mut()
            .and_then(|d| d.index.as_mut())
            .expect("the vectorized index is built before the base is merged");
        let values = positions.values();
        let mut ascending = None;
        let (lo, hi) = match (
            arrow::compute::min(positions),
            arrow::compute::max(positions),
        ) {
            (Some(lo), Some(hi)) => (lo.max(0) as u64, hi.max(0) as u64),
            _ => (0, 0),
        };
        let mut keep: Option<BooleanBufferBuilder> = None;
        let mut picks: Vec<(usize, usize)> = Vec::new();
        let start = index.entries.partition_point(|(p, _)| *p < lo);
        for i in start..index.entries.len() {
            let (position, slot) = index.entries[i];
            if position > hi {
                break;
            }
            let wanted = position as i64;
            let ascending = *ascending.get_or_insert_with(|| {
                positions.null_count() == 0 && values.windows(2).all(|w| w[0] <= w[1])
            });
            let row = if ascending {
                values.binary_search(&wanted).ok()
            } else {
                (0..num_rows).find(|&r| positions.is_valid(r) && values[r] == wanted)
            };
            let Some(row) = row else {
                continue;
            };
            if event_time && base_orderings.is_none() {
                base_orderings = Some(self.inner.record_context.ordering_accessor(base)?);
            }
            if let Some(base_orderings) = &base_orderings
                && !log_beats_base(slot, &index.orderings[i], &base_orderings.value_at(row))
            {
                // The base row is newer: it stays, and the log record is spent
                // (the record map would have removed it on this match).
                index.consumed[i] = true;
                index.stats.num_updates += 1;
                continue;
            }
            let mask = keep.get_or_insert_with(|| {
                let mut b = BooleanBufferBuilder::new(num_rows);
                b.append_n(num_rows, true);
                b
            });
            mask.set_bit(row, false);
            index.consumed[i] = true;
            match slot {
                PositionMergeSlot::Update { batch, row } => {
                    index.stats.num_updates += 1;
                    picks.push((batch as usize, row as usize));
                }
                PositionMergeSlot::Delete => index.stats.num_deletes += 1,
            }
        }
        let Some(mut keep) = keep else {
            return Ok(Some(if base.schema() == *target_schema {
                base.clone()
            } else {
                reconcile_batch_to_schema(base, target_schema)?
            }));
        };
        let mask = BooleanArray::new(keep.finish(), None);
        let kept = arrow::compute::filter_record_batch(base, &mask).map_err(|e| {
            CoreError::ReadFileSliceError(format!(
                "vectorized position-based merge: filter failed: {e}"
            ))
        })?;
        let kept = reconcile_batch_to_schema(&kept, target_schema)?;
        if picks.is_empty() {
            return Ok(Some(kept));
        }
        let updates = gather(&index.data, &picks)?;
        arrow::compute::concat_batches(target_schema, [&kept, &updates])
            .map(Some)
            .map_err(|e| {
                CoreError::ReadFileSliceError(format!(
                    "vectorized position-based merge: concat failed: {e}"
                ))
            })
    }

    /// Returns the next chunk, at most [`DEFAULT_BATCH_SIZE`] rows, of the updates that matched
    /// no base row.
    fn drain_position_merge(&mut self, target_schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        if self.vectorized.as_ref().is_some_and(|d| d.index.is_none()) {
            self.build_position_merge_index(target_schema)?;
        }
        let Some(index) = self.vectorized.as_mut().and_then(|d| d.index.as_mut()) else {
            return self.inner.drain_log_only_inserts(target_schema);
        };
        let mut picks: Vec<(usize, usize)> = Vec::new();
        while index.drain_from < index.entries.len() && picks.len() < DEFAULT_BATCH_SIZE {
            let i = index.drain_from;
            index.drain_from += 1;
            if let (_, PositionMergeSlot::Update { batch, row }) = index.entries[i]
                && !index.consumed[i]
            {
                picks.push((batch as usize, row as usize));
            }
        }
        index.stats.num_inserts += picks.len() as u64;
        if picks.is_empty() {
            return Ok(None);
        }
        gather(&index.data, &picks).map(Some)
    }

    /// Log records kept for the vectorized merge.
    fn position_merge_record_count(&self) -> usize {
        match &self.vectorized {
            Some(VectorizedPositionMerge {
                index: Some(index), ..
            }) => index.entries.len(),
            Some(VectorizedPositionMerge { blocks, .. }) => blocks
                .iter()
                .map(|b| match b {
                    PositionMergeBlock::Data { positions, .. }
                    | PositionMergeBlock::Delete { positions, .. } => positions.len(),
                })
                .sum(),
            None => 0,
        }
    }

    /// Bytes held for the vectorized merge, which the record map does not count.
    fn position_merge_bytes(&self) -> u64 {
        self.vectorized.as_ref().map_or(0, |v| v.bytes as u64)
    }

    /// Returns the block's record positions, or `None` when they cannot be used with this base
    /// file. Mirrors Java's `extractRecordPositions`.
    fn extract_positions(&self, block: &LogBlock) -> Result<Option<Vec<u64>>> {
        match block.base_file_instant_time_of_positions() {
            Some(t) if !t.is_empty() && t == self.base_file_instant_time => {}
            _ => {
                log::debug!(
                    "[PositionBasedBuffer] falling back: block base-file instant of positions \
                     absent or != {}",
                    self.base_file_instant_time,
                );
                return Ok(None);
            }
        }
        match block.record_positions_header() {
            Some(encoded) if !encoded.is_empty() => {
                let positions = decode_record_positions(encoded)?;
                if positions.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(positions))
                }
            }
            _ => Ok(None),
        }
    }

    /// Switches to merging by record key for good, and re-keys the buffered records.
    /// Mirrors Java's `fallbackToKeyBasedBuffer`.
    fn fallback_to_key_based(&mut self) -> Result<()> {
        if !self.should_use_position {
            return Ok(());
        }
        self.should_use_position = false;
        self.inner.position_filter = None;

        // After a spill a data record's `record_key` is the position string, so its key is read
        // from the row. A delete has no row, but the spill tier keeps its real key.
        let fresh = SpillableRecordMap::with_config(SpillConfig::from_config(
            &self.inner.reader_context.hoodie_reader_config,
        )?);
        let old = std::mem::replace(&mut self.inner.base.records, fresh);
        for entry in old.drain_iter() {
            let mut record = entry?;
            if let Some(row) = record.get_record() {
                let keys = self.inner.record_context.get_record_keys(&row)?;
                let key = keys[0].clone();
                record.record_key = key.clone();
                self.reinsert_rekeyed(key, record)?;
            } else if !record.record_key.is_empty() {
                let key = record.record_key.clone();
                self.reinsert_rekeyed(key, record)?;
            } else if record.is_delete() {
                return Err(CoreError::Unsupported(
                    "position-based merge fallback encountered a delete record without a record \
                     key (Java's hybrid position-only-delete strategy). hudi-rs delete blocks \
                     always carry record keys, so this path is unexpected."
                        .to_string(),
                ));
            }
            // Nothing else gets here: a record without a row is a delete.
        }
        log::debug!(
            "[PositionBasedBuffer] fell back to key-based merge; re-keyed {} record(s)",
            self.inner.base.records.len(),
        );
        Ok(())
    }

    /// Inserts a record under its record key during a fallback. A key that is already present
    /// is an error, because overwriting it would drop a committed update.
    fn reinsert_rekeyed(&mut self, key: String, record: BufferedRecord) -> Result<()> {
        if self.inner.base.records.contains_key(&key)? {
            return Err(CoreError::ReadFileSliceError(format!(
                "position-based merge fell back to key-based, but record key '{key}' occupies \
                 more than one position in the base file, so re-keying would discard one of the \
                 log records buffered for it. Merging by key cannot say which base row each \
                 belongs to. Compact this file group, or read it with \
                 hoodie.merge.use.record.positions=false to merge by key from the start."
            )));
        }
        self.inner.base.records.insert(key, record)
    }

    /// Which matching mode the base scan should use right now.
    fn base_match(&self) -> BaseMatch {
        if self.should_use_position {
            BaseMatch::Position
        } else {
            BaseMatch::RecordKey
        }
    }

    /// One row-at-a-time step over the base rows, then over the log-only records. Mirrors Java's
    /// `hasNextBaseRecord` and `doHasNextFallbackBaseRecord`.
    fn do_has_next_position(&mut self) -> Result<bool> {
        let base_match = self.base_match();
        while let Some((base_batch, row_idx)) = self.inner.base.next_base_row()? {
            if self.needs_hybrid_strategy && self.apply_hybrid_delete(&base_batch, row_idx)? {
                // A position-only delete applied to this base row: drop it.
                continue;
            }
            if self
                .inner
                .has_next_base_record_at(&base_batch, row_idx, base_match)?
            {
                return Ok(true);
            }
        }
        self.inner.base.has_next_log_record()
    }

    /// Whether a retained position-only delete removes this base row, along with its key-based
    /// entry. Mirrors Java's `doHasNextFallbackBaseRecord`.
    fn apply_hybrid_delete(
        &mut self,
        base_batch: &Arc<RecordBatch>,
        row_idx: usize,
    ) -> Result<bool> {
        let pos = position_at(base_batch, row_idx)?;
        if self.hybrid_deletes.remove(&pos).is_some() {
            let row = base_batch.slice(row_idx, 1);
            let keys = self.inner.record_context.get_record_keys(&row)?;
            let _ = self.inner.base.records.remove(&keys[0])?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Merges base rows one at a time under the hybrid strategy, up to one output batch.
    fn next_hybrid_base_batch(&mut self, target_schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        let mut records: Vec<BufferedRecord> = Vec::new();
        while records.len() < DEFAULT_BATCH_SIZE {
            let Some((base_batch, row_idx)) = self.inner.base.next_base_row()? else {
                break;
            };
            if self.apply_hybrid_delete(&base_batch, row_idx)? {
                continue;
            }
            if self
                .inner
                .has_next_base_record_at(&base_batch, row_idx, BaseMatch::RecordKey)?
                && let Some(record) = self.inner.base.next_record.take()
            {
                records.push(record);
            }
        }
        if records.is_empty() {
            return Ok(None);
        }
        let batch = records_to_batch(records, target_schema.clone())?;
        if batch.num_rows() == 0 {
            Ok(None)
        } else {
            Ok(Some(batch))
        }
    }
}

/// Whether every log record applies whole or not at all, decided without the full rows.
/// Any other merge goes through the record map.
fn vectorized_merge_applies(inner: &KeyBasedFileGroupRecordBuffer, emit_delete: bool) -> bool {
    let delete_markers_ok =
        inner.base.delete_context.as_ref().is_none_or(|ctx| {
            ctx.custom_delete_marker.is_none() && ctx.hoodie_operation_pos.is_none()
        });
    !emit_delete
        && matches!(
            inner.base.record_merge_mode.as_str(),
            "COMMIT_TIME_ORDERING" | "EVENT_TIME_ORDERING"
        )
        && !inner.has_partial_update_rules()
        && delete_markers_ok
}

/// The kind of log block a record came from. Under event-time ordering the two kinds fold by
/// different rules.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LogSource {
    DataBlock,
    DeleteBlock,
}

/// Folds one log record into the position list. Under event-time ordering it has to decide
/// as `EventTimeRecordMerger` does.
fn fold_slot(
    slots: &mut HashMap<u64, (PositionMergeSlot, Option<OrderingValue>)>,
    position: u64,
    slot: PositionMergeSlot,
    ordering: Option<OrderingValue>,
    event_time: bool,
    source: LogSource,
) {
    match slots.entry(position) {
        std::collections::hash_map::Entry::Vacant(e) => {
            e.insert((slot, ordering));
        }
        std::collections::hash_map::Entry::Occupied(mut e) => {
            let (old_slot, old_ordering) = e.get();
            if !event_time || newer_log_wins(*old_slot, old_ordering, slot, &ordering, source) {
                e.insert((slot, ordering));
            }
        }
    }
}

/// Whether a newer log record replaces an older one at the same position under
/// event-time ordering.
fn newer_log_wins(
    old_slot: PositionMergeSlot,
    old_ordering: &Option<OrderingValue>,
    new_slot: PositionMergeSlot,
    new_ordering: &Option<OrderingValue>,
    source: LogSource,
) -> bool {
    let old_is_commit_time_delete =
        matches!(old_slot, PositionMergeSlot::Delete) && is_default_ordering(old_ordering);
    match source {
        // The rule of `EventTimeRecordMerger::delta_merge_delete`.
        LogSource::DeleteBlock => {
            if old_is_commit_time_delete {
                return false;
            }
            is_default_ordering(new_ordering)
                || !matches!((new_ordering, old_ordering),
                    (Some(d), Some(o)) if d.is_same_class(o) && o > d)
        }
        // The rule of `should_keep_newer_record`.
        LogSource::DataBlock => {
            let new_is_commit_time_delete =
                matches!(new_slot, PositionMergeSlot::Delete) && is_default_ordering(new_ordering);
            if new_is_commit_time_delete || old_is_commit_time_delete {
                return true;
            }
            match (new_ordering, old_ordering) {
                (Some(n), Some(o)) => !n.is_same_class(o) || n >= o,
                _ => true,
            }
        }
    }
}

/// Whether the folded log record beats its base row under event-time ordering. Has to agree
/// with `pick_winner`.
fn log_beats_base(
    slot: PositionMergeSlot,
    log_ordering: &Option<OrderingValue>,
    base_ordering: &Option<OrderingValue>,
) -> bool {
    match slot {
        PositionMergeSlot::Delete => !matches!((log_ordering, base_ordering),
            (Some(d), Some(b)) if !d.is_default() && d.is_same_class(b) && b > d),
        PositionMergeSlot::Update { .. } => match (log_ordering, base_ordering) {
            (Some(l), Some(b)) => !l.is_same_class(b) || l >= b,
            _ => true,
        },
    }
}

/// `None` or the null-coerced default: the natural-order ordering value.
fn is_default_ordering(ordering: &Option<OrderingValue>) -> bool {
    ordering.as_ref().is_none_or(|o| o.is_default())
}

/// Gather rows `(batch, row)` of `data` into one batch, in that order.
fn gather(data: &[RecordBatch], picks: &[(usize, usize)]) -> Result<RecordBatch> {
    // Arrow visits every input batch per output column, so a sparse gather passes only the
    // batches it uses.
    let compact_picks;
    let (refs, picks) = if data.len() >= 8 && !picks.is_empty() && picks.len() <= data.len() / 2 {
        let mut refs = Vec::with_capacity(picks.len());
        let mut source_slots = vec![usize::MAX; data.len()];
        compact_picks = picks
            .iter()
            .map(|&(source, row)| {
                let slot = &mut source_slots[source];
                if *slot == usize::MAX {
                    *slot = refs.len();
                    refs.push(&data[source]);
                }
                (*slot, row)
            })
            .collect::<Vec<_>>();
        (refs, compact_picks.as_slice())
    } else {
        (data.iter().collect(), picks)
    };
    arrow_select::interleave::interleave_record_batch(&refs, picks).map_err(|e| {
        CoreError::ReadFileSliceError(format!(
            "vectorized position-based merge: gather failed: {e}"
        ))
    })
}

/// The error for a block whose record count differs from its position count.
fn record_count_mismatch(kind: &str, rows: usize, positions: usize) -> CoreError {
    if rows > positions {
        CoreError::LogBlockError(format!(
            "position-based merge: {kind} block has more records than positions \
             ({positions} positions for {rows} records)"
        ))
    } else {
        CoreError::LogBlockError(format!(
            "position-based merge: {kind} block record count {rows} != position count {positions}"
        ))
    }
}

/// Read the base row's physical position from the row-index column.
fn position_at(base_batch: &RecordBatch, row_idx: usize) -> Result<u64> {
    let arr = base_row_position_array(base_batch)?;
    let raw = arr.value(row_idx);
    u64::try_from(raw).map_err(|_| {
        CoreError::ReadFileSliceError(format!(
            "position-based merge: negative base-file row position {raw}"
        ))
    })
}

impl HoodieFileGroupRecordBuffer for PositionBasedFileGroupRecordBuffer {
    fn get_buffer_type(&self) -> BufferType {
        if self.should_use_position {
            BufferType::PositionBasedMerge
        } else {
            self.inner.get_buffer_type()
        }
    }

    fn process_data_block(&mut self, block: &mut LogBlock) -> Result<()> {
        if !self.should_use_position {
            return self.inner.process_data_block(block);
        }
        let positions = match self.extract_positions(block)? {
            Some(p) => p,
            None => {
                self.leave_position_merge()?;
                self.fallback_to_key_based()?;
                return self.inner.process_data_block(block);
            }
        };

        if let LogBlockContent::Records(record_batches) = std::mem::take(&mut block.content) {
            let batches = record_batches.data_batches;
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            if rows != positions.len() {
                return Err(record_count_mismatch("data", rows, positions.len()));
            }
            let partial = batches.iter().any(|b| {
                b.schema()
                    .metadata()
                    .contains_key(PARTIAL_UPDATE_SCHEMA_KEY)
            });
            if partial {
                self.leave_position_merge()?;
            }
            let bytes: usize = batches.iter().map(|b| b.get_array_memory_size()).sum();
            self.keep_or_ingest(PositionMergeBlock::Data { positions, batches }, bytes)?;
        }
        Ok(())
    }

    fn process_next_data_record(&mut self, record: BufferedRecord, key: &str) -> Result<()> {
        self.leave_position_merge()?;
        self.note_position_key(key);
        self.inner.process_next_data_record(record, key)
    }

    fn process_delete_block(&mut self, block: &mut LogBlock) -> Result<()> {
        if !self.should_use_position {
            return self.inner.process_delete_block(block);
        }
        let positions = match self.extract_positions(block)? {
            Some(p) => p,
            None => {
                self.leave_position_merge()?;
                self.fallback_to_key_based()?;
                return self.inner.process_delete_block(block);
            }
        };

        if let LogBlockContent::Records(record_batches) = std::mem::take(&mut block.content) {
            let batches = record_batches.delete_batches;
            let rows: usize = batches.iter().map(|(b, _)| b.num_rows()).sum();
            if rows != positions.len() {
                return Err(record_count_mismatch("delete", rows, positions.len()));
            }
            let bytes: usize = batches.iter().map(|(b, _)| b.get_array_memory_size()).sum();
            self.keep_or_ingest(PositionMergeBlock::Delete { positions, batches }, bytes)?;
        }
        Ok(())
    }

    fn process_next_deleted_record(
        &mut self,
        delete_record: DeleteRecord,
        key: &str,
    ) -> Result<()> {
        self.leave_position_merge()?;
        self.note_position_key(key);
        self.inner.process_next_deleted_record(delete_record, key)
    }

    /// Whether the record map holds `record_key`. Before the fallback this sees only data records
    /// in memory, and nothing while the vectorized merge keeps the blocks.
    #[cfg(test)]
    fn contains_log_record(&self, record_key: &str) -> bool {
        if self.vectorized.is_some() {
            // Kept blocks hold records by position; a record key is not indexed
            // until they reach the record map.
            return false;
        }
        if !self.should_use_position {
            return self.inner.contains_log_record(record_key);
        }
        self.inner
            .base
            .records
            .in_memory()
            .values()
            .any(|r| !r.is_delete() && r.record_key == record_key)
    }

    fn size(&self) -> usize {
        self.inner.size() + self.position_merge_record_count()
    }

    fn get_total_log_records(&self) -> u64 {
        self.inner.get_total_log_records() + self.position_merge_record_count() as u64
    }

    fn merge_map_peak_entries(&self) -> u64 {
        self.inner.merge_map_peak_entries()
    }

    fn merge_map_spilled(&self) -> bool {
        self.inner.merge_map_spilled()
    }

    fn merge_map_peak_in_memory_bytes(&self) -> u64 {
        self.inner
            .merge_map_peak_in_memory_bytes()
            .max(self.position_merge_bytes())
    }

    #[cfg(test)]
    fn current_in_memory_bytes(&self) -> u64 {
        self.inner.current_in_memory_bytes() + self.position_merge_bytes()
    }

    fn update_stats_snapshot(&self) -> UpdateStats {
        let mut stats = self.inner.update_stats_snapshot();
        if let Some(index) = self.vectorized.as_ref().and_then(|d| d.index.as_ref()) {
            stats.num_inserts += index.stats.num_inserts;
            stats.num_updates += index.stats.num_updates;
            stats.num_deletes += index.stats.num_deletes;
        }
        stats
    }

    fn get_log_records(&self) -> &crate::file_group::reader_v2::buffer::MergeMap {
        self.inner.get_log_records()
    }

    #[cfg(test)]
    fn set_reader_schema(&mut self, schema: SchemaRef) {
        self.inner.set_reader_schema(schema)
    }

    fn set_base_file_source(&mut self, source: Box<dyn arrow_array::RecordBatchReader + Send>) {
        self.inner.set_base_file_source(source)
    }

    fn compact_pinned_batches(&mut self) -> Result<()> {
        self.inner.compact_pinned_batches()
    }

    fn has_next(&mut self) -> Result<bool> {
        self.leave_position_merge()?;
        if self.inner.base.next_record.is_some() {
            return Ok(true);
        }
        self.do_has_next_position()
    }

    fn next(&mut self) -> Option<BufferedRecord> {
        self.inner.base.next_record.take()
    }

    fn merge_and_collect_with_stats(mut self: Box<Self>) -> Result<(RecordBatch, UpdateStats)> {
        self.leave_position_merge()?;
        // Output schema selection mirrors the key-based buffer.
        let schema = if let Some(schema) = &self.inner.base.reader_schema {
            schema.clone()
        } else if let Some(source) = &self.inner.base.base_file_source {
            source.schema()
        } else {
            let any_data_record = self
                .inner
                .base
                .records
                .in_memory()
                .values()
                .find_map(|r| r.get_record());
            match any_data_record.as_ref() {
                Some(batch) => batch.schema(),
                None => {
                    return Err(CoreError::ReadFileSliceError(
                        "No schema available for merge output".to_string(),
                    ));
                }
            }
        };

        let mut output_records: Vec<BufferedRecord> = Vec::new();
        while self.has_next()? {
            if let Some(record) = self.next() {
                output_records.push(record);
            }
        }
        let stats = self.inner.base.update_processor.read_stats_counts();
        let batch = records_to_batch(output_records, schema)?;
        Ok((batch, stats))
    }

    fn next_merged_base_batch(&mut self, target_schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        self.leave_position_merge()?;
        if self.needs_hybrid_strategy {
            return self.next_hybrid_base_batch(target_schema);
        }
        let base_match = self.base_match();
        self.inner
            .pull_and_merge_next_base_batch(target_schema, base_match)
    }

    /// See [`HoodieFileGroupRecordBuffer::merge_base_batch`]. The hybrid strategy is refused,
    /// because its deletes are resolved only by the row-at-a-time merge.
    fn merge_base_batch(
        &mut self,
        base: &RecordBatch,
        target_schema: &SchemaRef,
    ) -> Result<Option<RecordBatch>> {
        if self.needs_hybrid_strategy {
            return Err(CoreError::Unsupported(
                "the position buffer fell back to the hybrid strategy, which resolves \
                 position-only deletes row by row and has no batch-at-a-time form"
                    .to_string(),
            ));
        }
        if self.should_use_position && self.build_position_merge_index(target_schema)? {
            return self.vectorized_position_merge(base, target_schema);
        }
        let base_match = self.base_match();
        self.inner
            .merge_one_base_batch_kernel(base, target_schema, base_match)
    }

    /// Names the record key fields, which the vectorized merge does not read. A key field that
    /// is also an ordering field is still needed.
    fn base_columns_unneeded(&mut self, merge_schema: &SchemaRef) -> Result<Vec<String>> {
        if self.should_use_position && self.build_position_merge_index(merge_schema)? {
            let ordering = &self.inner.record_context.ordering_field_names;
            return Ok(self
                .inner
                .record_context
                .record_key_fields
                .iter()
                .filter(|k| !ordering.iter().any(|o| o.eq_ignore_ascii_case(k)))
                .cloned()
                .collect());
        }
        Ok(Vec::new())
    }

    fn merges_base_by_position(&mut self, merge_schema: &SchemaRef) -> Result<bool> {
        Ok(self.should_use_position && self.build_position_merge_index(merge_schema)?)
    }

    fn drain_log_only_inserts(&mut self, target_schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        if self.vectorized.is_some() {
            return self.drain_position_merge(target_schema);
        }
        self.inner.drain_log_only_inserts(target_schema)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_group::log_file::log_block::{BlockMetadataKey, BlockType};
    use crate::file_group::log_file::log_format::LogFormatVersion;
    use crate::file_group::reader_v2::buffer::record_positions::ROW_INDEX_TEMPORARY_COLUMN_NAME;
    use crate::file_group::reader_v2::buffer::spillable_map::CONFIG_MAX_PEAK_MEMORY;
    #[cfg(feature = "spill-rocksdb")]
    use crate::file_group::reader_v2::buffer::spillable_map::CONFIG_MERGE_MAX_SIZE;
    use crate::file_group::reader_v2::schema_handler::FileGroupReaderSchemaHandler;
    use crate::file_group::record_batches::RecordBatches;
    use arrow_array::{ArrayRef, Int32Array, Int64Array, StringArray, StructArray};
    use arrow_schema::{DataType, Field, Schema};
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use roaring::RoaringTreemap;

    const BASE_INSTANT: &str = "20240101000000000";

    #[test]
    fn test_gather_sparse_sources_preserves_order_and_nulls() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            true,
        )]));
        let data = (0..16)
            .map(|source| {
                let values = Int64Array::from(vec![Some(source * 10), None, Some(source * 10 + 2)]);
                RecordBatch::try_new(schema.clone(), vec![Arc::new(values)])
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;

        let out = gather(&data, &[(12, 2), (4, 1), (12, 2), (12, 0), (4, 2)])?;
        let expected = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int64Array::from(vec![
                Some(122),
                None,
                Some(122),
                Some(120),
                Some(42),
            ]))],
        )?;
        assert_eq!(out, expected);
        Ok(())
    }

    /// Table schema: `_hoodie_record_key` (Utf8), `counter` (Int32), `ts` (Int64).
    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("counter", DataType::Int32, false),
            Field::new("ts", DataType::Int64, false),
        ]))
    }

    /// Base-file read schema = table schema + the synthetic row-index column.
    fn base_read_schema() -> Arc<Schema> {
        let mut fields: Vec<Field> = schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new(
            ROW_INDEX_TEMPORARY_COLUMN_NAME,
            DataType::Int64,
            false,
        ));
        Arc::new(Schema::new(fields))
    }

    /// A base batch of `(key, counter, ts)` rows at positions `0..rows.len()`.
    fn base_batch(rows: &[(&str, i32, i64)]) -> RecordBatch {
        base_batch_at(rows, 0)
    }

    /// Like [`base_batch`], but its positions start at `start_position`, as in a later row group.
    fn base_batch_at(rows: &[(&str, i32, i64)], start_position: u64) -> RecordBatch {
        let keys: Vec<&str> = rows.iter().map(|(k, _, _)| *k).collect();
        let counters: Vec<i32> = rows.iter().map(|(_, c, _)| *c).collect();
        let ts: Vec<i64> = rows.iter().map(|(_, _, t)| *t).collect();
        let positions: Vec<i64> = (0..rows.len() as i64)
            .map(|i| start_position as i64 + i)
            .collect();
        RecordBatch::try_new(
            base_read_schema(),
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(Int32Array::from(counters)),
                Arc::new(Int64Array::from(ts)),
                Arc::new(Int64Array::from(positions)),
            ],
        )
        .unwrap()
    }

    /// Encode positions the way Hudi's Java writer does (portable Roaring64 +
    /// standard base64), for the `RECORD_POSITIONS` header.
    fn encode_positions(positions: &[u64]) -> String {
        let mut bitmap = RoaringTreemap::new();
        for &p in positions {
            bitmap.insert(p);
        }
        let mut buf = Vec::with_capacity(bitmap.serialized_size());
        bitmap.serialize_into(&mut buf).unwrap();
        STANDARD.encode(buf)
    }

    /// A data LogBlock carrying `RECORD_POSITIONS` + the base-file-instant header.
    /// `positions[i]` is the base-file position of data row `i`.
    fn data_block_with_positions(
        rows: &[(&str, i32, i64)],
        positions: &[u64],
        base_instant_of_positions: &str,
    ) -> LogBlock {
        data_block_with_positions_at_instant(
            rows,
            positions,
            base_instant_of_positions,
            "20240101000001000",
        )
    }

    /// Like [`data_block_with_positions`], but with an explicit block instant
    /// time, for tests that scan multiple data blocks from distinct commits.
    fn data_block_with_positions_at_instant(
        rows: &[(&str, i32, i64)],
        positions: &[u64],
        base_instant_of_positions: &str,
        instant_time: &str,
    ) -> LogBlock {
        let keys: Vec<&str> = rows.iter().map(|(k, _, _)| *k).collect();
        let counters: Vec<i32> = rows.iter().map(|(_, c, _)| *c).collect();
        let ts: Vec<i64> = rows.iter().map(|(_, _, t)| *t).collect();
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(Int32Array::from(counters)),
                Arc::new(Int64Array::from(ts)),
            ],
        )
        .unwrap();
        data_block_from_batch(batch, positions, base_instant_of_positions, instant_time)
    }

    /// A data LogBlock of `batch`, with the position headers.
    fn data_block_from_batch(
        batch: RecordBatch,
        positions: &[u64],
        base_instant_of_positions: &str,
        instant_time: &str,
    ) -> LogBlock {
        let mut header = HashMap::new();
        header.insert(BlockMetadataKey::InstantTime, instant_time.to_string());
        header.insert(
            BlockMetadataKey::RecordPositions,
            encode_positions(positions),
        );
        header.insert(
            BlockMetadataKey::BaseFileInstantTimeOfRecordPositions,
            base_instant_of_positions.to_string(),
        );
        LogBlock::new(
            LogFormatVersion::V1,
            BlockType::ParquetData,
            header,
            LogBlockContent::Records(RecordBatches::new_with_data_batches(vec![batch])),
            HashMap::new(),
        )
    }

    /// A delete LogBlock carrying `RECORD_POSITIONS` + the base-file-instant header.
    fn delete_block_with_positions(
        keys: &[&str],
        positions: &[u64],
        base_instant_of_positions: &str,
    ) -> LogBlock {
        let ords: Vec<Option<i64>> = keys.iter().map(|_| None).collect();
        delete_block_with_positions_ordered(keys, &ords, positions, base_instant_of_positions)
    }

    /// Like [`delete_block_with_positions`], with each delete's ordering value.
    fn delete_block_with_positions_ordered(
        keys: &[&str],
        ords: &[Option<i64>],
        positions: &[u64],
        base_instant_of_positions: &str,
    ) -> LogBlock {
        let delete_schema = Arc::new(Schema::new(vec![
            Field::new("recordKey", DataType::Utf8, false),
            Field::new("partitionPath", DataType::Utf8, true),
            Field::new("orderingVal", DataType::Int64, true),
        ]));
        let parts: Vec<&str> = keys.iter().map(|_| "").collect();
        let batch = RecordBatch::try_new(
            delete_schema,
            vec![
                Arc::new(StringArray::from(keys.to_vec())),
                Arc::new(StringArray::from(parts)),
                Arc::new(Int64Array::from(ords.to_vec())),
            ],
        )
        .unwrap();
        let mut batches = RecordBatches::new();
        batches.push_delete_batch(batch, "20240101000001000".to_string());
        let mut header = HashMap::new();
        header.insert(
            BlockMetadataKey::InstantTime,
            "20240101000001000".to_string(),
        );
        header.insert(
            BlockMetadataKey::RecordPositions,
            encode_positions(positions),
        );
        header.insert(
            BlockMetadataKey::BaseFileInstantTimeOfRecordPositions,
            base_instant_of_positions.to_string(),
        );
        LogBlock::new(
            LogFormatVersion::V1,
            BlockType::Delete,
            header,
            LogBlockContent::Records(batches),
            HashMap::new(),
        )
    }

    fn build_buffer() -> PositionBasedFileGroupRecordBuffer {
        build_buffer_with_reader_config(&[])
    }

    /// Build a buffer with extra `hoodie_reader_config` entries.
    fn build_buffer_with_reader_config(
        reader_config: &[(&str, &str)],
    ) -> PositionBasedFileGroupRecordBuffer {
        build_buffer_with("COMMIT_TIME_ORDERING", &[], reader_config)
    }

    /// Build a buffer under `merge_mode`, with extra table-config and reader-config
    /// entries.
    fn build_buffer_with(
        merge_mode: &str,
        table_config: &[(&str, &str)],
        reader_config: &[(&str, &str)],
    ) -> PositionBasedFileGroupRecordBuffer {
        build_buffer_for(schema(), merge_mode, table_config, reader_config)
    }

    /// [`build_buffer_with`] over another table schema.
    fn build_buffer_for(
        table_schema: SchemaRef,
        merge_mode: &str,
        table_config: &[(&str, &str)],
        reader_config: &[(&str, &str)],
    ) -> PositionBasedFileGroupRecordBuffer {
        let mut ctx = ReaderContext::empty();
        for (k, v) in table_config {
            ctx.table_config.insert((*k).to_string(), (*v).to_string());
        }
        for (k, v) in reader_config {
            ctx.hoodie_reader_config
                .insert((*k).to_string(), (*v).to_string());
        }
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(table_schema.clone())
            .with_data_schema(table_schema);
        let key_field = ctx.record_key_field().to_string();
        let ordering = ctx.record_context.ordering_field_names.clone();
        handler
            .prepare_required_schema(
                true,
                &[key_field],
                &ordering,
                &ctx.table_config,
                false,
                merge_mode,
            )
            .unwrap();
        ctx.schema_handler = handler;
        PositionBasedFileGroupRecordBuffer::new(
            Arc::new(ctx),
            merge_mode.to_string(),
            false,
            BASE_INSTANT.to_string(),
        )
        .unwrap()
    }

    /// Extract `(key, counter, ts)` sorted by key for full-data assertions.
    fn extract(batch: &RecordBatch) -> Vec<(String, i32, i64)> {
        let keys = batch
            .column(batch.schema().index_of("_hoodie_record_key").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let counters = batch
            .column(batch.schema().index_of("counter").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let ts = batch
            .column(batch.schema().index_of("ts").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut out: Vec<(String, i32, i64)> = (0..batch.num_rows())
            .map(|i| (keys.value(i).to_string(), counters.value(i), ts.value(i)))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// Event-time position merge by a nested ordering field: a log row replaces
    /// its base row only when its `meta.ts` is not lower.
    #[test]
    fn position_merge_orders_by_nested_ordering_field() {
        let ts = Arc::new(Field::new("ts", DataType::Int64, true));
        let table_schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("meta", DataType::Struct(vec![ts.clone()].into()), true),
        ]));
        let columns = |keys: &[&str], ts_values: &[i64]| -> Vec<ArrayRef> {
            vec![
                Arc::new(StringArray::from(keys.to_vec())),
                Arc::new(StructArray::from(vec![(
                    ts.clone(),
                    Arc::new(Int64Array::from(ts_values.to_vec())) as ArrayRef,
                )])),
            ]
        };
        let merge_mode = "EVENT_TIME_ORDERING";
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            crate::config::table::HudiTableConfig::OrderingFields
                .as_ref()
                .to_string(),
            "meta.ts".to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(table_schema.clone())
            .with_data_schema(table_schema.clone());
        handler
            .prepare_required_schema(
                true,
                &[ctx.record_key_field().to_string()],
                &ctx.record_context.ordering_field_names.clone(),
                &ctx.table_config,
                false,
                merge_mode,
            )
            .unwrap();
        ctx.schema_handler = handler;
        let mut buffer = PositionBasedFileGroupRecordBuffer::new(
            Arc::new(ctx),
            merge_mode.to_string(),
            false,
            BASE_INSTANT.to_string(),
        )
        .unwrap();

        let log =
            RecordBatch::try_new(table_schema.clone(), columns(&["a", "b"], &[1, 9])).unwrap();
        let mut block = data_block_from_batch(log, &[0, 1], BASE_INSTANT, "20240101000001000");
        buffer.process_data_block(&mut block).unwrap();
        let mut base_fields: Vec<Field> = table_schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        base_fields.push(Field::new(
            ROW_INDEX_TEMPORARY_COLUMN_NAME,
            DataType::Int64,
            false,
        ));
        let mut base_columns = columns(&["a", "b"], &[5, 5]);
        base_columns.push(Arc::new(Int64Array::from(vec![0, 1])));
        buffer.set_base_file_iterator(vec![
            RecordBatch::try_new(Arc::new(Schema::new(base_fields)), base_columns).unwrap(),
        ]);

        let (out, _) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
        let ts_out = crate::util::arrow::nested_column(&out, "meta.ts")
            .unwrap()
            .unwrap();
        let ts_out = ts_out.as_any().downcast_ref::<Int64Array>().unwrap();
        let keys = out
            .column(out.schema().index_of("_hoodie_record_key").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut rows: Vec<(String, i64)> = (0..out.num_rows())
            .map(|i| (keys.value(i).to_string(), ts_out.value(i)))
            .collect();
        rows.sort();
        assert_eq!(rows, vec![("a".to_string(), 5), ("b".to_string(), 9)]);
    }

    #[test]
    fn buffer_type_is_position_based_until_fallback() {
        let buffer = build_buffer();
        assert_eq!(buffer.get_buffer_type(), BufferType::PositionBasedMerge);
    }

    #[test]
    fn position_merge_updates_matched_base_row() {
        let mut buffer = build_buffer();
        // Log updates the row at base position 1 (key "b") to counter 99.
        let block = data_block_with_positions(&[("b", 99, 5)], &[1], BASE_INSTANT);
        let mut block = block;
        buffer.process_data_block(&mut block).unwrap();
        buffer.set_base_file_iterator(vec![base_batch(&[
            ("a", 10, 1),
            ("b", 20, 2),
            ("c", 30, 3),
        ])]);

        let (out, stats) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
        assert_eq!(
            extract(&out),
            vec![
                ("a".into(), 10, 1),
                ("b".into(), 99, 5), // replaced by the log record at position 1
                ("c".into(), 30, 3),
            ]
        );
        assert_eq!(stats.num_updates, 1);
        // Output must NOT carry the internal row-index column.
        assert!(
            out.schema()
                .index_of(ROW_INDEX_TEMPORARY_COLUMN_NAME)
                .is_err()
        );
    }

    #[test]
    fn position_merge_deletes_matched_base_row() {
        let mut buffer = build_buffer();
        // Delete the row at base position 1 (key "b").
        let mut block = delete_block_with_positions(&["b"], &[1], BASE_INSTANT);
        buffer.process_delete_block(&mut block).unwrap();
        buffer.set_base_file_iterator(vec![base_batch(&[
            ("a", 10, 1),
            ("b", 20, 2),
            ("c", 30, 3),
        ])]);

        let (out, stats) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
        assert_eq!(
            extract(&out),
            vec![("a".into(), 10, 1), ("c".into(), 30, 3)]
        );
        assert_eq!(stats.num_deletes, 1);
    }

    #[test]
    fn position_merge_emits_log_only_insert_beyond_base() {
        let mut buffer = build_buffer();
        // Log record at position 3 — beyond the 3-row base file → an insert.
        let mut block = data_block_with_positions(&[("d", 40, 4)], &[3], BASE_INSTANT);
        buffer.process_data_block(&mut block).unwrap();
        buffer.set_base_file_iterator(vec![base_batch(&[
            ("a", 10, 1),
            ("b", 20, 2),
            ("c", 30, 3),
        ])]);

        let (out, _stats) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
        assert_eq!(
            extract(&out),
            vec![
                ("a".into(), 10, 1),
                ("b".into(), 20, 2),
                ("c".into(), 30, 3),
                ("d".into(), 40, 4),
            ]
        );
    }

    #[test]
    fn falls_back_to_key_based_on_instant_mismatch() {
        let mut buffer = build_buffer();
        // Positions were computed against a DIFFERENT base file → must fall back
        // to key-based merge and match by record key instead of position.
        let mut block = data_block_with_positions(&[("b", 99, 5)], &[0], "19990101000000000");
        buffer.process_data_block(&mut block).unwrap();
        assert_eq!(buffer.get_buffer_type(), BufferType::KeyBasedMerge);
        buffer.set_base_file_iterator(vec![base_batch(&[
            ("a", 10, 1),
            ("b", 20, 2),
            ("c", 30, 3),
        ])]);

        let (out, _stats) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
        // Key-based: the log record (key "b") updates base row "b" regardless of
        // the position header (which pointed at 0 / key "a").
        assert_eq!(
            extract(&out),
            vec![
                ("a".into(), 10, 1),
                ("b".into(), 99, 5),
                ("c".into(), 30, 3),
            ]
        );
    }

    #[test]
    fn falls_back_to_key_based_on_missing_positions() {
        let mut buffer = build_buffer();
        // A block with no RECORD_POSITIONS header at all → fall back.
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from(vec!["b"])),
                Arc::new(Int32Array::from(vec![99])),
                Arc::new(Int64Array::from(vec![5])),
            ],
        )
        .unwrap();
        let mut header = HashMap::new();
        header.insert(
            BlockMetadataKey::InstantTime,
            "20240101000001000".to_string(),
        );
        let mut block = LogBlock::new(
            LogFormatVersion::V1,
            BlockType::ParquetData,
            header,
            LogBlockContent::Records(RecordBatches::new_with_data_batches(vec![batch])),
            HashMap::new(),
        );
        buffer.process_data_block(&mut block).unwrap();
        assert_eq!(buffer.get_buffer_type(), BufferType::KeyBasedMerge);
        buffer.set_base_file_iterator(vec![base_batch(&[("a", 10, 1), ("b", 20, 2)])]);

        let (out, _stats) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
        assert_eq!(
            extract(&out),
            vec![("a".into(), 10, 1), ("b".into(), 99, 5)]
        );
    }

    /// Drives `next_merged_base_batch` and `drain_log_only_inserts`, not the row-at-a-time path.
    #[test]
    fn vectorized_path_updates_and_inserts_by_position() {
        let mut buffer = build_buffer();
        // Update position 0 (key "a") and an insert at position 5.
        let mut block =
            data_block_with_positions(&[("a", 11, 9), ("x", 55, 7)], &[0, 5], BASE_INSTANT);
        buffer.process_data_block(&mut block).unwrap();
        buffer.set_base_file_iterator(vec![base_batch(&[("a", 10, 1), ("b", 20, 2)])]);

        let target = schema();
        let mut all: Vec<RecordBatch> = Vec::new();
        while let Some(b) = buffer.next_merged_base_batch(&target).unwrap() {
            all.push(b);
        }
        while let Some(b) = buffer.drain_log_only_inserts(&target).unwrap() {
            all.push(b);
        }
        let merged = arrow_select::concat::concat_batches(&target, &all).unwrap();
        assert_eq!(
            extract(&merged),
            vec![
                ("a".into(), 11, 9), // updated at position 0
                ("b".into(), 20, 2), // untouched
                ("x".into(), 55, 7), // inserted (position 5, beyond base)
            ]
        );
    }

    /// How a merge test drives the buffer.
    #[derive(Clone, Copy, Debug)]
    enum MergeWay {
        /// The vectorized position-based merge over the kept blocks.
        Vectorized,
        /// The record map keyed by position, with the position filter.
        PositionMap,
        /// The record map keyed by record key.
        RecordKey,
    }

    /// All three merges agree on updates and deletes from two commits over three base batches.
    #[test]
    fn vectorized_merge_matches_position_and_key_merges() {
        fn run(way: MergeWay) -> Vec<(String, i32, i64)> {
            let mut buffer = build_buffer();
            if matches!(way, MergeWay::RecordKey) {
                buffer.vectorized = None;
                buffer.fallback_to_key_based().unwrap();
            }
            // Commit 1 updates positions 2 and 7 and deletes position 5.
            let mut update1 = data_block_with_positions_at_instant(
                &[("k2", 200, 9), ("k7", 700, 9)],
                &[2, 7],
                BASE_INSTANT,
                "20240101000001000",
            );
            buffer.process_data_block(&mut update1).unwrap();
            let mut delete1 = delete_block_with_positions(&["k5"], &[5], BASE_INSTANT);
            buffer.process_delete_block(&mut delete1).unwrap();
            // Commit 2 updates position 7 again, deletes position 2 and
            // updates position 12, in the second base batch.
            let mut update2 = data_block_with_positions_at_instant(
                &[("k7", 777, 9), ("k12", 1200, 9)],
                &[7, 12],
                BASE_INSTANT,
                "20240101000002000",
            );
            buffer.process_data_block(&mut update2).unwrap();
            let mut delete2 = delete_block_with_positions(&["k2"], &[2], BASE_INSTANT);
            buffer.process_delete_block(&mut delete2).unwrap();
            match way {
                MergeWay::Vectorized => assert!(buffer.vectorized.is_some()),
                MergeWay::PositionMap => {
                    buffer.leave_position_merge().unwrap();
                    let filter = buffer.inner.position_filter.as_ref().unwrap();
                    assert_eq!(filter.iter().collect::<Vec<_>>(), vec![2, 5, 7, 12]);
                }
                MergeWay::RecordKey => {
                    assert_eq!(buffer.get_buffer_type(), BufferType::KeyBasedMerge)
                }
            }
            let keys: Vec<String> = (0..20).map(|i| format!("k{i}")).collect();
            let rows: Vec<(&str, i32, i64)> = keys
                .iter()
                .enumerate()
                .map(|(i, k)| (k.as_str(), i as i32, 1))
                .collect();
            let target = schema();
            let mut all: Vec<RecordBatch> = Vec::new();
            for (range, start) in [(0..10, 0u64), (10..15, 10), (15..20, 15)] {
                let batch = base_batch_at(&rows[range], start);
                if let Some(out) = buffer.merge_base_batch(&batch, &target).unwrap() {
                    all.push(out);
                }
            }
            while let Some(b) = buffer.drain_log_only_inserts(&target).unwrap() {
                all.push(b);
            }
            let merged = arrow_select::concat::concat_batches(&target, &all).unwrap();
            let mut out = extract(&merged);
            out.sort();
            out
        }
        let vectorized = run(MergeWay::Vectorized);
        assert_eq!(vectorized, run(MergeWay::PositionMap));
        assert_eq!(vectorized, run(MergeWay::RecordKey));
        assert_eq!(vectorized.len(), 18, "positions 2 and 5 are deleted");
        assert!(
            vectorized.contains(&("k7".to_string(), 777, 9)),
            "the later update wins"
        );
        assert!(vectorized.contains(&("k12".to_string(), 1200, 9)));
        assert!(!vectorized.iter().any(|(k, _, _)| k == "k2" || k == "k5"));
    }

    /// A string, a double and a two-field ordering: an older log record loses to the base row, a
    /// tie goes to the log, and a later log record with a lower ordering loses the fold.
    #[test]
    fn vectorized_merge_event_time_matches_other_merges_for_non_integer_orderings() {
        use arrow_array::{ArrayRef, Float64Array};

        fn strings(ranks: &[i64]) -> ArrayRef {
            Arc::new(StringArray::from(
                ranks.iter().map(|v| format!("{v:02}")).collect::<Vec<_>>(),
            ))
        }
        // Each case turns an integer rank into its ordering columns, so one
        // scenario serves every type.
        type Case = (&'static str, Vec<Field>, fn(&[i64]) -> Vec<ArrayRef>);
        let cases: Vec<Case> = vec![
            ("ts", vec![Field::new("ts", DataType::Utf8, false)], |r| {
                vec![strings(r)]
            }),
            (
                "ts",
                vec![Field::new("ts", DataType::Float64, false)],
                |r| {
                    vec![Arc::new(Float64Array::from(
                        r.iter().map(|v| *v as f64 + 0.5).collect::<Vec<_>>(),
                    ))]
                },
            ),
            (
                "major,ts",
                vec![
                    Field::new("major", DataType::Int64, false),
                    Field::new("ts", DataType::Utf8, false),
                ],
                |r| vec![Arc::new(Int64Array::from(vec![1i64; r.len()])), strings(r)],
            ),
        ];
        for (ordering_fields, ordering_columns, ordering_of) in cases {
            let mut fields = vec![
                Field::new("_hoodie_record_key", DataType::Utf8, false),
                Field::new("counter", DataType::Int32, false),
            ];
            fields.extend(ordering_columns);
            let table = Arc::new(Schema::new(fields.clone()));
            let batch_of = |rows: &[(&str, i32, i64)], start: Option<u64>| {
                let mut fields = fields.clone();
                let mut columns: Vec<ArrayRef> = vec![
                    Arc::new(StringArray::from(
                        rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                    )),
                    Arc::new(Int32Array::from(
                        rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                    )),
                ];
                columns.extend(ordering_of(&rows.iter().map(|r| r.2).collect::<Vec<_>>()));
                if let Some(start) = start {
                    fields.push(Field::new(
                        ROW_INDEX_TEMPORARY_COLUMN_NAME,
                        DataType::Int64,
                        false,
                    ));
                    columns.push(Arc::new(Int64Array::from(
                        (0..rows.len() as i64)
                            .map(|i| start as i64 + i)
                            .collect::<Vec<_>>(),
                    )));
                }
                RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
            };
            let block_of = |rows: &[(&str, i32, i64)], positions: &[u64], instant: &str| {
                let mut header = HashMap::new();
                header.insert(BlockMetadataKey::InstantTime, instant.to_string());
                header.insert(
                    BlockMetadataKey::RecordPositions,
                    encode_positions(positions),
                );
                header.insert(
                    BlockMetadataKey::BaseFileInstantTimeOfRecordPositions,
                    BASE_INSTANT.to_string(),
                );
                LogBlock::new(
                    LogFormatVersion::V1,
                    BlockType::ParquetData,
                    header,
                    LogBlockContent::Records(RecordBatches::new_with_data_batches(vec![batch_of(
                        rows, None,
                    )])),
                    HashMap::new(),
                )
            };
            let run = |way: MergeWay| -> Vec<(String, i32)> {
                let mut buffer = build_buffer_for(
                    table.clone(),
                    "EVENT_TIME_ORDERING",
                    &[("hoodie.table.ordering.fields", ordering_fields)],
                    &[],
                );
                if matches!(way, MergeWay::RecordKey) {
                    buffer.vectorized = None;
                    buffer.fallback_to_key_based().unwrap();
                }
                // Base rows all rank 5: k1 and k12 are older, k2 ties, k3, k7 and k15 are newer.
                // Commit 2's k7 is older than commit 1's, and k40 is past the base.
                let mut update1 = block_of(
                    &[
                        ("k1", 100, 3),
                        ("k2", 200, 5),
                        ("k3", 300, 9),
                        ("k7", 700, 9),
                        ("k40", 4000, 1),
                    ],
                    &[1, 2, 3, 7, 40],
                    "20240101000001000",
                );
                buffer.process_data_block(&mut update1).unwrap();
                let mut update2 = block_of(
                    &[("k7", 777, 6), ("k12", 1200, 1), ("k15", 1500, 8)],
                    &[7, 12, 15],
                    "20240101000002000",
                );
                buffer.process_data_block(&mut update2).unwrap();
                match way {
                    MergeWay::Vectorized => assert!(buffer.vectorized.is_some()),
                    MergeWay::PositionMap => buffer.leave_position_merge().unwrap(),
                    MergeWay::RecordKey => {
                        assert_eq!(buffer.get_buffer_type(), BufferType::KeyBasedMerge)
                    }
                }
                let keys: Vec<String> = (0..20).map(|i| format!("k{i}")).collect();
                let rows: Vec<(&str, i32, i64)> = keys
                    .iter()
                    .enumerate()
                    .map(|(i, k)| (k.as_str(), i as i32, 5))
                    .collect();
                let mut all: Vec<RecordBatch> = Vec::new();
                for (range, start) in [(0..10, 0u64), (10..15, 10), (15..20, 15)] {
                    let batch = batch_of(&rows[range], Some(start));
                    if let Some(out) = buffer.merge_base_batch(&batch, &table).unwrap() {
                        all.push(out);
                    }
                }
                while let Some(b) = buffer.drain_log_only_inserts(&table).unwrap() {
                    all.push(b);
                }
                let merged = arrow_select::concat::concat_batches(&table, &all).unwrap();
                let keys = merged
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let counters = merged
                    .column(1)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                let mut out: Vec<(String, i32)> = (0..merged.num_rows())
                    .map(|i| (keys.value(i).to_string(), counters.value(i)))
                    .collect();
                out.sort();
                out
            };
            let vectorized = run(MergeWay::Vectorized);
            assert_eq!(vectorized, run(MergeWay::PositionMap), "{ordering_fields}");
            assert_eq!(vectorized, run(MergeWay::RecordKey), "{ordering_fields}");
            for (key, counter) in [
                ("k1", 1),
                ("k2", 200),
                ("k3", 300),
                ("k7", 700),
                ("k12", 12),
                ("k15", 1500),
                ("k40", 4000),
            ] {
                assert!(
                    vectorized.contains(&(key.to_string(), counter)),
                    "{ordering_fields}: ({key}, {counter}) in {vectorized:?}"
                );
            }
        }
    }

    /// All three merges agree under event-time ordering; the asserts below name each case.
    #[test]
    fn vectorized_merge_event_time_matches_position_and_key_merges() {
        fn run(way: MergeWay) -> Vec<(String, i32, i64)> {
            let event = "EVENT_TIME_ORDERING";
            let ordering = [("hoodie.table.ordering.fields", "ts")];
            let mut buffer = build_buffer_with(event, &ordering, &[]);
            if matches!(way, MergeWay::RecordKey) {
                buffer.vectorized = None;
                buffer.fallback_to_key_based().unwrap();
            }
            // Base rows all have ts 5. Commit 1: k1 is older, k2 ties, k3 and k7 are newer,
            // and k40 is past the base.
            let mut update1 = data_block_with_positions_at_instant(
                &[
                    ("k1", 100, 3),
                    ("k2", 200, 5),
                    ("k3", 300, 9),
                    ("k7", 700, 9),
                    ("k40", 4000, 1),
                ],
                &[1, 2, 3, 7, 40],
                BASE_INSTANT,
                "20240101000001000",
            );
            buffer.process_data_block(&mut update1).unwrap();
            // k4's delete is older than the base, k6's has no ordering value,
            // k8's is newer.
            let mut delete1 = delete_block_with_positions_ordered(
                &["k4", "k6", "k8"],
                &[Some(3), None, Some(7)],
                &[4, 6, 8],
                BASE_INSTANT,
            );
            buffer.process_delete_block(&mut delete1).unwrap();
            // Commit 2: k7 again but older than commit 1's k7, k12 older than
            // its base row, k15 newer.
            let mut update2 = data_block_with_positions_at_instant(
                &[("k7", 777, 6), ("k12", 1200, 1), ("k15", 1500, 8)],
                &[7, 12, 15],
                BASE_INSTANT,
                "20240101000002000",
            );
            buffer.process_data_block(&mut update2).unwrap();
            // k3's delete is older than commit 1's k3, k9's is newer than base.
            let mut delete2 = delete_block_with_positions_ordered(
                &["k3", "k9"],
                &[Some(8), Some(10)],
                &[3, 9],
                BASE_INSTANT,
            );
            buffer.process_delete_block(&mut delete2).unwrap();
            match way {
                MergeWay::Vectorized => assert!(buffer.vectorized.is_some()),
                MergeWay::PositionMap => buffer.leave_position_merge().unwrap(),
                MergeWay::RecordKey => {
                    assert_eq!(buffer.get_buffer_type(), BufferType::KeyBasedMerge)
                }
            }
            let keys: Vec<String> = (0..20).map(|i| format!("k{i}")).collect();
            let rows: Vec<(&str, i32, i64)> = keys
                .iter()
                .enumerate()
                .map(|(i, k)| (k.as_str(), i as i32, 5))
                .collect();
            let target = schema();
            let mut all: Vec<RecordBatch> = Vec::new();
            for (range, start) in [(0..10, 0u64), (10..15, 10), (15..20, 15)] {
                let batch = base_batch_at(&rows[range], start);
                if let Some(out) = buffer.merge_base_batch(&batch, &target).unwrap() {
                    all.push(out);
                }
            }
            while let Some(b) = buffer.drain_log_only_inserts(&target).unwrap() {
                all.push(b);
            }
            let merged = arrow_select::concat::concat_batches(&target, &all).unwrap();
            let mut out = extract(&merged);
            out.sort();
            out
        }
        let vectorized = run(MergeWay::Vectorized);
        assert_eq!(vectorized, run(MergeWay::PositionMap));
        assert_eq!(vectorized, run(MergeWay::RecordKey));
        let has = |k: &str, c: i32, t: i64| vectorized.contains(&(k.to_string(), c, t));
        assert!(has("k1", 1, 5), "an older log record loses to the base row");
        assert!(has("k2", 200, 5), "a tie goes to the log");
        assert!(
            has("k3", 300, 9),
            "an older delete loses to the newer log update"
        );
        assert!(
            has("k4", 4, 5),
            "a delete older than the base row is obsolete"
        );
        assert!(
            has("k7", 700, 9),
            "the higher-ordered log record wins the fold"
        );
        assert!(has("k12", 12, 5));
        assert!(has("k15", 1500, 8));
        assert!(has("k40", 4000, 1), "an update past the base is emitted");
        for gone in ["k6", "k8", "k9"] {
            assert!(
                !vectorized.iter().any(|(k, _, _)| k == gone),
                "{gone} is deleted"
            );
        }
    }

    /// A data block that would reach the vectorized merge in each fallback case
    /// below: it updates position 2 and is followed by a delete of position 5.
    fn fallback_blocks(base_instant_of_positions: &str, partial: bool) -> (LogBlock, LogBlock) {
        let mut update = data_block_with_positions_at_instant(
            &[("k2", 200, 9)],
            &[2],
            base_instant_of_positions,
            "20240101000001000",
        );
        if partial && let LogBlockContent::Records(records) = &mut update.content {
            for batch in records.data_batches.iter_mut() {
                let mut metadata = batch.schema().metadata().clone();
                metadata.insert(PARTIAL_UPDATE_SCHEMA_KEY.to_string(), "true".to_string());
                let schema = Arc::new(batch.schema().as_ref().clone().with_metadata(metadata));
                *batch = batch.clone().with_schema(schema).unwrap();
            }
        }
        let delete = delete_block_with_positions(&["k5"], &[5], base_instant_of_positions);
        (update, delete)
    }

    /// Merge `blocks` into a 10-row base through `buffer`'s batch path and
    /// return the sorted rows.
    fn merge_ten_rows(
        mut buffer: PositionBasedFileGroupRecordBuffer,
        blocks: (LogBlock, LogBlock),
    ) -> (Vec<(String, i32, i64)>, PositionBasedFileGroupRecordBuffer) {
        let (mut update, mut delete) = blocks;
        buffer.process_data_block(&mut update).unwrap();
        buffer.process_delete_block(&mut delete).unwrap();
        let keys: Vec<String> = (0..10).map(|i| format!("k{i}")).collect();
        let rows: Vec<(&str, i32, i64)> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| (k.as_str(), i as i32, 1))
            .collect();
        let target = schema();
        let mut all = Vec::new();
        if let Some(out) = buffer
            .merge_base_batch(&base_batch_at(&rows, 0), &target)
            .unwrap()
        {
            all.push(out);
        }
        while let Some(b) = buffer.drain_log_only_inserts(&target).unwrap() {
            all.push(b);
        }
        let merged = arrow_select::concat::concat_batches(&target, &all).unwrap();
        let mut out = extract(&merged);
        out.sort();
        (out, buffer)
    }

    /// The same blocks merged by record key, the reference every fallback must
    /// match.
    fn key_merged(
        merge_mode: &str,
        table_config: &[(&str, &str)],
        blocks: (LogBlock, LogBlock),
    ) -> Vec<(String, i32, i64)> {
        let mut buffer = build_buffer_with(merge_mode, table_config, &[]);
        buffer.vectorized = None;
        buffer.fallback_to_key_based().unwrap();
        merge_ten_rows(buffer, blocks).0
    }

    /// Whether `buffer` still needs the record key from the base file.
    fn reads_key(buffer: &mut dyn HoodieFileGroupRecordBuffer) -> bool {
        let reads = buffer.base_columns_unneeded(&schema()).unwrap().is_empty();
        // Only the merge by position alone does without the key, and that is
        // the merge whose base batches may be read larger.
        assert_eq!(buffer.merges_base_by_position(&schema()).unwrap(), !reads);
        reads
    }

    /// Each case returns the key merge's rows, and only the vectorized merge skips the key.
    #[test]
    fn vectorized_merge_falls_back_where_it_does_not_apply() {
        let expected: Vec<(String, i32, i64)> = (0..10)
            .filter(|i| *i != 5)
            .map(|i| {
                if i == 2 {
                    ("k2".to_string(), 200, 9)
                } else {
                    (format!("k{i}"), i, 1)
                }
            })
            .collect();
        let commit = "COMMIT_TIME_ORDERING";

        // Vectorized: positions match the base instant.
        let vectorized = build_buffer();
        assert!(vectorized.vectorized.is_some());
        let (out, mut vectorized) =
            merge_ten_rows(vectorized, fallback_blocks(BASE_INSTANT, false));
        let reference = key_merged(commit, &[], fallback_blocks(BASE_INSTANT, false));
        assert_eq!(out, expected);
        assert_eq!(out, reference);
        assert!(vectorized.vectorized.is_some());
        assert!(!reads_key(&mut vectorized));

        // No record positions in the block: the empty bitmap falls back to
        // the key merge.
        let mut no_positions = build_buffer();
        let mut update = data_block_with_positions(&[("k2", 200, 9)], &[], BASE_INSTANT);
        no_positions.process_data_block(&mut update).unwrap();
        assert!(no_positions.vectorized.is_none());
        assert_eq!(no_positions.get_buffer_type(), BufferType::KeyBasedMerge);
        assert!(reads_key(&mut no_positions));

        // Positions computed against another base file.
        let other = "19990101000000000";
        let (out, mut mismatched) = merge_ten_rows(build_buffer(), fallback_blocks(other, false));
        let reference = key_merged(commit, &[], fallback_blocks(other, false));
        assert!(mismatched.vectorized.is_none());
        assert_eq!(mismatched.get_buffer_type(), BufferType::KeyBasedMerge);
        assert_eq!(out, expected);
        assert_eq!(out, reference);
        assert!(reads_key(&mut mismatched));

        // A partial-update block: still merged by position, through the map.
        let blocks = fallback_blocks(BASE_INSTANT, true);
        let (out, mut partial) = merge_ten_rows(build_buffer(), blocks);
        let reference = key_merged(commit, &[], fallback_blocks(BASE_INSTANT, true));
        assert!(partial.vectorized.is_none());
        assert_eq!(partial.get_buffer_type(), BufferType::PositionBasedMerge);
        assert_eq!(out, reference);
        assert!(reads_key(&mut partial));

        // Event-time ordering takes the vectorized merge too, and matches the key
        // merge without reading the record key.
        let event = "EVENT_TIME_ORDERING";
        let ordering = [("hoodie.table.ordering.fields", "ts")];
        let event_buffer = build_buffer_with(event, &ordering, &[]);
        assert!(event_buffer.vectorized.is_some());
        let blocks = fallback_blocks(BASE_INSTANT, false);
        let (out, mut event_buffer) = merge_ten_rows(event_buffer, blocks);
        let reference = key_merged(event, &ordering, fallback_blocks(BASE_INSTANT, false));
        assert_eq!(out, reference);
        assert!(!reads_key(&mut event_buffer));

        // Event-time ordering with positions from another base file falls back.
        let blocks = fallback_blocks(other, false);
        let (out, mut event_fallback) =
            merge_ten_rows(build_buffer_with(event, &ordering, &[]), blocks);
        let reference = key_merged(event, &ordering, fallback_blocks(other, false));
        assert!(event_fallback.vectorized.is_none());
        assert_eq!(out, reference);
        assert!(reads_key(&mut event_fallback));

        // A custom merger decides from whole rows, so it stays on the row path.
        let custom = build_buffer_with(
            "CUSTOM",
            &[
                (
                    "hoodie.compaction.payload.class",
                    "org.apache.hudi.metadata.HoodieMetadataPayload",
                ),
                (
                    "hoodie.record.merge.strategy.id",
                    "00000000-0000-0000-0000-000000000000",
                ),
            ],
            &[],
        );
        assert!(custom.vectorized.is_none());

        // `hoodie.merge.use.record.positions=false` builds a key-based buffer,
        // which needs every merge column from the base file.
        let mut key_buffer = build_buffer().inner;
        assert!(reads_key(&mut key_buffer));
    }

    /// A record key field that is also the ordering field stays read from the
    /// base file: event-time ordering compares the base row's value.
    #[test]
    fn a_key_field_used_for_ordering_is_never_skipped() {
        let ordering = [("hoodie.table.ordering.fields", "_hoodie_record_key")];
        let mut buffer = build_buffer_with("EVENT_TIME_ORDERING", &ordering, &[]);
        assert!(buffer.vectorized.is_some());
        let mut update = data_block_with_positions(&[("k2", 200, 9)], &[2], BASE_INSTANT);
        buffer.process_data_block(&mut update).unwrap();
        assert!(buffer.base_columns_unneeded(&schema()).unwrap().is_empty());
    }

    /// An update whose base row the base read never produces is emitted once
    /// the base is exhausted.
    #[test]
    fn vectorized_merge_drains_unmatched_updates() {
        let mut buffer = build_buffer();
        let mut block =
            data_block_with_positions(&[("k1", 100, 9), ("k40", 4000, 9)], &[1, 40], BASE_INSTANT);
        buffer.process_data_block(&mut block).unwrap();
        let target = schema();
        let base = base_batch_at(&[("k0", 0, 1), ("k1", 1, 1), ("k2", 2, 1)], 0);
        let merged = buffer.merge_base_batch(&base, &target).unwrap().unwrap();
        let mut rows = extract(&merged);
        rows.sort();
        assert_eq!(
            rows,
            vec![
                ("k0".to_string(), 0, 1),
                ("k1".to_string(), 100, 9),
                ("k2".to_string(), 2, 1)
            ]
        );
        let drained = buffer.drain_log_only_inserts(&target).unwrap().unwrap();
        assert_eq!(extract(&drained), vec![("k40".to_string(), 4000, 9)]);
        assert!(buffer.drain_log_only_inserts(&target).unwrap().is_none());
    }

    /// A block over the merge map's budget hands the kept blocks to the map.
    // Exercises the on-disk spill tier, which only exists with the backend.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn vectorized_merge_respects_budget() {
        let mut tiny = build_buffer_with_reader_config(&[(CONFIG_MERGE_MAX_SIZE, "1")]);
        let mut block = data_block_with_positions(&[("k1", 100, 9)], &[1], BASE_INSTANT);
        tiny.process_data_block(&mut block).unwrap();
        assert!(
            tiny.vectorized.is_none(),
            "past the budget the blocks go to the map"
        );
        assert_eq!(tiny.size(), 1);
    }

    /// `(key, counter, ts)` rows in key order.
    type Rows = Vec<(String, i32, i64)>;

    /// Merges base rows `k0..k3` with the blocks from `ingest`, `way`, and returns the rows and
    /// whether the blocks were still kept when the base was merged.
    fn merge_four_rows(
        reader_config: &[(&str, &str)],
        way: MergeWay,
        ingest: impl Fn(&mut PositionBasedFileGroupRecordBuffer) -> Result<()>,
    ) -> Result<(Rows, bool)> {
        let mut buffer = build_buffer_with_reader_config(reader_config);
        match way {
            MergeWay::Vectorized => {}
            MergeWay::PositionMap => buffer.leave_position_merge()?,
            MergeWay::RecordKey => {
                buffer.vectorized = None;
                buffer.fallback_to_key_based()?;
            }
        }
        ingest(&mut buffer)?;
        let kept = buffer.vectorized.is_some();
        let target = schema();
        let base = base_batch(&[("k0", 0, 1), ("k1", 1, 1), ("k2", 2, 1), ("k3", 3, 1)]);
        let mut all: Vec<RecordBatch> = buffer
            .merge_base_batch(&base, &target)?
            .into_iter()
            .collect();
        while let Some(batch) = buffer.drain_log_only_inserts(&target)? {
            all.push(batch);
        }
        let merged = arrow_select::concat::concat_batches(&target, &all).unwrap();
        Ok((extract(&merged), kept))
    }

    /// Over the hard cap the read ends as the merge by record key ends: it spills, or fails when
    /// the build has no spill tier.
    #[test]
    fn vectorized_merge_honors_the_hard_cap() {
        let capped = [(CONFIG_MAX_PEAK_MEMORY, "64")];
        let run = |way: MergeWay| {
            merge_four_rows(&capped, way, |buffer| {
                let mut block = data_block_with_positions(&[("k1", 100, 9)], &[1], BASE_INSTANT);
                buffer.process_data_block(&mut block)?;
                assert!(
                    buffer.current_in_memory_bytes() <= 64,
                    "the block stays in memory over the hard cap"
                );
                Ok(())
            })
        };
        let by_key = run(MergeWay::RecordKey);
        let by_position = run(MergeWay::Vectorized);
        #[cfg(feature = "spill-rocksdb")]
        {
            let (rows, kept) = by_position.unwrap();
            assert!(!kept, "a block over the hard cap goes to the record map");
            assert_eq!(rows, by_key.unwrap().0);
            assert!(rows.contains(&("k1".to_string(), 100, 9)));
        }
        #[cfg(not(feature = "spill-rocksdb"))]
        {
            let by_key = by_key.unwrap_err();
            assert!(matches!(by_key, CoreError::Unsupported(_)), "{by_key}");
            assert_eq!(by_position.unwrap_err().to_string(), by_key.to_string());
        }
    }

    /// Promoting `ts` from int to long makes the reconciled copy larger than the batch as written,
    /// and the copy counts against the cap.
    #[test]
    fn vectorized_merge_counts_the_reconciled_copy_against_the_hard_cap() {
        let rows = 4096usize;
        let block = || {
            let keys: Vec<String> = (0..rows).map(|i| format!("k{i}")).collect();
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("_hoodie_record_key", DataType::Utf8, false),
                    Field::new("counter", DataType::Int32, false),
                    Field::new("ts", DataType::Int32, false),
                ])),
                vec![
                    Arc::new(StringArray::from(keys)),
                    Arc::new(Int32Array::from(vec![7; rows])),
                    Arc::new(Int32Array::from(vec![9; rows])),
                ],
            )
            .unwrap();
            let positions: Vec<u64> = (0..rows as u64).collect();
            let mut header = HashMap::new();
            header.insert(
                BlockMetadataKey::InstantTime,
                "20240101000001000".to_string(),
            );
            header.insert(
                BlockMetadataKey::RecordPositions,
                encode_positions(&positions),
            );
            header.insert(
                BlockMetadataKey::BaseFileInstantTimeOfRecordPositions,
                BASE_INSTANT.to_string(),
            );
            LogBlock::new(
                LogFormatVersion::V1,
                BlockType::ParquetData,
                header,
                LogBlockContent::Records(RecordBatches::new_with_data_batches(vec![batch])),
                HashMap::new(),
            )
        };
        let mut probe = build_buffer_with_reader_config(&[(CONFIG_MAX_PEAK_MEMORY, "1073741824")]);
        probe.process_data_block(&mut block()).unwrap();
        assert!(probe.vectorized.is_some());
        let kept = probe.current_in_memory_bytes() as usize;
        // The reconciled `ts` takes eight bytes a row; half of that over the kept
        // bytes is a cap the block as written fits under and its copy does not.
        let cap = (kept + rows * 8 / 2).to_string();
        let mut buffer = build_buffer_with_reader_config(&[(CONFIG_MAX_PEAK_MEMORY, cap.as_str())]);
        buffer.process_data_block(&mut block()).unwrap();
        assert!(buffer.vectorized.is_some(), "the block as written fits");
        let merged = buffer.merge_base_batch(&base_batch(&[("k0", 0, 1)]), &schema());
        #[cfg(feature = "spill-rocksdb")]
        {
            merged.unwrap();
            assert!(
                buffer.vectorized.is_none(),
                "the reconciled copy takes the block past the cap"
            );
        }
        #[cfg(not(feature = "spill-rocksdb"))]
        assert!(
            matches!(merged, Err(CoreError::Unsupported(_))) || buffer.vectorized.is_none(),
            "the reconciled copy takes the block past the cap"
        );
    }

    /// A number promoted to a string takes an offset and its digits, more than
    /// the number's own width, and the estimate covers that.
    #[test]
    fn reconcile_copy_bytes_covers_a_number_written_out_as_text() {
        let rows = 4096i64;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("ts", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(
                (0..rows).map(|i| 1_700_000_000_000 + i).collect::<Vec<_>>(),
            ))],
        )
        .unwrap();
        let target = Arc::new(Schema::new(vec![Field::new("ts", DataType::Utf8, false)]));
        let copy = reconcile_batch_to_schema(&batch, &target).unwrap();
        let actual = copy.column(0).get_array_memory_size();
        assert!(
            reconcile_copy_bytes(&batch, &target) >= actual,
            "estimate {} below the {actual} bytes the copy takes",
            reconcile_copy_bytes(&batch, &target)
        );
    }

    /// A block under the hard cap is still merged vectorized.
    #[test]
    fn vectorized_merge_keeps_a_block_under_the_hard_cap() {
        let capped = [(CONFIG_MAX_PEAK_MEMORY, "1048576")];
        let (rows, kept) = merge_four_rows(&capped, MergeWay::Vectorized, |buffer| {
            let mut block = data_block_with_positions(&[("k1", 100, 9)], &[1], BASE_INSTANT);
            buffer.process_data_block(&mut block)?;
            assert!(
                buffer.current_in_memory_bytes() > 0,
                "the kept block counts"
            );
            Ok(())
        })
        .unwrap();
        assert!(kept);
        assert!(rows.contains(&("k1".to_string(), 100, 9)));
    }

    /// The position list copies string ordering values, so the copy counts against the cap.
    #[test]
    fn vectorized_merge_charges_string_ordering_values() {
        let long_key = "k".repeat(1 << 20);
        let ordering = [("hoodie.table.ordering.fields", "_hoodie_record_key")];
        let process = |merge_mode: &str, cap: &str| {
            let mut buffer =
                build_buffer_with(merge_mode, &ordering, &[(CONFIG_MAX_PEAK_MEMORY, cap)]);
            assert!(buffer.vectorized.is_some());
            let mut block =
                data_block_with_positions(&[(long_key.as_str(), 100, 9)], &[1], BASE_INSTANT);
            let outcome = buffer.process_data_block(&mut block);
            (buffer, outcome)
        };

        // Under a 4 MiB cap the block is kept, and its bytes include the copy.
        let (kept, outcome) = process("EVENT_TIME_ORDERING", "4194304");
        outcome.unwrap();
        assert!(kept.vectorized.is_some());
        assert!(
            kept.current_in_memory_bytes() >= 2 << 20,
            "reported {} bytes",
            kept.current_in_memory_bytes()
        );

        // Under a 1.5 MiB cap the batch fits but the batch and the copy do not.
        let (handed_off, outcome) = process("EVENT_TIME_ORDERING", "1572864");
        outcome.unwrap();
        assert!(
            handed_off.vectorized.is_none(),
            "the block goes to the record map"
        );
        assert_eq!(handed_off.size(), 1);

        // Commit-time ordering copies no ordering value, so the block is kept.
        let (commit_time, outcome) = process("COMMIT_TIME_ORDERING", "1572864");
        outcome.unwrap();
        assert!(commit_time.vectorized.is_some());

        // A delete block with a numeric ordering value is charged as before.
        let mut buffer = build_buffer_with(
            "EVENT_TIME_ORDERING",
            &[("hoodie.table.ordering.fields", "ts")],
            &[],
        );
        let mut block =
            delete_block_with_positions_ordered(&["k1"], &[Some(5)], &[1], BASE_INSTANT);
        let LogBlockContent::Records(batches) = &block.content else {
            unreachable!()
        };
        let batch_bytes = batches.delete_batches[0].0.get_array_memory_size();
        buffer.process_delete_block(&mut block).unwrap();
        assert!(buffer.vectorized.is_some());
        assert_eq!(
            buffer.current_in_memory_bytes(),
            (batch_bytes + POSITION_MERGE_ENTRY_BYTES) as u64
        );
    }

    /// A nested string ordering field's bytes are charged like a top-level one.
    #[test]
    fn owned_ordering_bytes_charges_a_nested_string_field() {
        let k = Arc::new(Field::new("k", DataType::Utf8, true));
        let long = "k".repeat(1 << 10);
        let meta = StructArray::from(vec![(
            k.clone(),
            Arc::new(StringArray::from(vec![long.as_str()])) as ArrayRef,
        )]);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "meta",
                meta.data_type().clone(),
                true,
            )])),
            vec![Arc::new(meta) as ArrayRef],
        )
        .unwrap();
        let block = PositionMergeBlock::Data {
            positions: vec![0],
            batches: vec![batch],
        };
        assert!(owned_ordering_bytes(&block, &["meta.k".to_string()]) >= 1 << 10);
    }

    /// The string bytes of a delete block's ordering column are found through
    /// the wrapper union and struct it is decoded as.
    #[test]
    fn string_value_bytes_reads_nested_strings() {
        use arrow_array::{ArrayRef, StructArray, UnionArray};
        use arrow_schema::UnionFields;

        let wrapper = |name: &str, values: ArrayRef| {
            let field = Arc::new(Field::new("value", values.data_type().clone(), true));
            let array: ArrayRef = Arc::new(StructArray::from(vec![(field.clone(), values)]));
            (Field::new(name, array.data_type().clone(), true), array)
        };
        let (long_field, longs) = wrapper("LongWrapper", Arc::new(Int64Array::from(vec![7])));
        let (string_field, strings) =
            wrapper("StringWrapper", Arc::new(StringArray::from(vec!["abcdef"])));
        let union = UnionArray::try_new(
            UnionFields::try_new(vec![0, 1], vec![long_field, string_field]).unwrap(),
            vec![0i8, 1].into(),
            Some(vec![0i32, 0].into()),
            vec![longs.clone(), strings.clone()],
        )
        .unwrap();
        assert_eq!(string_value_bytes(&union), 6);
        assert_eq!(string_value_bytes(longs.as_ref()), 0);
    }

    /// The record map ignores a delete field that the reader schema lacks, so the vectorized
    /// merge has to keep the row as an update too.
    #[test]
    fn vectorized_merge_ignores_a_delete_field_the_reader_schema_lacks() {
        let run = |way: MergeWay| {
            merge_four_rows(&[], way, |buffer| {
                let mut fields: Vec<Field> = schema()
                    .fields()
                    .iter()
                    .map(|f| f.as_ref().clone())
                    .collect();
                fields.push(Field::new("_hoodie_is_deleted", DataType::Boolean, false));
                let batch = RecordBatch::try_new(
                    Arc::new(Schema::new(fields)),
                    vec![
                        Arc::new(StringArray::from(vec!["k1", "k2"])),
                        Arc::new(Int32Array::from(vec![100, 200])),
                        Arc::new(Int64Array::from(vec![9, 9])),
                        Arc::new(BooleanArray::from(vec![true, false])),
                    ],
                )
                .unwrap();
                let mut block = data_block_with_positions(&[], &[1, 2], BASE_INSTANT);
                block.content =
                    LogBlockContent::Records(RecordBatches::new_with_data_batches(vec![batch]));
                buffer.process_data_block(&mut block)
            })
            .unwrap()
        };
        let (vectorized, kept) = run(MergeWay::Vectorized);
        assert!(kept, "the block is merged vectorized");
        assert_eq!(vectorized, run(MergeWay::PositionMap).0);
        assert_eq!(vectorized, run(MergeWay::RecordKey).0);
        assert_eq!(
            vectorized,
            vec![
                ("k0".to_string(), 0, 1),
                ("k1".to_string(), 100, 9),
                ("k2".to_string(), 200, 9),
                ("k3".to_string(), 3, 1),
            ]
        );
    }

    /// Commit-time ordering: the later block wins, although its `ts` is lower.
    #[test]
    fn test_position_duplicate_across_blocks_later_wins() {
        let mut buffer = build_buffer();
        // instant1 updates position 1 (key "b") to counter 50 ...
        let mut block1 = data_block_with_positions_at_instant(
            &[("b", 50, 10)],
            &[1],
            BASE_INSTANT,
            "20240101000001000",
        );
        buffer.process_data_block(&mut block1).unwrap();
        // ... then instant2 updates the SAME position 1 to counter 99.
        let mut block2 = data_block_with_positions_at_instant(
            &[("b", 99, 5)],
            &[1],
            BASE_INSTANT,
            "20240101000002000",
        );
        buffer.process_data_block(&mut block2).unwrap();
        buffer.set_base_file_iterator(vec![base_batch(&[
            ("a", 10, 1),
            ("b", 20, 2),
            ("c", 30, 3),
        ])]);

        let (out, stats) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
        assert_eq!(
            extract(&out),
            vec![
                ("a".into(), 10, 1),
                ("b".into(), 99, 5), // instant2 (the later commit) wins at position 1
                ("c".into(), 30, 3),
            ]
        );
        assert_eq!(stats.num_updates, 1, "one base row updated exactly once");
    }

    /// Drives the batch path, so that base rows and log-only inserts are checked separately.
    #[test]
    fn test_position_out_of_range_drains_as_log_only_insert() {
        let mut buffer = build_buffer();
        // Base has 3 rows (positions 0..3); position 7 is out of range.
        let mut block = data_block_with_positions(&[("z", 77, 9)], &[7], BASE_INSTANT);
        buffer.process_data_block(&mut block).unwrap();
        buffer.set_base_file_iterator(vec![base_batch(&[
            ("a", 10, 1),
            ("b", 20, 2),
            ("c", 30, 3),
        ])]);

        let target = schema();
        let mut base_out: Vec<RecordBatch> = Vec::new();
        while let Some(b) = buffer.next_merged_base_batch(&target).unwrap() {
            base_out.push(b);
        }
        let base_merged = arrow_select::concat::concat_batches(&target, &base_out).unwrap();
        assert_eq!(
            extract(&base_merged),
            vec![
                ("a".into(), 10, 1),
                ("b".into(), 20, 2),
                ("c".into(), 30, 3),
            ],
            "no base row may be touched by the out-of-range position"
        );

        let mut insert_out: Vec<RecordBatch> = Vec::new();
        while let Some(b) = buffer.drain_log_only_inserts(&target).unwrap() {
            insert_out.push(b);
        }
        let inserts = arrow_select::concat::concat_batches(&target, &insert_out).unwrap();
        assert_eq!(
            extract(&inserts),
            vec![("z".into(), 77, 9)],
            "the out-of-range record must drain as a log-only insert with its exact payload"
        );
    }

    /// Positions are absolute in the base file, so updates have to land in later batches too.
    #[test]
    fn test_position_merge_across_multi_row_group_base() {
        let mut buffer = build_buffer();
        // Update global position 3 (batch 2, key "d") and 5 (batch 3, key "f"),
        // and delete global position 2 (batch 2, key "c").
        let mut block =
            data_block_with_positions(&[("d", 44, 9), ("f", 66, 9)], &[3, 5], BASE_INSTANT);
        buffer.process_data_block(&mut block).unwrap();
        let mut delete = delete_block_with_positions(&["c"], &[2], BASE_INSTANT);
        buffer.process_delete_block(&mut delete).unwrap();

        let batches = vec![
            base_batch_at(&[("a", 10, 1), ("b", 20, 2)], 0),
            base_batch_at(&[("c", 30, 3), ("d", 40, 4)], 2),
            base_batch_at(&[("e", 50, 5), ("f", 60, 6)], 4),
        ];
        let base_schema = batches[0].schema();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            batches.into_iter().map(Ok),
            base_schema,
        )));

        let (out, stats) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
        assert_eq!(
            extract(&out),
            vec![
                ("a".into(), 10, 1), // batch 1: untouched
                ("b".into(), 20, 2), // batch 1: untouched
                ("d".into(), 44, 9), // batch 2: updated at global position 3
                ("e".into(), 50, 5), // batch 3: untouched
                ("f".into(), 66, 9), // batch 3: updated at global position 5
            ],
            "updates must land on absolute base-file positions; \"c\" (position 2) deleted"
        );
        assert_eq!(stats.num_updates, 2);
        assert_eq!(stats.num_deletes, 1);
    }

    /// Records that are on disk at the time of the fallback have to be re-keyed too.
    // Exercises the on-disk spill tier, which only exists with the backend.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn test_position_fallback_with_spilled_map_rekeys_all() {
        const N: usize = 200;

        /// Returns the sorted output, and whether the position-keyed block spilled before the
        /// second block forced the fallback.
        fn run(reader_config: &[(&str, &str)]) -> (Vec<(String, i32, i64)>, bool) {
            let mut buffer = build_buffer_with_reader_config(reader_config);
            // Block 1 (valid positions 0..N): every key updated to (1000+i, 1).
            let rows: Vec<(String, i32, i64)> = (0..N)
                .map(|i| (format!("k{i:04}"), 1000 + i as i32, 1))
                .collect();
            let refs: Vec<(&str, i32, i64)> =
                rows.iter().map(|(k, c, t)| (k.as_str(), *c, *t)).collect();
            let positions: Vec<u64> = (0..N as u64).collect();
            let mut block1 = data_block_with_positions_at_instant(
                &refs,
                &positions,
                BASE_INSTANT,
                "20240101000001000",
            );
            buffer.process_data_block(&mut block1).unwrap();
            let spilled = buffer.inner.base.records.spill_fired();

            // Positions of another base file force the fallback.
            let mut block2 = data_block_with_positions_at_instant(
                &[("k0005", 9999, 2), ("zznew", 7, 2)],
                &[5, 200],
                "19990101000000000",
                "20240101000002000",
            );
            buffer.process_data_block(&mut block2).unwrap();
            assert_eq!(buffer.get_buffer_type(), BufferType::KeyBasedMerge);

            // Base: stale (-1, -1) values for every key — the log must win all.
            let base_rows: Vec<(String, i32, i64)> =
                (0..N).map(|i| (format!("k{i:04}"), -1, -1)).collect();
            let base_refs: Vec<(&str, i32, i64)> = base_rows
                .iter()
                .map(|(k, c, t)| (k.as_str(), *c, *t))
                .collect();
            buffer.set_base_file_iterator(vec![base_batch(&base_refs)]);

            let (out, _stats) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
            (extract(&out), spilled)
        }

        // Baseline: default 1 GiB budget → no spill.
        let (baseline, baseline_spilled) = run(&[]);
        assert!(
            !baseline_spilled,
            "baseline (default budget) must not spill for this workload"
        );
        // Full-data expectation: every key carries block 1's value, except
        // "k0005" (overwritten key-based by block 2) plus the new "zznew".
        let mut expected: Vec<(String, i32, i64)> = (0..N)
            .map(|i| (format!("k{i:04}"), 1000 + i as i32, 1))
            .collect();
        expected[5] = ("k0005".to_string(), 9999, 2);
        expected.push(("zznew".to_string(), 7, 2));
        assert_eq!(baseline, expected);

        // Spill-engaged: a 1 KiB budget forces position-keyed entries to the
        // on-disk tier BEFORE the fallback re-keys them.
        let (spilled_out, did_spill) = run(&[("hoodie.memory.merge.max.size", "1024")]);
        assert!(
            did_spill,
            "a 1 KiB merge budget must spill position-keyed entries before the fallback"
        );
        assert_eq!(
            spilled_out, baseline,
            "fallback over a spilled map must produce output identical to the no-spill run"
        );
    }

    /// A tombstone re-keyed by its position string would miss its row, which would come back.
    // Exercises the on-disk spill tier, which only exists with the backend.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn test_spilled_position_delete_survives_fallback_repro() {
        /// Returns the sorted output, and whether the delete spilled before the fallback.
        fn run(reader_config: &[(&str, &str)]) -> (Vec<(String, i32, i64)>, bool) {
            let mut buffer = build_buffer_with_reader_config(reader_config);
            // Delete the row at base position 3 (record key "k00003").
            let mut delete = delete_block_with_positions(&["k00003"], &[3], BASE_INSTANT);
            buffer.process_delete_block(&mut delete).unwrap();
            let spilled = buffer.inner.base.records.spill_fired();

            // Positions of another base file force the fallback.
            let mut block = data_block_with_positions_at_instant(
                &[("k00001", 99, 5)],
                &[1],
                "19990101000000000",
                "20240101000002000",
            );
            buffer.process_data_block(&mut block).unwrap();
            assert_eq!(buffer.get_buffer_type(), BufferType::KeyBasedMerge);

            buffer.set_base_file_iterator(vec![base_batch(&[
                ("k00000", 10, 1),
                ("k00001", 20, 2),
                ("k00002", 30, 3),
                ("k00003", 40, 4),
            ])]);

            let (out, _stats) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
            (extract(&out), spilled)
        }

        // Java-correct expectation: "k00003" (deleted at position 3) is ABSENT;
        // "k00001" carries the post-fallback key-based update.
        let expected: Vec<(String, i32, i64)> = vec![
            ("k00000".into(), 10, 1),
            ("k00001".into(), 99, 5),
            ("k00002".into(), 30, 3),
        ];

        // Control: the default budget keeps the tombstone in memory, with its record key.
        let (control, control_spilled) = run(&[]);
        assert!(!control_spilled, "control (default budget) must not spill");
        assert_eq!(
            control, expected,
            "no-spill control: the position-keyed delete must suppress \"k00003\" after fallback"
        );

        // One byte leaves no in-memory allowance, so even a single tombstone goes to disk.
        let (spilled_out, did_spill) = run(&[("hoodie.memory.merge.max.size", "1")]);
        assert!(
            did_spill,
            "a zero in-memory allowance must spill the position-keyed delete tombstone"
        );
        assert_eq!(
            spilled_out, expected,
            "spilled position-keyed delete tombstone must still suppress its target row after \
             key-based fallback (Java parity) — if this row is present, the tombstone was \
             re-keyed by its position string (spillable_map::record_from_entry) and silently \
             failed to delete"
        );
    }

    /// Records and positions are paired by index, so with unequal counts a delete could hit the
    /// wrong row.
    #[test]
    fn test_delete_block_with_more_records_than_positions_is_refused() {
        let mut buffer = build_buffer();
        // Three deletes, two positions.
        let mut block = delete_block_with_positions(&["k0", "k1", "k2"], &[0, 1], BASE_INSTANT);
        let err = buffer
            .process_delete_block(&mut block)
            .expect_err("a delete block longer than its position list must be refused");
        assert!(
            err.to_string().contains("more records than positions"),
            "the error must say which invariant broke, got: {err}"
        );
    }

    /// The mirror case: more positions than records leaves the zip short, which
    /// is the same disagreement seen from the other side.
    #[test]
    fn test_delete_block_with_more_positions_than_records_is_refused() {
        let mut buffer = build_buffer();
        let mut block = delete_block_with_positions(&["k0"], &[0, 1, 2], BASE_INSTANT);
        let err = buffer
            .process_delete_block(&mut block)
            .expect_err("a position list longer than the delete block must be refused");
        assert!(
            err.to_string().contains("!= position count"),
            "the error must say which invariant broke, got: {err}"
        );
    }

    /// Reading "no positions" as "no rows to match" would drop the block's deletes.
    #[test]
    fn test_empty_position_bitmap_falls_back_to_key_based() {
        let mut buffer = build_buffer();
        assert_eq!(buffer.get_buffer_type(), BufferType::PositionBasedMerge);

        let mut block = delete_block_with_positions(&["k0"], &[], BASE_INSTANT);
        buffer
            .process_delete_block(&mut block)
            .expect("an empty bitmap falls back rather than failing");

        assert_eq!(
            buffer.get_buffer_type(),
            BufferType::KeyBasedMerge,
            "an empty position bitmap must switch the buffer to key-based"
        );
        assert!(
            buffer.contains_log_record("k0"),
            "the delete must survive the fallback, keyed by record key"
        );
    }

    /// Re-keying puts both positions of `dup` under one key, and overwriting would lose one of
    /// the committed updates.
    #[test]
    fn test_fallback_refuses_to_collapse_duplicate_keys() {
        let base = &[("a", 10, 1), ("dup", 20, 2), ("dup", 30, 3)];

        // Control: no fallback, so both positions are merged independently and
        // both updates survive. This is the answer the read is supposed to give.
        let mut buffer = build_buffer();
        let mut block =
            data_block_with_positions(&[("dup", 100, 7), ("dup", 200, 8)], &[1, 2], BASE_INSTANT);
        buffer.process_data_block(&mut block).unwrap();
        buffer.set_base_file_iterator(vec![base_batch(base)]);
        let (out, _) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
        assert_eq!(
            extract(&out),
            vec![
                ("a".into(), 10, 1),
                ("dup".into(), 100, 7),
                ("dup".into(), 200, 8)
            ],
            "merging by position reaches both duplicate rows"
        );

        // Same buffered updates, then a block that forces the fallback.
        let mut buffer = build_buffer();
        let mut block = data_block_with_positions_at_instant(
            &[("dup", 100, 7), ("dup", 200, 8)],
            &[1, 2],
            BASE_INSTANT,
            "20240101000001000",
        );
        buffer.process_data_block(&mut block).unwrap();
        let mut mismatched = data_block_with_positions_at_instant(
            &[("a", 11, 9)],
            &[0],
            "19990101000000000",
            "20240101000002000",
        );
        let err = buffer
            .process_data_block(&mut mismatched)
            .expect_err("collapsing two positions of one key must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("dup"),
            "the error must name the offending record key, got: {msg}"
        );
        assert!(
            msg.contains("hoodie.merge.use.record.positions"),
            "the error must say how to get a correct read instead, got: {msg}"
        );
    }

    /// The same fallback over UNIQUE keys must still succeed — the refusal above
    /// must not turn every fallback into an error.
    #[test]
    fn test_fallback_over_unique_keys_still_succeeds() {
        let mut buffer = build_buffer();
        let mut block = data_block_with_positions_at_instant(
            &[("a", 100, 7), ("b", 200, 8)],
            &[0, 1],
            BASE_INSTANT,
            "20240101000001000",
        );
        buffer.process_data_block(&mut block).unwrap();
        let mut mismatched = data_block_with_positions_at_instant(
            &[("c", 300, 9)],
            &[2],
            "19990101000000000",
            "20240101000002000",
        );
        buffer.process_data_block(&mut mismatched).unwrap();
        assert_eq!(buffer.get_buffer_type(), BufferType::KeyBasedMerge);

        buffer.set_base_file_iterator(vec![base_batch(&[("a", 1, 1), ("b", 2, 2), ("c", 3, 3)])]);
        let (out, _) = Box::new(buffer).merge_and_collect_with_stats().unwrap();
        assert_eq!(
            extract(&out),
            vec![
                ("a".into(), 100, 7),
                ("b".into(), 200, 8),
                ("c".into(), 300, 9)
            ],
            "every re-keyed update must land when the keys are unique"
        );
    }

    /// Cases with a nullable ordering field and the `_hoodie_is_deleted` marker, merged in all
    /// three ways.
    mod wide {
        use super::*;
        use arrow_array::{ArrayRef, BooleanArray};

        /// `(key, counter, ts, _hoodie_is_deleted)`; `ts` is `None` for null.
        type Row<'a> = (&'a str, i32, Option<i64>, bool);

        /// `_hoodie_record_key`, `counter`, a nullable `ts` of `ts_type` (Int64
        /// or Int32) and a nullable `_hoodie_is_deleted`.
        fn wide_schema(ts_type: DataType) -> SchemaRef {
            Arc::new(Schema::new(vec![
                Field::new("_hoodie_record_key", DataType::Utf8, false),
                Field::new("counter", DataType::Int32, false),
                Field::new("ts", ts_type, true),
                Field::new("_hoodie_is_deleted", DataType::Boolean, true),
            ]))
        }

        fn ts_array(schema: &SchemaRef, rows: &[Row]) -> ArrayRef {
            let values = rows.iter().map(|r| r.2);
            match schema.field_with_name("ts").unwrap().data_type() {
                DataType::Int32 => {
                    Arc::new(Int32Array::from_iter(values.map(|v| v.map(|v| v as i32))))
                }
                _ => Arc::new(Int64Array::from_iter(values)),
            }
        }

        fn wide_batch(schema: &SchemaRef, rows: &[Row]) -> RecordBatch {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
                    Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.1))),
                    ts_array(schema, rows),
                    Arc::new(BooleanArray::from_iter(rows.iter().map(|r| Some(r.3)))),
                ],
            )
            .unwrap()
        }

        /// A base batch whose row-index column holds `positions`.
        fn wide_base(schema: &SchemaRef, rows: &[Row], positions: &[Option<i64>]) -> RecordBatch {
            let batch = wide_batch(schema, rows);
            let mut fields: Vec<Field> =
                schema.fields().iter().map(|f| f.as_ref().clone()).collect();
            fields.push(Field::new(
                ROW_INDEX_TEMPORARY_COLUMN_NAME,
                DataType::Int64,
                true,
            ));
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(Int64Array::from(positions.to_vec())));
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
        }

        /// A data block of `rows` at `positions`, written at `instant`.
        fn wide_data_block(
            schema: &SchemaRef,
            rows: &[Row],
            positions: &[u64],
            instant: &str,
        ) -> LogBlock {
            let mut header = HashMap::new();
            header.insert(BlockMetadataKey::InstantTime, instant.to_string());
            if !positions.is_empty() {
                header.insert(
                    BlockMetadataKey::RecordPositions,
                    encode_positions(positions),
                );
            }
            header.insert(
                BlockMetadataKey::BaseFileInstantTimeOfRecordPositions,
                BASE_INSTANT.to_string(),
            );
            LogBlock::new(
                LogFormatVersion::V1,
                BlockType::ParquetData,
                header,
                LogBlockContent::Records(RecordBatches::new_with_data_batches(vec![wide_batch(
                    schema, rows,
                )])),
                HashMap::new(),
            )
        }

        /// `(key, counter, ts)` of every row, sorted, whatever `ts`'s type.
        fn wide_rows(batch: &RecordBatch) -> Vec<(String, i32, Option<i64>)> {
            let keys = batch
                .column_by_name("_hoodie_record_key")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let counters = batch
                .column_by_name("counter")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let ts = batch.column_by_name("ts").unwrap();
            let ts_at = |i: usize| -> Option<i64> {
                if ts.is_null(i) {
                    return None;
                }
                if let Some(a) = ts.as_any().downcast_ref::<Int32Array>() {
                    Some(a.value(i) as i64)
                } else {
                    Some(ts.as_any().downcast_ref::<Int64Array>().unwrap().value(i))
                }
            };
            let mut out: Vec<(String, i32, Option<i64>)> = (0..batch.num_rows())
                .map(|i| (keys.value(i).to_string(), counters.value(i), ts_at(i)))
                .collect();
            out.sort();
            out
        }

        /// One log block of a case: data rows at positions, or a delete block.
        enum Block<'a> {
            Data(Vec<Row<'a>>, Vec<u64>, &'a str),
            Delete(Vec<&'a str>, Vec<Option<i64>>, Vec<u64>),
        }

        /// Merge `blocks` over `base` (batches with their positions) one way, and
        /// return the sorted rows and the buffer.
        fn run(
            way: MergeWay,
            schema: &SchemaRef,
            merge_mode: &str,
            reader_config: &[(&str, &str)],
            blocks: &[Block],
            base: &[(Vec<Row>, Vec<Option<i64>>)],
        ) -> (
            Vec<(String, i32, Option<i64>)>,
            PositionBasedFileGroupRecordBuffer,
        ) {
            let ordering = [("hoodie.table.ordering.fields", "ts")];
            let table_config: &[(&str, &str)] = if merge_mode == "EVENT_TIME_ORDERING" {
                &ordering
            } else {
                &[]
            };
            let mut buffer =
                build_buffer_for(schema.clone(), merge_mode, table_config, reader_config);
            if matches!(way, MergeWay::RecordKey) {
                buffer.vectorized = None;
                buffer.fallback_to_key_based().unwrap();
            }
            for block in blocks {
                match block {
                    Block::Data(rows, positions, instant) => {
                        let mut b = wide_data_block(schema, rows, positions, instant);
                        buffer.process_data_block(&mut b).unwrap();
                    }
                    Block::Delete(keys, ords, positions) => {
                        let mut b = delete_block_with_positions_ordered(
                            keys,
                            ords,
                            positions,
                            BASE_INSTANT,
                        );
                        buffer.process_delete_block(&mut b).unwrap();
                    }
                }
            }
            if matches!(way, MergeWay::PositionMap) {
                buffer.leave_position_merge().unwrap();
            }
            let mut all = Vec::new();
            for (rows, positions) in base {
                let batch = wide_base(schema, rows, positions);
                if let Some(out) = buffer.merge_base_batch(&batch, schema).unwrap() {
                    all.push(out);
                }
            }
            while let Some(b) = buffer.drain_log_only_inserts(schema).unwrap() {
                assert!(b.num_rows() <= DEFAULT_BATCH_SIZE);
                all.push(b);
            }
            let merged = arrow_select::concat::concat_batches(schema, &all).unwrap();
            (wide_rows(&merged), buffer)
        }

        /// Runs `blocks` all three ways, asserts they agree and that the
        /// vectorized way kept its index, and returns the rows.
        fn agree(
            schema: &SchemaRef,
            merge_mode: &str,
            blocks: &[Block],
            base: &[(Vec<Row>, Vec<Option<i64>>)],
        ) -> Vec<(String, i32, Option<i64>)> {
            let (vectorized, buffer) =
                run(MergeWay::Vectorized, schema, merge_mode, &[], blocks, base);
            assert!(buffer.vectorized.is_some(), "the vectorized merge applied");
            let (map, _) = run(MergeWay::PositionMap, schema, merge_mode, &[], blocks, base);
            let (key, _) = run(MergeWay::RecordKey, schema, merge_mode, &[], blocks, base);
            assert_eq!(vectorized, key, "vectorized vs key merge");
            assert_eq!(map, key, "position map vs key merge");
            vectorized
        }

        fn base_rows(n: usize, ts: Option<i64>) -> (Vec<Row<'static>>, Vec<Option<i64>>) {
            let keys: Vec<&'static str> = (0..n)
                .map(|i| &*Box::leak(format!("k{i}").into_boxed_str()))
                .collect();
            let rows = keys
                .iter()
                .enumerate()
                .map(|(i, k)| (*k, i as i32, ts, false))
                .collect();
            (rows, (0..n as i64).map(Some).collect())
        }

        /// A row marked deleted in a data block folds as a data record, not as a delete-block one.
        #[test]
        fn event_time_deleted_rows_in_data_blocks_fold_like_the_key_merge() {
            let schema = wide_schema(DataType::Int64);
            let base = vec![base_rows(8, Some(10))];
            let blocks = vec![
                // k3, k4: a commit-time delete, then a deleted row, older and newer than the base.
                // k5: a deleted row with no ordering value. k6: an update, then an older delete.
                Block::Delete(vec!["k3", "k4"], vec![None, None], vec![3, 4]),
                Block::Data(
                    vec![
                        ("k3", 0, Some(5), true),
                        ("k4", 0, Some(20), true),
                        ("k5", 0, None, true),
                        ("k6", 600, Some(30), false),
                    ],
                    vec![3, 4, 5, 6],
                    "20240101000001000",
                ),
                Block::Data(
                    vec![("k6", 0, Some(25), true)],
                    vec![6],
                    "20240101000002000",
                ),
                // k7: a deleted row newer than the base, then an older delete block.
                Block::Data(
                    vec![("k7", 0, Some(40), true)],
                    vec![7],
                    "20240101000003000",
                ),
                Block::Delete(vec!["k7"], vec![Some(35)], vec![7]),
            ];
            let rows = agree(&schema, "EVENT_TIME_ORDERING", &blocks, &base);
            let keys: Vec<&str> = rows.iter().map(|r| r.0.as_str()).collect();
            assert!(
                keys.contains(&"k3"),
                "the older deleted row loses to the base"
            );
            assert!(!keys.contains(&"k4"));
            assert!(!keys.contains(&"k5"));
            assert!(rows.contains(&("k6".to_string(), 600, Some(30))));
            assert!(!keys.contains(&"k7"));
        }

        /// Null and Int32 `0` ordering values (both the default ordering value)
        /// on the base and log sides merge as the key merge does.
        #[test]
        fn event_time_null_and_zero_orderings_match_the_key_merge() {
            for ts_type in [DataType::Int32, DataType::Int64] {
                let schema = wide_schema(ts_type);
                let base = vec![(
                    vec![
                        ("k0", 0, None, false),
                        ("k1", 1, Some(0), false),
                        ("k2", 2, Some(5), false),
                        ("k3", 3, None, false),
                        ("k4", 4, Some(0), false),
                        ("k5", 5, Some(5), false),
                        ("k6", 6, None, false),
                    ],
                    (0..7).map(Some).collect(),
                )];
                let blocks = vec![
                    Block::Data(
                        vec![
                            ("k0", 100, Some(1), false),
                            ("k1", 101, None, false),
                            ("k2", 102, Some(0), false),
                            ("k3", 103, None, false),
                        ],
                        vec![0, 1, 2, 3],
                        "20240101000001000",
                    ),
                    Block::Delete(vec!["k4", "k5"], vec![Some(0), Some(0)], vec![4, 5]),
                    Block::Data(vec![("k6", 0, Some(0), true)], vec![6], "20240101000002000"),
                ];
                agree(&schema, "EVENT_TIME_ORDERING", &blocks, &base);
            }
        }

        /// Unordered positions are matched row by row, and a null position is never matched.
        #[test]
        fn non_ascending_and_null_base_positions() {
            let schema = wide_schema(DataType::Int64);
            let rows: Vec<Row> = vec![
                ("k3", 3, Some(1), false),
                ("k1", 1, Some(1), false),
                ("k2", 2, Some(1), false),
                ("k0", 0, Some(1), false),
            ];
            let base = vec![(rows.clone(), vec![Some(3), Some(1), Some(2), Some(0)])];
            let blocks = vec![
                Block::Data(
                    vec![("k1", 100, Some(9), false), ("k3", 300, Some(9), false)],
                    vec![1, 3],
                    "20240101000001000",
                ),
                Block::Delete(vec!["k2"], vec![None], vec![2]),
            ];
            for mode in ["COMMIT_TIME_ORDERING", "EVENT_TIME_ORDERING"] {
                let out = agree(&schema, mode, &blocks, &base);
                assert_eq!(
                    out,
                    vec![
                        ("k0".to_string(), 0, Some(1)),
                        ("k1".to_string(), 100, Some(9)),
                        ("k3".to_string(), 300, Some(9)),
                    ]
                );
            }

            let null_base = vec![(rows, vec![Some(3), None, Some(2), Some(0)])];
            let (out, _) = run(
                MergeWay::Vectorized,
                &schema,
                "COMMIT_TIME_ORDERING",
                &[],
                &blocks,
                &null_base,
            );
            assert!(
                out.contains(&("k1".to_string(), 1, Some(1))),
                "a null position is not matched"
            );
            assert!(
                out.contains(&("k1".to_string(), 100, Some(9))),
                "its update is drained as a log-only record"
            );
        }

        /// A budget handoff followed by a fallback ends with the key merge's rows.
        // Exercises the on-disk spill tier, which only exists with the backend.
        #[cfg(feature = "spill-rocksdb")]
        #[test]
        fn budget_handoff_then_a_block_without_positions() {
            let schema = wide_schema(DataType::Int64);
            let base = vec![base_rows(6, Some(1))];
            let blocks = vec![
                Block::Data(
                    vec![("k1", 100, Some(9), false), ("k2", 200, Some(9), false)],
                    vec![1, 2],
                    "20240101000001000",
                ),
                Block::Delete(vec!["k3"], vec![None], vec![3]),
                Block::Data(
                    vec![("k4", 400, Some(9), false)],
                    vec![],
                    "20240101000002000",
                ),
            ];
            for mode in ["COMMIT_TIME_ORDERING", "EVENT_TIME_ORDERING"] {
                let tiny = [(CONFIG_MERGE_MAX_SIZE, "1")];
                let (out, buffer) = run(MergeWay::Vectorized, &schema, mode, &tiny, &blocks, &base);
                assert!(buffer.vectorized.is_none());
                assert_eq!(buffer.get_buffer_type(), BufferType::KeyBasedMerge);
                let (key, _) = run(MergeWay::RecordKey, &schema, mode, &[], &blocks, &base);
                assert_eq!(out, key);
                assert!(out.contains(&("k4".to_string(), 400, Some(9))));
                assert!(!out.iter().any(|r| r.0 == "k3"));
            }
        }

        /// Unmatched updates past one batch's worth drain in chunks of at most
        /// `DEFAULT_BATCH_SIZE` rows (checked in [`run`]) and all come back.
        #[test]
        fn drain_larger_than_a_batch_is_chunked() {
            let schema = wide_schema(DataType::Int64);
            let n = DEFAULT_BATCH_SIZE * 2 + 7;
            let keys: Vec<String> = (0..n).map(|i| format!("u{i:06}")).collect();
            let rows: Vec<Row> = keys
                .iter()
                .map(|k| (k.as_str(), 1, Some(1), false))
                .collect();
            let positions: Vec<u64> = (0..n as u64).map(|i| 100 + i).collect();
            let blocks = vec![Block::Data(rows, positions, "20240101000001000")];
            let base = vec![base_rows(3, Some(1))];
            let out = agree(&schema, "COMMIT_TIME_ORDERING", &blocks, &base);
            assert_eq!(out.len(), n + 3);
            let mut buffer = build_buffer_for(schema.clone(), "COMMIT_TIME_ORDERING", &[], &[]);
            let Block::Data(rows, positions, instant) = &blocks[0] else {
                unreachable!()
            };
            let mut block = wide_data_block(&schema, rows, positions, instant);
            buffer.process_data_block(&mut block).unwrap();
            let mut chunks = Vec::new();
            while let Some(b) = buffer.drain_log_only_inserts(&schema).unwrap() {
                chunks.push(b.num_rows());
            }
            assert_eq!(chunks, vec![DEFAULT_BATCH_SIZE, DEFAULT_BATCH_SIZE, 7]);
        }
    }
}
