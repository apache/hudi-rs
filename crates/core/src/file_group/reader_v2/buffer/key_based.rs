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

//! Mirrors `org.apache.hudi.common.table.read.buffer.KeyBasedFileGroupRecordBuffer`.
//! Buffers log records in a map by record key and merges base rows against it.

use crate::Result;
use crate::file_group::log_file::content::PARTIAL_UPDATE_SCHEMA_KEY;
use crate::file_group::log_file::log_block::{LogBlock, LogBlockContent};
use crate::file_group::reader_v2::buffer::record_buffer::FileGroupRecordBuffer;
use crate::file_group::reader_v2::buffer::record_positions::base_row_position_array;
use crate::file_group::reader_v2::buffer::row_extraction::{
    reconcile_batch_to_schema, records_to_batch,
};
use crate::file_group::reader_v2::buffer::spillable_map::{
    CONFIG_MERGE_MAX_SIZE, MergeMap, SpillConfig, SpillableRecordMap,
};
use crate::file_group::reader_v2::buffer::{BufferType, HoodieFileGroupRecordBuffer};
use crate::file_group::reader_v2::buffered_record::{
    BufferedRecord, BufferedRecords, DeleteRecord, OrderingValue,
};
use crate::file_group::reader_v2::merge_iterator::DEFAULT_BATCH_SIZE;
// `CoreError` / `RecordPayload` are used only by the test-only compaction
// primitive and the unit tests (production compaction lives on the spillable map).
#[cfg(test)]
use crate::error::CoreError;
#[cfg(test)]
use crate::file_group::reader_v2::buffered_record::RecordPayload;
use crate::file_group::reader_v2::reader_context::ReaderContext;
use crate::file_group::reader_v2::record_context::RecordContext;
use crate::file_group::reader_v2::record_merger::{
    BufferedRecordMergerFactory, should_keep_newer_record,
};
use crate::file_group::reader_v2::update_processor::{UpdateStats, create_update_processor};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray,
};
use arrow_buffer::BooleanBufferBuilder;
use arrow_schema::DataType;
use arrow_schema::{Schema, SchemaRef};
use std::collections::HashMap;
use std::sync::Arc;

use crate::file_group::reader_v2::buffer::spillable_map::COMPACTION_LIVE_RATIO;

#[cfg(test)]
use crate::config::table::HudiTableConfig;

/// How the shared merge kernels match a base-file row to a buffered log record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BaseMatch {
    /// Match by record key (key-based merge).
    RecordKey,
    /// Match by base-file row position, read from the row-index column
    /// ([`ROW_INDEX_TEMPORARY_COLUMN_NAME`](super::record_positions::ROW_INDEX_TEMPORARY_COLUMN_NAME)).
    Position,
}

/// Key-based record buffer. Mirrors Java's `KeyBasedFileGroupRecordBuffer`.
#[derive(Debug)]
pub struct KeyBasedFileGroupRecordBuffer {
    /// Common buffer state.
    pub base: FileGroupRecordBuffer,
    emit_delete: bool,

    /// Reader context (mirrors Java's readerContext).
    pub reader_context: Arc<ReaderContext>,

    /// Record context for record-level operations (key extraction, ordering, etc.).
    /// Mirrors Java's `readerContext.getRecordContext()`.
    pub record_context: RecordContext,

    /// `FILL_UNAVAILABLE` marker: a winning column equal to it takes the losing record's value.
    /// `None` turns the rule off.
    unavailable_value: Option<String>,

    /// `IGNORE_DEFAULTS`: a winning column that holds its declared default takes the losing
    /// record's value.
    ignore_defaults: bool,

    /// Per-field `IGNORE_DEFAULTS` rule. A field not in the map follows [`DefaultRetain::OnNull`].
    default_retains: HashMap<String, DefaultRetain>,

    /// Base positions that have a buffered log record, while merging by position. With `None`
    /// every base row is looked up.
    pub(super) position_filter: Option<roaring::RoaringTreemap>,
}

/// When `IGNORE_DEFAULTS` keeps the losing record's value for a field. Reproduces the reference
/// comparison (`==`) in Java's `PartialUpdateHandler.reconcileDefaultValues`.
#[derive(Clone, Debug, PartialEq)]
enum DefaultRetain {
    /// Retain the prior value when the incoming value is null.
    OnNull,
    /// Retain when the incoming integer value equals this (cache-range) default.
    OnInt(i64),
    /// Retain when the incoming boolean value equals this default.
    OnBool(bool),
    /// Never retain — the default can't be matched by Java's reference `==`.
    Never,
}

/// Config key of the `FILL_UNAVAILABLE` marker, the value a source writes for a column it could
/// not capture.
const PARTIAL_UPDATE_UNAVAILABLE_VALUE: &str =
    "hoodie.record.merge.property.hoodie.write.partial.update.unavailable.value";

/// Table config key of the partial-update mode. Mirrors `HoodieTableConfig.PARTIAL_UPDATE_MODE`.
const PARTIAL_UPDATE_MODE: &str = "hoodie.table.partial.update.mode";

/// The [`PARTIAL_UPDATE_MODE`] value that turns on the `IGNORE_DEFAULTS` rule.
const PARTIAL_UPDATE_MODE_IGNORE_DEFAULTS: &str = "IGNORE_DEFAULTS";

impl ReaderContext {
    pub(crate) fn partial_update_rules(&self) -> (Option<&str>, bool) {
        let config = |key| {
            self.hoodie_reader_config
                .get(key)
                .or_else(|| self.table_config.get(key))
        };
        let unavailable = config(PARTIAL_UPDATE_UNAVAILABLE_VALUE)
            .filter(|v| !v.is_empty())
            .map(String::as_str);
        let ignore_defaults = config(PARTIAL_UPDATE_MODE)
            .is_some_and(|v| v.eq_ignore_ascii_case(PARTIAL_UPDATE_MODE_IGNORE_DEFAULTS));
        (unavailable, ignore_defaults)
    }
}

/// Name prefix of the Hudi meta columns.
const HOODIE_META_COLUMN_PREFIX: &str = "_hoodie_";

/// Whether `name` is a record-key or meta column, which a partial-update fill never replaces.
fn is_key_or_meta_column(name: &str, key_field_names: &[String]) -> bool {
    name.starts_with(HOODIE_META_COLUMN_PREFIX) || key_field_names.iter().any(|k| k == name)
}

impl KeyBasedFileGroupRecordBuffer {
    /// Fill the winner's default or unavailable columns from the losing row `source_idx` of
    /// `source`. The flag says whether any column was replaced.
    fn fill_partial(
        &self,
        target: BufferedRecord,
        source: &RecordBatch,
        source_idx: usize,
    ) -> Result<(BufferedRecord, bool)> {
        if self.ignore_defaults {
            reconcile_defaults_from_prior(
                target,
                source,
                source_idx,
                &self.default_retains,
                &self.record_context.record_key_fields,
            )
        } else if let Some(sentinel) = self.unavailable_value.as_deref() {
            fill_unavailable_from_base(
                target,
                source,
                source_idx,
                sentinel,
                &self.record_context.record_key_fields,
            )
        } else {
            Ok((target, false))
        }
    }

    pub fn new(
        reader_context: Arc<ReaderContext>,
        merge_mode: String,
        emit_delete: bool,
    ) -> crate::Result<Self> {
        Self::new_for_read(reader_context, merge_mode, emit_delete, None)
    }

    pub(super) fn new_for_read(
        reader_context: Arc<ReaderContext>,
        merge_mode: String,
        emit_delete: bool,
        changelog_projection: Option<&[String]>,
    ) -> Result<Self> {
        let merger =
            BufferedRecordMergerFactory::create_with(&merge_mode, &reader_context.table_config)?;
        // Get the shared RecordContext from ReaderContext (mirrors Java's
        // readerContext.getRecordContext() returning the same instance).
        let record_context = reader_context.get_record_context().clone();

        let reader_schema = reader_context.schema_handler.required_schema.clone();

        // `prepare_required_schema` creates the delete context, so `None` is a wiring bug.
        let delete_context = reader_context
            .schema_handler
            .delete_context()
            .cloned()
            .ok_or_else(|| {
                crate::error::CoreError::ReadFileSliceError(
                    "DeleteContext must be set on schema_handler by prepare_required_schema() \
                     before constructing the record buffer"
                        .to_string(),
                )
            })?;

        let delete_context = if let Some(ref schema) = reader_schema {
            delete_context.with_reader_schema(schema.clone())
        } else {
            delete_context
        };

        let spill_config = SpillConfig::from_config(&reader_context.hoodie_reader_config)?;
        // `budget_key_present=false` means that the default budget applies.
        log::debug!(
            "[hudi-rs-spill] SpillConfig resolved: max_in_memory_size={} bytes, \
             budget_key_present={} (key '{}')",
            spill_config.max_in_memory_size,
            reader_context
                .hoodie_reader_config
                .contains_key(CONFIG_MERGE_MAX_SIZE),
            CONFIG_MERGE_MAX_SIZE,
        );
        let records = SpillableRecordMap::with_config(spill_config);

        let changelog_schema = if emit_delete {
            let schema = reader_schema.clone().ok_or_else(|| {
                crate::error::CoreError::Schema("emitting deletes requires a reader schema".into())
            })?;
            if schema
                .field_with_name(crate::metadata::meta_field::MetaField::Operation.as_ref())
                .is_err()
            {
                return Err(crate::error::CoreError::Schema(
                    "emitting deletes requires the operation field in the reader schema".into(),
                ));
            }
            Some(schema)
        } else {
            None
        };
        let mut key_fields = Vec::new();
        if let Some(schema) = &changelog_schema {
            key_fields = RecordContext::configured_record_key_fields(&reader_context.table_config);
            // The merge consumes the full schema. Synthesized deletes must
            // be usable after the caller's output projection is applied.
            if key_fields.iter().any(|field| {
                schema.index_of(field).is_err()
                    || changelog_projection.is_some_and(|projection| !projection.contains(field))
            }) {
                key_fields.clear();
            }
        }
        let encoded_single_key = emit_delete
            && RecordContext::should_encode_single_complex_key_field(
                &reader_context.table_config,
                false,
                key_fields.len(),
            );
        let update_processor =
            create_update_processor(changelog_schema, key_fields, encoded_single_key);
        let mut base = FileGroupRecordBuffer::new(
            merge_mode,
            merger,
            update_processor,
            reader_schema,
            records,
        );
        base.delete_context = Some(delete_context);

        let (unavailable_value, ignore_defaults) = reader_context.partial_update_rules();
        let unavailable_value = unavailable_value.map(str::to_owned);

        // The data schema carries the declared defaults. Without a schema every field is `OnNull`.
        let default_retains = if ignore_defaults {
            reader_context
                .schema_handler
                .data_schema_json
                .as_deref()
                .or(reader_context.schema_handler.reader_schema_json.as_deref())
                .map(parse_default_retains)
                .unwrap_or_default()
        } else {
            HashMap::new()
        };

        Ok(Self {
            base,
            emit_delete,
            reader_context,
            record_context,
            unavailable_value,
            ignore_defaults,
            default_retains,
            position_filter: None,
        })
    }

    /// Whether a partial-update rule has to read the losing row when a record wins.
    pub(super) fn has_partial_update_rules(&self) -> bool {
        self.ignore_defaults || self.unavailable_value.is_some()
    }

    /// Take the log record that matches a base row out of the map and merge the two.
    /// Mirrors Java's `KeyBasedFileGroupRecordBuffer.hasNextBaseRecord`.
    pub(super) fn has_next_base_record_at(
        &mut self,
        base_batch: &Arc<RecordBatch>,
        row_idx: usize,
        base_match: BaseMatch,
    ) -> Result<bool> {
        // Only the key and the ordering value are read from this slice.
        let row = base_batch.slice(row_idx, 1);
        let keys = self.record_context.get_record_keys(&row)?;
        // The base record keeps its record key even when the lookup is by position.
        let record_key = keys[0].clone();
        let lookup_key = match base_match {
            BaseMatch::RecordKey => record_key.clone(),
            BaseMatch::Position => base_row_position_array(base_batch)?
                .value(row_idx)
                .to_string(),
        };
        let log_record = self.base.records.remove(&lookup_key)?;

        // Event-time `final_merge` compares ordering values, so the base record has to carry one.
        let base_ordering = self
            .record_context
            .get_ordering_values(&row)?
            .and_then(|mut v| v.drain(..).next().flatten());

        // The base record is a zero-copy BatchRef into the shared base batch
        // (no per-row `base_row.clone()` allocation).
        let base_record =
            BufferedRecord::new_batch_ref(record_key, base_batch.clone(), row_idx, base_ordering);

        self.base
            .has_next_base_record(&base_record, log_record.as_ref())
    }

    /// Find the next merged record: base rows first, then the log records no base row matched.
    /// Mirrors Java's `KeyBasedFileGroupRecordBuffer.doHasNext`.
    pub(super) fn do_has_next_matched(&mut self, base_match: BaseMatch) -> Result<bool> {
        // Handle merging: iterate base file rows. `?` propagates a base source
        // error instead of ending iteration early (which would drop rows).
        while let Some((base_batch, row_idx)) = self.base.next_base_row()? {
            if self.has_next_base_record_at(&base_batch, row_idx, base_match)? {
                return Ok(true);
            }
        }

        // Handle records solely from log files
        self.base.has_next_log_record()
    }

    /// Pull the next non-empty batch from the buffer's own base source and merge it.
    pub(super) fn pull_and_merge_next_base_batch(
        &mut self,
        target_schema: &SchemaRef,
        base_match: BaseMatch,
    ) -> Result<Option<RecordBatch>> {
        loop {
            let source = match self.base.base_file_source.as_mut() {
                Some(s) => s,
                None => return Ok(None),
            };
            let base_batch = match source.next() {
                None => {
                    self.base.base_file_source = None;
                    return Ok(None);
                }
                Some(Ok(b)) => b,
                Some(Err(e)) => {
                    self.base.base_file_source = None;
                    log::error!(
                        "[KeyBasedBuffer] base file source error in \
                         pull_and_merge_next_base_batch: {e}"
                    );
                    return Err(crate::error::CoreError::ReadFileSliceError(format!(
                        "base file source error: {e}"
                    )));
                }
            };
            if base_batch.num_rows() == 0 {
                continue; // skip empty source batches
            }
            return self.merge_one_base_batch_kernel(&base_batch, target_schema, base_match);
        }
    }

    /// Merge one base batch against the log map: the kept base rows, then the rows the log won.
    /// The first base row that matches a log record consumes it.
    pub(super) fn merge_one_base_batch_kernel(
        &mut self,
        base: &RecordBatch,
        target_schema: &SchemaRef,
        base_match: BaseMatch,
    ) -> Result<Option<RecordBatch>> {
        let num_rows = base.num_rows();
        if num_rows == 0 {
            return Ok(None);
        }

        // Keys are borrowed from the key column; a position is looked up as its decimal string.
        let key_array = match base_match {
            BaseMatch::RecordKey => Some(self.record_context.record_key_array(base)?),
            BaseMatch::Position => None,
        };
        let position_array = match base_match {
            BaseMatch::Position => Some(base_row_position_array(base)?),
            BaseMatch::RecordKey => None,
        };
        let position_filter = match base_match {
            BaseMatch::Position => self.position_filter.take(),
            BaseMatch::RecordKey => None,
        };
        let result = self.merge_one_base_batch_kernel_inner(
            base,
            target_schema,
            base_match,
            key_array.as_ref(),
            position_array,
            position_filter.as_ref(),
        );
        if position_filter.is_some() {
            self.position_filter = position_filter;
        }
        result
    }

    /// The body of [`Self::merge_one_base_batch_kernel`], with the per-row key
    /// sources resolved and the position filter borrowed out of `self`.
    fn merge_one_base_batch_kernel_inner(
        &mut self,
        base: &RecordBatch,
        target_schema: &SchemaRef,
        base_match: BaseMatch,
        key_array: Option<&StringArray>,
        position_array: Option<&Int64Array>,
        position_filter: Option<&roaring::RoaringTreemap>,
    ) -> Result<Option<RecordBatch>> {
        let num_rows = base.num_rows();
        // A base batch none of whose positions has a log record merges to
        // itself: skip the per-row loop.
        if let (Some(positions), Some(filter)) = (position_array, position_filter)
            && positions.null_count() == 0
            && let (Some(lo), Some(hi)) = (
                arrow::compute::min(positions),
                arrow::compute::max(positions),
            )
            && lo >= 0
            && filter.range_cardinality(lo as u64..=hi as u64) == 0
        {
            return Ok(Some(if base.schema() == *target_schema {
                base.clone()
            } else {
                reconcile_batch_to_schema(base, target_schema)?
            }));
        }
        let orderings = self.record_context.ordering_accessor(base)?;

        // Bit-packed keep-mask (1 bit/row) built directly, vs a `Vec<bool>`
        // (1 byte/row) that arrow would then re-pack into a bitmap.
        let mut keep = BooleanBufferBuilder::new(num_rows);
        let mut replacements: Vec<BufferedRecord> = Vec::new();
        // Whether a log schema is partial, by address. Holding the `Arc` keeps a later schema from
        // reusing the address.
        let mut partial_by_schema: HashMap<usize, (SchemaRef, bool)> = HashMap::new();
        // Tracks whether any base row is actually dropped; drives the all-keep
        // short-circuit below.
        let mut any_dropped = false;
        let merge_mode = self.base.record_merge_mode.as_str();
        // Partial-update sentinel (cloned once per batch; `None` on the common
        // path so the hot loop skips the toasted-value blend entirely).
        let unavailable_value = self.unavailable_value.clone();
        let ignore_defaults = self.ignore_defaults;
        let default_retains = self.default_retains.clone();
        // Record-key field name(s) — the columns the partial-update blends skip.
        let key_field_names = self.record_context.record_key_fields.clone();

        for idx in 0..num_rows {
            // Owns a position's decimal string so that `key` can borrow it.
            let position_key_buf;
            let key: &str = match base_match {
                BaseMatch::RecordKey => key_array.as_ref().unwrap().value(idx),
                BaseMatch::Position => {
                    let position = position_array.as_ref().unwrap().value(idx);
                    if let Some(filter) = position_filter
                        && (position < 0 || !filter.contains(position as u64))
                    {
                        keep.append(true);
                        continue;
                    }
                    position_key_buf = position.to_string();
                    position_key_buf.as_str()
                }
            };
            let log_rec_opt = self.base.records.remove(key)?;
            match log_rec_opt {
                None => keep.append(true),
                Some(log_rec) => {
                    // Build the base ordering value only now — on a conflict row.
                    let base_ordering = orderings.value_at(idx);

                    // Any mode that `pick_winner` cannot decide needs whole records.
                    if !pick_winner_decides(merge_mode) {
                        let base_rec = BufferedRecord::new_data(
                            key.to_string(),
                            base.slice(idx, 1),
                            base_ordering.clone(),
                        );
                        let merged = self
                            .base
                            .buffered_record_merger
                            .final_merge(&base_rec, &log_rec)?;
                        let emitted = self.base.update_processor.process_update(
                            key,
                            Some(&base_rec),
                            &merged,
                            merged.is_delete(),
                        )?;
                        keep.append(false);
                        any_dropped = true;
                        replacements.extend(emitted);
                        continue;
                    }

                    let winner = pick_winner(merge_mode, &log_rec, &base_ordering);
                    // A key in both base and log is an update, or a delete if a delete wins.
                    if !self.emit_delete {
                        self.base.update_processor.process_update(
                            key,
                            Some(&log_rec),
                            &log_rec,
                            matches!(winner, Winner::LogDelete),
                        )?;
                    }
                    match winner {
                        Winner::Base => {
                            // A partial-update rule fills the winning base row from the loser.
                            // Without one the loser is not sliced out of its batch.
                            let loser = if ignore_defaults || unavailable_value.is_some() {
                                log_rec.get_record()
                            } else {
                                None
                            };
                            let filled = match loser {
                                Some(loser) if ignore_defaults => {
                                    let base_rec = BufferedRecord::new_data(
                                        key.to_string(),
                                        base.slice(idx, 1),
                                        base_ordering.clone(),
                                    );
                                    let (rec, changed) = reconcile_defaults_from_prior(
                                        base_rec,
                                        &loser,
                                        0,
                                        &default_retains,
                                        &key_field_names,
                                    )?;
                                    changed.then_some(rec)
                                }
                                Some(loser) => match unavailable_value.as_deref() {
                                    Some(sentinel) => {
                                        let base_rec = BufferedRecord::new_data(
                                            key.to_string(),
                                            base.slice(idx, 1),
                                            base_ordering.clone(),
                                        );
                                        let (rec, changed) = fill_unavailable_from_base(
                                            base_rec,
                                            &loser,
                                            0,
                                            sentinel,
                                            &key_field_names,
                                        )?;
                                        changed.then_some(rec)
                                    }
                                    None => None,
                                },
                                // Losing log record is a delete tombstone (no
                                // columns) → nothing to fill from.
                                None => None,
                            };
                            match filled {
                                Some(rec) => {
                                    keep.append(false);
                                    any_dropped = true;
                                    replacements.push(rec);
                                }
                                None => keep.append(true),
                            }
                        }
                        Winner::LogDelete => {
                            keep.append(false);
                            any_dropped = true;
                            if self.emit_delete {
                                replacements.extend(
                                    self.base
                                        .update_processor
                                        .process_update(key, None, &log_rec, true)?,
                                );
                            }
                        }
                        Winner::LogData => {
                            keep.append(false);
                            any_dropped = true;
                            // A batch's records share its schema, so ask once per schema.
                            let is_partial = match log_rec.schema() {
                                Some(schema) => {
                                    let ptr = Arc::as_ptr(&schema) as usize;
                                    partial_by_schema
                                        .entry(ptr)
                                        .or_insert_with(|| {
                                            let partial = schema_is_partial(&schema, target_schema);
                                            (schema, partial)
                                        })
                                        .1
                                }
                                None => false,
                            };
                            // A partial record can hold the marker too: fill, then overlay.
                            let log_rec = match unavailable_value.as_deref() {
                                Some(sentinel) => {
                                    fill_unavailable_from_base(
                                        log_rec,
                                        base,
                                        idx,
                                        sentinel,
                                        &key_field_names,
                                    )?
                                    .0
                                }
                                None => log_rec,
                            };
                            // Only a partial record is sliced out of its batch.
                            let partial_row = if is_partial {
                                log_rec.get_record()
                            } else {
                                None
                            };
                            let rec = match partial_row {
                                Some(lb) => {
                                    let merged = overlay_partial_over_prior(
                                        &lb,
                                        &base.slice(idx, 1),
                                        target_schema,
                                    )?;
                                    BufferedRecord::new_data(
                                        log_rec.record_key,
                                        merged,
                                        log_rec.ordering_value,
                                    )
                                }
                                // `IGNORE_DEFAULTS` applies to a full-schema record only.
                                _ if ignore_defaults => {
                                    reconcile_defaults_from_prior(
                                        log_rec,
                                        base,
                                        idx,
                                        &default_retains,
                                        &key_field_names,
                                    )?
                                    .0
                                }
                                _ => log_rec,
                            };
                            if self.emit_delete {
                                // A log winner replaces the base row.
                                replacements.extend(self.base.update_processor.process_update(
                                    key,
                                    Some(&rec),
                                    &rec,
                                    false,
                                )?);
                            } else {
                                replacements.push(rec);
                            }
                        }
                    }
                }
            }
        }

        // Nothing was dropped or replaced, so the output is the base batch itself.
        if !any_dropped && replacements.is_empty() {
            return Ok(Some(if base.schema() == *target_schema {
                base.clone()
            } else {
                reconcile_batch_to_schema(base, target_schema)?
            }));
        }

        // Apply the keep-mask in ONE Arrow kernel call (vs N per-row slices).
        let mask = BooleanArray::new(keep.finish(), None);
        let kept = arrow::compute::filter_record_batch(base, &mask).map_err(|e| {
            crate::error::CoreError::ReadFileSliceError(format!(
                "filter_record_batch failed in merge_one_base_batch_kernel: {e}"
            ))
        })?;

        // The base batch may still differ from the target in nested child field names.
        let kept = if kept.schema() == *target_schema {
            kept
        } else {
            reconcile_batch_to_schema(&kept, target_schema)?
        };

        if replacements.is_empty() {
            return Ok(Some(kept));
        }

        // Build the replacement batch from the sparse log-winning records.
        let repl_batch = records_to_batch(replacements, target_schema.clone())?;
        if repl_batch.num_rows() == 0 {
            return Ok(Some(kept));
        }

        // One concat of two batches: the kept rows and the replacements.
        let refs: Vec<&RecordBatch> = vec![&kept, &repl_batch];
        arrow::compute::concat_batches(target_schema, refs)
            .map(Some)
            .map_err(|e| {
                crate::error::CoreError::ReadFileSliceError(format!(
                    "concat_batches failed in merge_one_base_batch_kernel: {e}"
                ))
            })
    }

    /// The schema that decides whether a log record is partial (see [`schema_is_partial`]).
    fn log_partial_target(&self) -> Option<&SchemaRef> {
        let handler = &self.reader_context.schema_handler;
        if handler.reader_schema_json.is_some() {
            self.base.reader_schema.as_ref()
        } else {
            handler
                .data_schema
                .as_ref()
                .or(self.base.reader_schema.as_ref())
        }
    }

    /// Merge one log record into the map. `inc_is_partial` says whether it is partial, see
    /// [`schema_is_partial`].
    fn process_data_record(
        &mut self,
        record: BufferedRecord,
        key: String,
        inc_is_partial: bool,
    ) -> Result<()> {
        self.base.total_log_records += 1;

        // Checked first: a partial record takes this fold, not the full-schema fill below.
        if inc_is_partial {
            // The winner supplies every column it carries, the loser only those the winner lacks.
            // The result has the winner's ordering value.
            let merger = &self.base.buffered_record_merger;
            let commit_time_ordering = self.base.record_merge_mode == "COMMIT_TIME_ORDERING";
            let sentinel = self.unavailable_value.as_deref();
            let key_field_names = &self.record_context.record_key_fields;
            self.base.records.merge_in_place_owned(key, |existing| {
                // Folding needs columns on both sides. With no prior, or a prior that
                // is a delete tombstone, the ordering comparison alone decides.
                let Some((prior, prior_batch, ib)) = existing
                    .and_then(|prior| Some((prior, prior.get_record()?, record.get_record()?)))
                else {
                    return merger.delta_merge(&record, existing);
                };
                let union = union_schema(&ib.schema(), &prior_batch.schema());
                let new_wins = commit_time_ordering || should_keep_newer_record(prior, &record);
                let (winner, loser, ordering_value) = if new_wins {
                    (&ib, &prior_batch, record.ordering_value.clone())
                } else {
                    (&prior_batch, &ib, prior.ordering_value.clone())
                };
                let merged = BufferedRecord::new_data(
                    record.record_key.clone(),
                    overlay_partial_over_prior(winner, loser, &union)?,
                    ordering_value,
                );
                // FILL_UNAVAILABLE: a sentinel here came from the winner, unless the
                // loser holds it too, so filling from the loser fills the winner.
                Ok(Some(match sentinel {
                    Some(sentinel) => {
                        fill_unavailable_from_base(merged, loser, 0, sentinel, key_field_names)?.0
                    }
                    None => merged,
                }))
            })?;
        } else if self.ignore_defaults || self.unavailable_value.is_some() {
            // The winner is filled from the loser, whichever of the two arrived first.
            // The fill leaves `ordering_value` alone, so it cannot change the winner.
            let stored = match self.base.records.get(&key)? {
                None => record, // no prior: nothing to fill from; store as-is.
                Some(prior) => {
                    let new_wins = self.base.record_merge_mode == "COMMIT_TIME_ORDERING"
                        || should_keep_newer_record(&prior, &record);
                    if new_wins {
                        match prior.get_record() {
                            Some(prior_batch) => self.fill_partial(record, &prior_batch, 0)?.0,
                            // Prior is a delete tombstone → nothing to fill from.
                            None => record,
                        }
                    } else {
                        // Existing wins: back-fill existing from the incoming loser.
                        match record.get_record() {
                            Some(incoming_batch) => self.fill_partial(prior, &incoming_batch, 0)?.0,
                            // Incoming is a tombstone (no columns) → keep existing.
                            None => prior,
                        }
                    }
                }
            };
            self.base.records.insert(key, stored)?;
        } else {
            let merger = &self.base.buffered_record_merger;
            self.base
                .records
                .merge_in_place_owned(key, |existing| merger.delta_merge(&record, existing))?;
        }

        // Track peak merge-map size.
        let len = self.base.records.len() as u64;
        if len > self.base.merge_map_peak_entries {
            self.base.merge_map_peak_entries = len;
        }

        Ok(())
    }
}

/// Outcome of a base-vs-log row conflict in [`KeyBasedFileGroupRecordBuffer::merge_one_base_batch_kernel`].
#[derive(Debug)]
enum Winner {
    /// Base row wins; drop the log entry after any partial-update fill from it.
    Base,
    /// Log data wins; drop the base row, emit the log record.
    LogData,
    /// Log delete wins; drop both, or emit the delete when the read asks for deletes.
    LogDelete,
}

/// Whether [`pick_winner`] can decide this merge mode from ordering values alone.
fn pick_winner_decides(merge_mode: &str) -> bool {
    matches!(merge_mode, "COMMIT_TIME_ORDERING" | "EVENT_TIME_ORDERING")
}

/// Decide between a log record and a base row without building a record for the base row.
/// Must agree with `BufferedRecordMerger::final_merge` for the two ordering modes.
fn pick_winner(
    merge_mode: &str,
    log: &BufferedRecord,
    base_ordering: &Option<OrderingValue>,
) -> Winner {
    // A delete with the default ordering value applies whatever the base row's value is.
    if log.is_delete() {
        let delete_obsolete = merge_mode != "COMMIT_TIME_ORDERING"
            && match (&log.ordering_value, base_ordering) {
                (Some(d), Some(b)) => !d.is_default() && d.is_same_class(b) && b > d,
                _ => false,
            };
        return if delete_obsolete {
            Winner::Base
        } else {
            Winner::LogDelete
        };
    }

    let log_wins = if merge_mode == "COMMIT_TIME_ORDERING" {
        true
    } else {
        match (&log.ordering_value, base_ordering) {
            // Values of different types cannot be compared, so the log record wins.
            (Some(l), Some(b)) => !l.is_same_class(b) || l >= b,
            _ => true,
        }
    };
    if log_wins {
        Winner::LogData
    } else {
        Winner::Base
    }
}

/// Whether row 0 of a string or binary array equals the unavailable-value `sentinel`.
fn array_value_equals_sentinel(arr: &dyn Array, sentinel: &str) -> bool {
    if arr.is_null(0) {
        return false;
    }
    match arr.data_type() {
        DataType::Utf8 => arr
            .as_any()
            .downcast_ref::<StringArray>()
            .is_some_and(|a| a.value(0) == sentinel),
        DataType::LargeUtf8 => arr
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .is_some_and(|a| a.value(0) == sentinel),
        DataType::Binary => arr
            .as_any()
            .downcast_ref::<BinaryArray>()
            .is_some_and(|a| a.value(0) == sentinel.as_bytes()),
        DataType::LargeBinary => arr
            .as_any()
            .downcast_ref::<LargeBinaryArray>()
            .is_some_and(|a| a.value(0) == sentinel.as_bytes()),
        _ => false,
    }
}

/// `FILL_UNAVAILABLE`: replace each column of the winner `log_rec` that equals `sentinel` with
/// the value in the losing row. The flag says whether any column changed.
fn fill_unavailable_from_base(
    log_rec: BufferedRecord,
    base: &RecordBatch,
    base_row_idx: usize,
    sentinel: &str,
    key_field_names: &[String],
) -> Result<(BufferedRecord, bool)> {
    let log_batch = match log_rec.get_record() {
        Some(b) => b,
        None => return Ok((log_rec, false)),
    };
    let base_row = base.slice(base_row_idx, 1);
    let base_schema = base_row.schema();
    let log_schema = log_batch.schema();

    let mut changed = false;
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(log_batch.num_columns());
    for (i, field) in log_schema.fields().iter().enumerate() {
        let log_col = log_batch.column(i);
        // Key and meta columns always stay the winner's own.
        if is_key_or_meta_column(field.name(), key_field_names) {
            cols.push(log_col.clone());
            continue;
        }
        if array_value_equals_sentinel(log_col.as_ref(), sentinel)
            && let Ok(bidx) = base_schema.index_of(field.name())
        {
            let base_col = base_row.column(bidx);
            // A column of another type is left alone, so the batch still fits its schema.
            if base_col.data_type() == field.data_type() {
                cols.push(base_col.clone());
                changed = true;
                continue;
            }
        }
        cols.push(log_col.clone());
    }

    if !changed {
        return Ok((log_rec, false));
    }
    let blended = RecordBatch::try_new(log_schema.clone(), cols).map_err(|e| {
        crate::error::CoreError::ReadFileSliceError(format!(
            "fill_unavailable_from_base failed to rebuild record: {e}"
        ))
    })?;
    Ok((
        BufferedRecord::new_data(log_rec.record_key, blended, log_rec.ordering_value),
        true,
    ))
}

/// `IGNORE_DEFAULTS`: replace each column of the winner `log_rec` that holds its default with
/// the value in the losing row of `prior`. The flag says whether any column changed.
fn reconcile_defaults_from_prior(
    log_rec: BufferedRecord,
    prior: &RecordBatch,
    prior_row_idx: usize,
    default_retains: &HashMap<String, DefaultRetain>,
    key_field_names: &[String],
) -> Result<(BufferedRecord, bool)> {
    let log_batch = match log_rec.get_record() {
        Some(b) => b,
        None => return Ok((log_rec, false)),
    };
    let prior_row = prior.slice(prior_row_idx, 1);
    let prior_schema = prior_row.schema();
    let log_schema = log_batch.schema();

    let mut changed = false;
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(log_batch.num_columns());
    for (i, field) in log_schema.fields().iter().enumerate() {
        let log_col = log_batch.column(i);
        // Key and meta columns always stay the winner's own.
        if is_key_or_meta_column(field.name(), key_field_names) {
            cols.push(log_col.clone());
            continue;
        }
        // A field with no declared default retains on null (OnNull); one with a
        // declared default retains when the incoming value equals that default.
        let retain = default_retains
            .get(field.name())
            .unwrap_or(&DefaultRetain::OnNull);
        if value_is_default(log_col.as_ref(), retain)
            && let Ok(pidx) = prior_schema.index_of(field.name())
        {
            let prior_col = prior_row.column(pidx);
            // A column of another type is left alone, so the batch still fits its schema.
            if prior_col.data_type() == field.data_type() {
                cols.push(prior_col.clone());
                changed = true;
                continue;
            }
        }
        cols.push(log_col.clone());
    }

    if !changed {
        return Ok((log_rec, false));
    }
    let blended = RecordBatch::try_new(log_schema.clone(), cols).map_err(|e| {
        crate::error::CoreError::ReadFileSliceError(format!(
            "reconcile_defaults_from_prior failed to rebuild record: {e}"
        ))
    })?;
    Ok((
        BufferedRecord::new_data(log_rec.record_key, blended, log_rec.ordering_value),
        true,
    ))
}

/// True if the array's value at row 0 equals the field's declared default under
/// `retain` (so IGNORE_DEFAULTS should retain the prior value for this column).
fn value_is_default(arr: &dyn Array, retain: &DefaultRetain) -> bool {
    match retain {
        DefaultRetain::OnNull => arr.is_null(0),
        DefaultRetain::Never => false,
        DefaultRetain::OnBool(b) => {
            !arr.is_null(0)
                && arr
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .is_some_and(|a| a.value(0) == *b)
        }
        DefaultRetain::OnInt(d) => {
            if arr.is_null(0) {
                return false;
            }
            // Avro int → Arrow Int32, Avro long → Arrow Int64. (No Avro byte/short.)
            match arr.data_type() {
                DataType::Int32 => arr
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .is_some_and(|a| i64::from(a.value(0)) == *d),
                DataType::Int64 => arr
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .is_some_and(|a| a.value(0) == *d),
                _ => false,
            }
        }
    }
}

/// The `IGNORE_DEFAULTS` rule of each field of an Avro record schema, empty if it cannot be read.
fn parse_default_retains(avro_json: &str) -> HashMap<String, DefaultRetain> {
    let mut out = HashMap::new();
    let schema = match apache_avro::Schema::parse_str(avro_json) {
        Ok(s) => s,
        Err(_) => return out,
    };
    if let apache_avro::Schema::Record(record) = schema {
        for field in &record.fields {
            out.insert(field.name.clone(), default_retain_for(field));
        }
    }
    out
}

/// Derive a field's [`DefaultRetain`] from its declared Avro default, faithful to
/// Java's `toJavaDefaultValue` + reference `==` (see [`DefaultRetain`] docs).
fn default_retain_for(field: &apache_avro::schema::RecordField) -> DefaultRetain {
    use serde_json::Value;
    match &field.default {
        None | Some(Value::Null) => DefaultRetain::OnNull,
        Some(Value::Bool(b)) => DefaultRetain::OnBool(*b),
        Some(Value::Number(n)) => {
            // Only integer-family defaults in the JVM cache range can match via
            // `==`; float/double are never cached, and Avro has no byte/short.
            match (field_is_integer(&field.schema), n.as_i64()) {
                (true, Some(v)) if (-128..=127).contains(&v) => DefaultRetain::OnInt(v),
                _ => DefaultRetain::Never,
            }
        }
        // string / bytes / array / object defaults: Java's `==` never matches.
        Some(_) => DefaultRetain::Never,
    }
}

/// True if the field's schema (or the non-null branch of a nullable union) is an
/// Avro integer family type (`int`/`long`) — the types the JVM caches boxes for.
fn field_is_integer(schema: &apache_avro::Schema) -> bool {
    use apache_avro::Schema as S;
    match schema {
        S::Int | S::Long => true,
        S::Union(union) => union
            .variants()
            .iter()
            .any(|v| matches!(v, S::Int | S::Long)),
        _ => false,
    }
}

/// Whether a record is partial: its block is marked so, or it lacks a field of the target.
/// Fields are compared by name, not count, because it can also carry extra meta columns.
pub(crate) fn schema_is_partial(record_schema: &Schema, target_schema: &Schema) -> bool {
    record_schema
        .metadata()
        .get(PARTIAL_UPDATE_SCHEMA_KEY)
        .is_some_and(|v| v == "true")
        || target_schema
            .fields()
            .iter()
            .any(|f| record_schema.index_of(f.name()).is_err())
}

/// Build one `target_schema` row from the partial record's columns, then the prior row's.
/// A field that neither has is null. Both inputs hold a single row.
pub(crate) fn overlay_partial_over_prior(
    partial: &RecordBatch,
    prior_row: &RecordBatch,
    target_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let partial_schema = partial.schema();
    let prior_schema = prior_row.schema();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
    for field in target_schema.fields() {
        // A present value is never dropped, so a real type mismatch here is an error.
        if let Ok(pidx) = partial_schema.index_of(field.name()) {
            let col = partial.column(pidx);
            if col.data_type() == field.data_type() {
                cols.push(col.clone());
            } else if is_name_reconcilable(col.data_type(), field.data_type()) {
                cols.push(reconcile_one_column(partial, pidx, field)?);
            } else {
                return Err(crate::error::CoreError::Unsupported(format!(
                    "partial-update column '{}' has type {:?} but the table schema expects {:?}",
                    field.name(),
                    col.data_type(),
                    field.data_type()
                )));
            }
            continue;
        }
        // Absent from the partial: keep the prior row's value.
        if let Ok(bidx) = prior_schema.index_of(field.name()) {
            let col = prior_row.column(bidx);
            if col.data_type() == field.data_type() {
                cols.push(col.clone());
                continue;
            } else if is_name_reconcilable(col.data_type(), field.data_type()) {
                cols.push(reconcile_one_column(prior_row, bidx, field)?);
                continue;
            }
        }
        // Absent from both, or a genuine prior-side type mismatch → typed null.
        cols.push(arrow_array::new_null_array(field.data_type(), 1));
    }
    RecordBatch::try_new(target_schema.clone(), cols).map_err(|e| {
        crate::error::CoreError::ReadFileSliceError(format!(
            "overlay_partial_over_prior failed to rebuild record: {e}"
        ))
    })
}

/// Whether two types differ only in nested list and map field names or in field metadata, so
/// that the buffers fit both.
fn is_name_reconcilable(source: &arrow_schema::DataType, target: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType::{LargeList, List, Map, Struct};
    if source == target {
        return true;
    }
    match (source, target) {
        // List/LargeList/Map wrapper field NAME (+ metadata) may differ; recurse
        // into the element/entries type. Map also requires the sorted flag to match.
        (List(a), List(b)) | (LargeList(a), LargeList(b)) => {
            is_name_reconcilable(a.data_type(), b.data_type())
        }
        (Map(a, sa), Map(b, sb)) => sa == sb && is_name_reconcilable(a.data_type(), b.data_type()),
        // Struct field NAMES are user data (must match); recurse into each field's
        // type in order.
        (Struct(fa), Struct(fb)) => {
            fa.len() == fb.len()
                && fa.iter().zip(fb.iter()).all(|(x, y)| {
                    x.name() == y.name() && is_name_reconcilable(x.data_type(), y.data_type())
                })
        }
        _ => false,
    }
}

/// Rename the nested fields of one column to those of `target_field`.
/// Callers check [`is_name_reconcilable`] first.
fn reconcile_one_column(
    src: &RecordBatch,
    src_idx: usize,
    target_field: &arrow_schema::FieldRef,
) -> Result<ArrayRef> {
    let one = RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![
            src.schema().field(src_idx).clone(),
        ])),
        vec![src.column(src_idx).clone()],
    )
    .map_err(|e| {
        crate::error::CoreError::ReadFileSliceError(format!("overlay reconcile setup: {e}"))
    })?;
    let target_one: SchemaRef = Arc::new(arrow_schema::Schema::new(vec![target_field.clone()]));
    let recon = reconcile_batch_to_schema(&one, &target_one)?;
    Ok(recon.column(0).clone())
}

/// Widen a partial record that has no prior row: each absent field becomes null.
pub(crate) fn pad_partial_to_target(
    partial: &RecordBatch,
    target_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let partial_schema = partial.schema();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
    for field in target_schema.fields() {
        match partial_schema.index_of(field.name()) {
            // Present column → take it; a type mismatch is a loud error (a present
            // value must never be silently dropped to null).
            Ok(pidx) => {
                let col = partial.column(pidx);
                if col.data_type() != field.data_type() {
                    return Err(crate::error::CoreError::Unsupported(format!(
                        "partial-update column '{}' has type {:?} but the table schema expects {:?}",
                        field.name(),
                        col.data_type(),
                        field.data_type()
                    )));
                }
                cols.push(col.clone());
            }
            // Absent column → typed null (no prior value for a log-only insert).
            Err(_) => cols.push(arrow_array::new_null_array(field.data_type(), 1)),
        }
    }
    RecordBatch::try_new(target_schema.clone(), cols).map_err(|e| {
        crate::error::CoreError::ReadFileSliceError(format!(
            "pad_partial_to_target failed to rebuild record: {e}"
        ))
    })
}

/// The fields of `prior`, then the fields of `incoming` that `prior` lacks.
fn union_schema(incoming: &Schema, prior: &Schema) -> SchemaRef {
    let mut fields: Vec<arrow_schema::FieldRef> = prior.fields().iter().cloned().collect();
    for f in incoming.fields() {
        if prior.index_of(f.name()).is_err() {
            fields.push(f.clone());
        }
    }
    Arc::new(Schema::new(fields))
}

impl HoodieFileGroupRecordBuffer for KeyBasedFileGroupRecordBuffer {
    fn get_buffer_type(&self) -> BufferType {
        BufferType::KeyBasedMerge
    }

    /// Merge each record of a decoded data block into the map.
    /// Mirrors Java's `KeyBasedFileGroupRecordBuffer.processDataBlock`.
    fn process_data_block(&mut self, block: &mut LogBlock) -> Result<()> {
        if let LogBlockContent::Records(record_batches) = std::mem::take(&mut block.content) {
            let total_rows: usize = record_batches
                .data_batches
                .iter()
                .map(|b| b.num_rows())
                .sum();
            log::debug!(
                "[KeyBasedBuffer] processDataBlock: {} data batches, {} total rows",
                record_batches.data_batches.len(),
                total_rows,
            );
            for batch in record_batches.data_batches {
                // One `Arc` per block batch: compaction groups the records by its pointer.
                let batch = Arc::new(batch);
                // The records of a batch share its schema, so this is asked once per batch.
                let is_partial = match self.log_partial_target() {
                    Some(target) => schema_is_partial(&batch.schema(), target),
                    None => false,
                };
                let records = self.record_context.batch_to_buffered_records_for_merge(
                    &batch,
                    self.base.delete_context.as_ref(),
                    self.emit_delete,
                )?;
                for (key, record) in records {
                    // A delete tombstone carries no columns, so it is never
                    // partial whatever its block's schema says.
                    let record_is_partial = is_partial && !record.is_delete();
                    self.process_data_record(record, key, record_is_partial)?;
                }
            }
        }
        // `take` has already left the content empty, so there is nothing to deflate.
        Ok(())
    }

    /// Mirrors Java's `KeyBasedFileGroupRecordBuffer.processNextDataRecord`.
    fn process_next_data_record(&mut self, record: BufferedRecord, key: &str) -> Result<()> {
        // `schema()` does not slice the record out of its batch.
        let inc_is_partial = match (record.schema(), self.log_partial_target()) {
            (Some(schema), Some(target)) => schema_is_partial(&schema, target),
            _ => false,
        };
        self.process_data_record(record, key.to_string(), inc_is_partial)
    }

    /// Merge each record of a decoded delete block into the map.
    /// Mirrors Java's `KeyBasedFileGroupRecordBuffer.processDeleteBlock`.
    fn process_delete_block(&mut self, block: &mut LogBlock) -> Result<()> {
        if let LogBlockContent::Records(record_batches) = std::mem::take(&mut block.content) {
            let total_deletes: usize = record_batches
                .delete_batches
                .iter()
                .map(|(b, _)| b.num_rows())
                .sum();
            log::debug!(
                "[KeyBasedBuffer] processDeleteBlock: {} delete batches, {} total deletes",
                record_batches.delete_batches.len(),
                total_deletes,
            );
            for (batch, _inst) in record_batches.delete_batches {
                // Under event-time ordering a delete without its ordering value would always win.
                let delete_entries = self
                    .record_context
                    .delete_batch_to_keys_with_ordering(&batch)?;
                for (key, ordering_value) in delete_entries {
                    let delete_record = DeleteRecord {
                        record_key: key.clone(),
                        ordering_value,
                    };
                    self.process_next_deleted_record(delete_record, &key)?;
                }
            }
        }
        // No explicit deflate, as in process_data_block: the `std::mem::take`
        // above already left the content `Empty`.
        Ok(())
    }

    /// Mirrors Java's `KeyBasedFileGroupRecordBuffer.processNextDeletedRecord`.
    fn process_next_deleted_record(
        &mut self,
        delete_record: DeleteRecord,
        key: &str,
    ) -> Result<()> {
        self.base.total_log_records += 1;

        // `None` from the merger leaves the buffered record in place.
        let merger = &self.base.buffered_record_merger;
        self.base.records.merge_in_place(key, |existing| {
            Ok(merger
                .delta_merge_delete(&delete_record, existing)?
                .map(|sd| BufferedRecords::from_delete_record(&sd)))
        })?;
        Ok(())
    }

    #[cfg(test)]
    fn contains_log_record(&self, record_key: &str) -> bool {
        // A failed spill read counts as absent here.
        self.base.records.contains_key(record_key).unwrap_or(false)
    }

    fn size(&self) -> usize {
        self.base.records.len()
    }

    fn get_total_log_records(&self) -> u64 {
        self.base.total_log_records
    }

    fn merge_map_peak_entries(&self) -> u64 {
        self.base.merge_map_peak_entries
    }

    fn merge_map_spilled(&self) -> bool {
        self.base.records.spill_fired()
    }

    fn merge_map_peak_in_memory_bytes(&self) -> u64 {
        self.base.records.peak_in_memory_size()
    }

    #[cfg(test)]
    fn current_in_memory_bytes(&self) -> u64 {
        self.base.records.current_in_memory_bytes()
    }

    fn update_stats_snapshot(&self) -> UpdateStats {
        // Reads the counts without consuming the buffer.
        self.base.update_processor.read_stats_counts()
    }

    fn get_log_records(&self) -> &MergeMap {
        // In-memory tier only: callers need some record's schema, not every spilled entry.
        self.base.records.in_memory()
    }

    #[cfg(test)]
    fn set_reader_schema(&mut self, schema: SchemaRef) {
        self.base.reader_schema = Some(schema.clone());
        if let Some(ctx) = self.base.delete_context.take() {
            self.base.delete_context = Some(ctx.with_reader_schema(schema));
        }
    }

    fn set_base_file_source(&mut self, source: Box<dyn arrow_array::RecordBatchReader + Send>) {
        // Only the row-wise path (`next_base_row`) and `next_merged_base_batch` read this source.
        self.base.base_file_source = Some(source);
        self.base.current_base_batch = None;
        self.base.base_row_idx = 0;
    }

    /// Re-batch the survivors of sparse source batches so that the dead rows are freed.
    /// See [`HoodieFileGroupRecordBuffer::compact_pinned_batches`].
    fn compact_pinned_batches(&mut self) -> Result<()> {
        // The map does the work, so its count of pinned bytes stays right.
        self.base
            .records
            .compact_sparse_batches(COMPACTION_LIVE_RATIO)
    }

    /// Mirrors Java's `hasNext()` template method:
    /// `nextRecord != null || doHasNext()`
    fn has_next(&mut self) -> Result<bool> {
        if self.base.next_record.is_some() {
            return Ok(true);
        }
        self.do_has_next_matched(BaseMatch::RecordKey)
    }

    /// Mirrors Java's `next()`:
    /// Take and return `nextRecord`, set to None.
    fn next(&mut self) -> Option<BufferedRecord> {
        self.base.next_record.take()
    }

    /// Drive `has_next`/`next` to the end and collect the output into one batch.
    fn merge_and_collect_with_stats(mut self: Box<Self>) -> Result<(RecordBatch, UpdateStats)> {
        // base_rows is not summed up front: the base
        // file is a lazy stream now, so counting it would force a full decode.
        let log_records = self.base.records.len();
        log::debug!(
            "[KeyBasedBuffer] merge_and_collect: log_records_in_map={log_records} \
             total_log_records_processed={}",
            self.base.total_log_records,
        );

        // Base and log batches are both reconciled to the reader schema when there is one.
        let schema = if let Some(schema) = &self.base.reader_schema {
            schema.clone()
        } else if let Some(source) = &self.base.base_file_source {
            // The source knows its schema without decoding a batch.
            source.schema()
        } else {
            // Map order is arbitrary and the first entry can be a delete, so search them all.
            let any_data_record = self
                .base
                .records
                .in_memory()
                .values()
                .find_map(|r| r.get_record());
            match any_data_record.as_ref() {
                Some(batch) => batch.schema(),
                None => {
                    return Err(crate::error::CoreError::ReadFileSliceError(
                        "No schema available for merge output".to_string(),
                    ));
                }
            }
        };

        let mut output_records: Vec<BufferedRecord> = Vec::new();
        while self.has_next()? {
            if let Some(record) = self.next() {
                // Emitted deletes already carry a tagged Arrow row image.
                output_records.push(record);
            }
        }

        // The update processor kept these counts while the loop ran.
        let stats = self.base.update_processor.read_stats_counts();

        log::debug!(
            "[KeyBasedBuffer] merge_and_collect output: {} data records, \
             inserts={} updates={} deletes={}",
            output_records.len(),
            stats.num_inserts,
            stats.num_updates,
            stats.num_deletes,
        );

        let batch = records_to_batch(output_records, schema)?;
        Ok((batch, stats))
    }

    /// Pull and merge the next base batch. `None` means the buffer's own source is exhausted.
    fn next_merged_base_batch(&mut self, target_schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        self.pull_and_merge_next_base_batch(target_schema, BaseMatch::RecordKey)
    }

    /// Merge one caller-supplied base batch. See
    /// [`HoodieFileGroupRecordBuffer::merge_base_batch`].
    fn merge_base_batch(
        &mut self,
        base: &RecordBatch,
        target_schema: &SchemaRef,
    ) -> Result<Option<RecordBatch>> {
        self.merge_one_base_batch_kernel(base, target_schema, BaseMatch::RecordKey)
    }

    /// Return up to `DEFAULT_BATCH_SIZE` rows from the log records that no base row matched.
    /// Call it until it returns `Ok(None)`.
    fn drain_log_only_inserts(&mut self, target_schema: &SchemaRef) -> Result<Option<RecordBatch>> {
        // Draining in chunks keeps a spilled map from coming back into memory in one piece.
        if self.base.log_drain_iter.is_none() {
            if self.base.records.is_empty() {
                return Ok(None);
            }
            // No block is processed once the drain has begun, so `records` stays empty.
            self.base.log_drain_iter = Some(std::mem::take(&mut self.base.records).drain_iter());
        }

        // Each record counts as an insert or a delete; one that emits no row takes no slot here.
        let mut records: Vec<BufferedRecord> = Vec::new();
        while records.len() < DEFAULT_BATCH_SIZE {
            let next = self
                .base
                .log_drain_iter
                .as_mut()
                .expect("log_drain_iter initialized above")
                .next();
            match next {
                Some(Ok(r)) => {
                    let is_delete = r.is_delete();
                    let emitted = self.base.update_processor.process_update(
                        &r.record_key,
                        None,
                        &r,
                        is_delete,
                    )?;
                    if let Some(r) = emitted {
                        // No prior row exists for this key, so the columns it lacks become null.
                        let r = if r
                            .schema()
                            .is_some_and(|schema| schema_is_partial(&schema, target_schema))
                            && let Some(batch) = r.get_record()
                        {
                            let padded = pad_partial_to_target(&batch, target_schema)?;
                            BufferedRecord {
                                payload: super::super::buffered_record::RecordPayload::Owned(
                                    padded,
                                ),
                                ..r
                            }
                        } else {
                            r
                        };
                        records.push(r);
                    }
                }
                Some(Err(e)) => {
                    // Dropped so that a retry cannot skip the failed record and carry on.
                    self.base.log_drain_iter = None;
                    return Err(e);
                }
                None => {
                    // Dropped here so that the spill directory is freed before the buffer is.
                    self.base.log_drain_iter = None;
                    break;
                }
            }
        }
        if records.is_empty() {
            // Drain exhausted (fully consumed, or only deletes remained).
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

/// Test-only compaction of a bare map, without the size accounting of
/// [`SpillableRecordMap::compact_sparse_batches`].
#[cfg(test)]
fn compact_pinned_batches(records: &mut MergeMap, live_ratio_threshold: f64) -> Result<()> {
    // Pass 1: group the keys of each shared source batch (+ keep one Arc handle
    // and the batch's row count for the live-ratio test).
    struct Group {
        batch: Arc<RecordBatch>,
        num_rows: usize,
        keys: Vec<String>,
    }
    // Grouping key is the source batch pointer (`Arc::as_ptr`): one `Arc` per source batch.
    let mut groups: HashMap<*const RecordBatch, Group> = HashMap::new();
    for (key, record) in records.iter() {
        if let RecordPayload::BatchRef { batch, .. } = &record.payload {
            groups
                .entry(Arc::as_ptr(batch))
                .or_insert_with(|| Group {
                    batch: batch.clone(),
                    num_rows: batch.num_rows(),
                    keys: Vec::new(),
                })
                .keys
                .push(key.clone());
        }
    }

    // Pass 2: for each under-threshold group, build a compact owned batch from
    // the live rows and repoint the entries.
    for group in groups.into_values() {
        let live = group.keys.len();
        if group.num_rows == 0 {
            continue;
        }
        let ratio = live as f64 / group.num_rows as f64;
        if ratio >= live_ratio_threshold {
            continue;
        }

        // Row index of each surviving key within the source batch.
        let rows: Vec<usize> = group
            .keys
            .iter()
            .map(|k| match &records[k].payload {
                RecordPayload::BatchRef { row_idx, .. } => *row_idx,
                // Unreachable: `group.keys` were collected from BatchRef entries
                // and `records` is not mutated until below.
                _ => unreachable!("compaction group key must reference a BatchRef payload"),
            })
            .collect();

        let indices: Vec<(usize, usize)> = rows.iter().map(|&r| (0usize, r)).collect();
        let compact = arrow::compute::interleave_record_batch(&[group.batch.as_ref()], &indices)
            .map_err(|e| {
                CoreError::ReadFileSliceError(format!(
                    "compaction: failed to interleave {live} survivors of a pinned source batch: {e}"
                ))
            })?;
        // Intern the compact batch once and share it across all survivors, so the
        // repointed entries pin exactly this one batch (and drop the original).
        let compact = Arc::new(compact);

        // `group.keys[i]` was the i-th row given to interleave, so it is compact row `i`.
        for (compact_row, key) in group.keys.iter().enumerate() {
            if let Some(record) = records.get_mut(key) {
                record.payload = RecordPayload::BatchRef {
                    batch: Arc::clone(&compact),
                    row_idx: compact_row,
                };
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_group::log_file::log_block::{BlockMetadataKey, BlockType, LogBlockContent};
    use crate::file_group::log_file::log_format::LogFormatVersion;
    use crate::file_group::reader_v2::buffered_record::OrderingValue;
    use crate::file_group::reader_v2::schema_handler::FileGroupReaderSchemaHandler;
    use crate::file_group::record_batches::RecordBatches;
    use arrow_array::{Int32Array, Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    #[test]
    fn test_array_value_equals_sentinel_across_types() {
        use arrow_array::{BinaryArray, Float64Array, LargeBinaryArray, LargeStringArray};
        const S: &str = "__debezium_unavailable_value";

        // STRING variants match on text equality.
        assert!(array_value_equals_sentinel(
            &StringArray::from(vec![Some(S)]),
            S
        ));
        assert!(array_value_equals_sentinel(
            &LargeStringArray::from(vec![Some(S)]),
            S
        ));
        assert!(!array_value_equals_sentinel(
            &StringArray::from(vec![Some("other")]),
            S
        ));

        // BYTES variants match on the sentinel's UTF-8 bytes.
        assert!(array_value_equals_sentinel(
            &BinaryArray::from(vec![Some(S.as_bytes())]),
            S
        ));
        assert!(array_value_equals_sentinel(
            &LargeBinaryArray::from(vec![Some(S.as_bytes())]),
            S
        ));
        assert!(!array_value_equals_sentinel(
            &BinaryArray::from(vec![Some(b"other".as_ref())]),
            S
        ));

        // Null row-0 never matches.
        assert!(!array_value_equals_sentinel(
            &StringArray::from(vec![None::<&str>]),
            S
        ));

        // Non-string/bytes column types never match.
        assert!(!array_value_equals_sentinel(
            &Float64Array::from(vec![Some(1.0)]),
            S
        ));
        assert!(!array_value_equals_sentinel(
            &Int64Array::from(vec![Some(0)]),
            S
        ));
    }

    const TOASTED_SENTINEL: &str = "__debezium_unavailable_value";

    /// Schema with a toastable STRING `payload` column (the standard test schema
    /// has only numeric value columns, which can't carry a string sentinel).
    fn toasted_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("payload", DataType::Utf8, true),
            Field::new("ts", DataType::Int64, false),
        ]))
    }

    fn toasted_row(key: &str, payload: &str, ts: i64) -> BufferedRecord {
        let batch = RecordBatch::try_new(
            toasted_schema(),
            vec![
                Arc::new(StringArray::from(vec![key])) as _,
                Arc::new(StringArray::from(vec![payload])) as _,
                Arc::new(Int64Array::from(vec![ts])) as _,
            ],
        )
        .unwrap();
        BufferedRecord::new_data(key.to_string(), batch, Some(OrderingValue::Long(ts)))
    }

    /// Build an EVENT_TIME buffer over [`toasted_schema`] with the Debezium
    /// FILL_UNAVAILABLE sentinel configured.
    fn build_toasted_buffer() -> KeyBasedFileGroupRecordBuffer {
        let merge_mode = "EVENT_TIME_ORDERING";
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "ts".to_string(),
        );
        ctx.hoodie_reader_config.insert(
            PARTIAL_UPDATE_UNAVAILABLE_VALUE.to_string(),
            TOASTED_SENTINEL.to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(toasted_schema())
            .with_data_schema(toasted_schema());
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
        KeyBasedFileGroupRecordBuffer::new(Arc::new(ctx), merge_mode.to_string(), false).unwrap()
    }

    /// No base file, so only the log-vs-log blend can fill the sentinel.
    #[test]
    fn test_log_vs_log_toasted_value_filled_from_prior_buffered_record() {
        let mut buffer = build_toasted_buffer();
        buffer
            .process_next_data_record(toasted_row("1", "full-value", 1), "1")
            .unwrap();
        buffer
            .process_next_data_record(toasted_row("1", TOASTED_SENTINEL, 2), "1")
            .unwrap();
        buffer.set_base_file_iterator(vec![]);

        let out = Box::new(buffer).merge_and_collect().unwrap();
        assert_eq!(out.num_rows(), 1, "one key survives");
        let keys = out
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let payloads = out
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let tss = out.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(keys.value(0), "1");
        assert_eq!(
            payloads.value(0),
            "full-value",
            "toasted payload must be filled from the prior log record, not left as the sentinel"
        );
        assert_eq!(
            tss.value(0),
            2,
            "the newer ordering (ts=2) record wins the merge"
        );
    }

    #[test]
    fn test_log_vs_log_non_toasted_update_overwrites_normally() {
        let mut buffer = build_toasted_buffer();
        buffer
            .process_next_data_record(toasted_row("1", "v1", 1), "1")
            .unwrap();
        buffer
            .process_next_data_record(toasted_row("1", "v2", 2), "1")
            .unwrap();
        buffer.set_base_file_iterator(vec![]);

        let out = Box::new(buffer).merge_and_collect().unwrap();
        let payloads = out
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(payloads.value(0), "v2", "newer real value wins unchanged");
    }

    /// A `payload` value; `None` produces a null (the IGNORE_DEFAULTS trigger).
    fn ignore_defaults_row(key: &str, payload: Option<&str>, ts: i64) -> BufferedRecord {
        let batch = RecordBatch::try_new(
            toasted_schema(),
            vec![
                Arc::new(StringArray::from(vec![key])) as _,
                Arc::new(StringArray::from(vec![payload])) as _,
                Arc::new(Int64Array::from(vec![ts])) as _,
            ],
        )
        .unwrap();
        BufferedRecord::new_data(key.to_string(), batch, Some(OrderingValue::Long(ts)))
    }

    /// EVENT_TIME buffer over [`toasted_schema`] with `partial.update.mode = IGNORE_DEFAULTS`.
    fn build_ignore_defaults_buffer() -> KeyBasedFileGroupRecordBuffer {
        let merge_mode = "EVENT_TIME_ORDERING";
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "ts".to_string(),
        );
        ctx.table_config.insert(
            PARTIAL_UPDATE_MODE.to_string(),
            PARTIAL_UPDATE_MODE_IGNORE_DEFAULTS.to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(toasted_schema())
            .with_data_schema(toasted_schema());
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
        KeyBasedFileGroupRecordBuffer::new(Arc::new(ctx), merge_mode.to_string(), false).unwrap()
    }

    /// IGNORE_DEFAULTS buffer over `(_hoodie_record_key, val, _event_lsn)`.
    fn build_ignore_defaults_buffer_with_mode(merge_mode: &str) -> KeyBasedFileGroupRecordBuffer {
        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("val", DataType::Utf8, true),
            Field::new("_event_lsn", DataType::Int64, false),
        ]));
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "_event_lsn".to_string(),
        );
        ctx.table_config.insert(
            PARTIAL_UPDATE_MODE.to_string(),
            PARTIAL_UPDATE_MODE_IGNORE_DEFAULTS.to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(schema.clone())
            .with_data_schema(schema.clone())
            .with_requested_schema(schema.clone());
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
        KeyBasedFileGroupRecordBuffer::new(Arc::new(ctx), merge_mode.to_string(), false).unwrap()
    }

    /// A Debezium-shaped batch whose `val` may be null (the IGNORE_DEFAULTS trigger).
    fn ignore_defaults_batch(rows: &[(&str, Option<&str>, i64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("val", DataType::Utf8, true),
            Field::new("_event_lsn", DataType::Int64, false),
        ]));
        let keys: Vec<&str> = rows.iter().map(|r| r.0).collect();
        let vals: Vec<Option<&str>> = rows.iter().map(|r| r.1).collect();
        let lsns: Vec<i64> = rows.iter().map(|r| r.2).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(StringArray::from(vals)),
                Arc::new(Int64Array::from(lsns)),
            ],
        )
        .unwrap()
    }

    /// Runs the vectorized kernel. Mirrors `PartialUpdateHandler#reconcileDefaultValues`.
    #[test]
    fn ignore_defaults_null_keeps_prior_base_value_event_time() {
        assert_ignore_defaults_null_keeps_prior("EVENT_TIME_ORDERING");
    }

    #[test]
    fn ignore_defaults_null_keeps_prior_base_value_commit_time() {
        assert_ignore_defaults_null_keeps_prior("COMMIT_TIME_ORDERING");
    }

    fn assert_ignore_defaults_null_keeps_prior(merge_mode: &str) {
        let mut buffer = build_ignore_defaults_buffer_with_mode(merge_mode);
        // Both log rows win in either merge mode: k1 leaves `val` null, k2 sets it.
        let log = ignore_defaults_batch(&[("k1", None, 20), ("k2", Some("updated_k2"), 20)]);
        buffer
            .process_data_block(&mut make_data_block_inline(log, "i1"))
            .unwrap();
        let base =
            ignore_defaults_batch(&[("k1", Some("orig_k1"), 10), ("k2", Some("orig_k2"), 10)]);
        let src_schema = base.schema();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            vec![Ok(base)].into_iter(),
            src_schema,
        )));

        let required = buffer
            .reader_context
            .schema_handler
            .required_schema
            .clone()
            .unwrap();
        let requested = buffer
            .reader_context
            .schema_handler
            .requested_schema
            .clone()
            .unwrap();
        let conv = buffer.reader_context.schema_handler.get_output_converter();
        let iter = new_buffered_test(
            buffer,
            required,
            requested.clone(),
            conv,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);
        let concat = arrow::compute::concat_batches(&requested, &batches).unwrap();

        let keys = concat
            .column(concat.schema().index_of("_hoodie_record_key").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let vals = concat
            .column(concat.schema().index_of("val").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut got: Vec<(String, Option<String>)> = (0..concat.num_rows())
            .map(|i| {
                (
                    keys.value(i).to_string(),
                    if vals.is_null(i) {
                        None
                    } else {
                        Some(vals.value(i).to_string())
                    },
                )
            })
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                // IGNORE_DEFAULTS: k1's null (default) `val` KEEPS the prior base value.
                ("k1".to_string(), Some("orig_k1".to_string())),
                // ordinary update: log wins wholesale.
                ("k2".to_string(), Some("updated_k2".to_string())),
            ],
            "IGNORE_DEFAULTS: k1's null val must retain the prior base value, not \
             silently overwrite it with the null default"
        );
    }

    /// The winner is filled from the loser in both directions, as in Java's
    /// `EventTimePartialRecordMerger#finalMerge`.
    #[test]
    fn ignore_defaults_base_wins_backfills_default_from_losing_log() {
        let mut buffer = build_ignore_defaults_buffer_with_mode("EVENT_TIME_ORDERING");
        // The log LSN is lower, so the base rows win: k1 has a null `val`, k2 a real one.
        let log = ignore_defaults_batch(&[
            ("k1", Some("real_from_log"), 10),
            ("k2", Some("stale_log"), 10),
        ]);
        buffer
            .process_data_block(&mut make_data_block_inline(log, "i1"))
            .unwrap();
        let base = ignore_defaults_batch(&[("k1", None, 20), ("k2", Some("orig_k2"), 20)]);
        let src_schema = base.schema();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            vec![Ok(base)].into_iter(),
            src_schema,
        )));

        let required = buffer
            .reader_context
            .schema_handler
            .required_schema
            .clone()
            .unwrap();
        let requested = buffer
            .reader_context
            .schema_handler
            .requested_schema
            .clone()
            .unwrap();
        let conv = buffer.reader_context.schema_handler.get_output_converter();
        let iter = new_buffered_test(
            buffer,
            required,
            requested.clone(),
            conv,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);
        let concat = arrow::compute::concat_batches(&requested, &batches).unwrap();

        let keys = concat
            .column(concat.schema().index_of("_hoodie_record_key").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let vals = concat
            .column(concat.schema().index_of("val").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut got: Vec<(String, Option<String>)> = (0..concat.num_rows())
            .map(|i| {
                (
                    keys.value(i).to_string(),
                    if vals.is_null(i) {
                        None
                    } else {
                        Some(vals.value(i).to_string())
                    },
                )
            })
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                // Base wins on ordering but its null (default) val is back-filled
                // from the losing log record (both-direction fill).
                ("k1".to_string(), Some("real_from_log".to_string())),
                // Base wins and already holds a real value → losing log ignored.
                ("k2".to_string(), Some("orig_k2".to_string())),
            ],
            "IGNORE_DEFAULTS: a winning base row's default column must be back-filled from the \
             losing log record (Java finalMerge fills the winner from the loser both directions)"
        );
    }

    /// `age` declares the default 0, so a winning log row with `age = 0` keeps the base value.
    #[test]
    fn ignore_defaults_nonnull_int_default_keeps_prior_base_value() {
        let avro_json = r#"{"type":"record","name":"TestRecord","fields":[
            {"name":"_hoodie_record_key","type":"string"},
            {"name":"age","type":["int","null"],"default":0},
            {"name":"_event_lsn","type":"long"}
        ]}"#;
        let arrow_schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("age", DataType::Int32, true),
            Field::new("_event_lsn", DataType::Int64, false),
        ]));
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "_event_lsn".to_string(),
        );
        ctx.table_config.insert(
            PARTIAL_UPDATE_MODE.to_string(),
            PARTIAL_UPDATE_MODE_IGNORE_DEFAULTS.to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(arrow_schema.clone())
            .with_data_schema(arrow_schema.clone())
            .with_requested_schema(arrow_schema.clone())
            .with_data_schema_json(avro_json.to_string());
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
        let mut buffer = KeyBasedFileGroupRecordBuffer::new(
            Arc::new(ctx),
            "EVENT_TIME_ORDERING".to_string(),
            false,
        )
        .unwrap();

        let int_row = |key: &str, age: Option<i32>, lsn: i64| {
            RecordBatch::try_new(
                arrow_schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec![key])) as _,
                    Arc::new(Int32Array::from(vec![age])) as _,
                    Arc::new(Int64Array::from(vec![lsn])) as _,
                ],
            )
            .unwrap()
        };
        // Winning log updates (lsn 20): k1 sets age to the declared default 0
        // (must keep prior 25); k2 sets a real age 40 (must overwrite).
        let log = arrow::compute::concat_batches(
            &arrow_schema,
            &[int_row("k1", Some(0), 20), int_row("k2", Some(40), 20)],
        )
        .unwrap();
        buffer
            .process_data_block(&mut make_data_block_inline(log, "i1"))
            .unwrap();
        let base = arrow::compute::concat_batches(
            &arrow_schema,
            &[int_row("k1", Some(25), 10), int_row("k2", Some(15), 10)],
        )
        .unwrap();
        let src_schema = base.schema();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            vec![Ok(base)].into_iter(),
            src_schema,
        )));

        let required = buffer
            .reader_context
            .schema_handler
            .required_schema
            .clone()
            .unwrap();
        let requested = buffer
            .reader_context
            .schema_handler
            .requested_schema
            .clone()
            .unwrap();
        let conv = buffer.reader_context.schema_handler.get_output_converter();
        let iter = new_buffered_test(
            buffer,
            required,
            requested.clone(),
            conv,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);
        let concat = arrow::compute::concat_batches(&requested, &batches).unwrap();
        let keys = concat
            .column(concat.schema().index_of("_hoodie_record_key").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let ages = concat
            .column(concat.schema().index_of("age").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let mut got: Vec<(String, i32)> = (0..concat.num_rows())
            .map(|i| (keys.value(i).to_string(), ages.value(i)))
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![("k1".to_string(), 25), ("k2".to_string(), 40)],
            "IGNORE_DEFAULTS: age==declared default 0 keeps prior 25; a real age 40 overwrites"
        );
    }

    #[test]
    fn ignore_defaults_parse_retain_rules_from_avro() {
        let json = r#"{"type":"record","name":"R","fields":[
            {"name":"a","type":["null","string"],"default":null},
            {"name":"b","type":["int","null"],"default":0},
            {"name":"c","type":["long","null"],"default":5},
            {"name":"d","type":"boolean","default":true},
            {"name":"e","type":["int","null"],"default":200},
            {"name":"f","type":["double","null"],"default":0.0},
            {"name":"g","type":["string","null"],"default":"x"},
            {"name":"h","type":"int"}
        ]}"#;
        let m = parse_default_retains(json);
        assert_eq!(m["a"], DefaultRetain::OnNull, "null default → OnNull");
        assert_eq!(
            m["b"],
            DefaultRetain::OnInt(0),
            "int default 0 in cache range"
        );
        assert_eq!(
            m["c"],
            DefaultRetain::OnInt(5),
            "long default 5 in cache range"
        );
        assert_eq!(m["d"], DefaultRetain::OnBool(true), "boolean default");
        assert_eq!(
            m["e"],
            DefaultRetain::Never,
            "int 200 is out of the JVM cache range"
        );
        assert_eq!(
            m["f"],
            DefaultRetain::Never,
            "double defaults are never == matched"
        );
        assert_eq!(
            m["g"],
            DefaultRetain::Never,
            "string defaults are never == matched"
        );
        assert_eq!(
            m["h"],
            DefaultRetain::OnNull,
            "no declared default → OnNull"
        );
        // A malformed schema yields an empty map (caller falls back to OnNull).
        assert!(parse_default_retains("not json").is_empty());
    }

    #[test]
    fn ignore_defaults_value_is_default_rules() {
        let null_i = Int32Array::from(vec![None::<i32>]);
        let zero_i = Int32Array::from(vec![Some(0)]);
        let five_l = Int64Array::from(vec![Some(5_i64)]);
        let t = BooleanArray::from(vec![Some(true)]);
        // OnNull matches only a null value.
        assert!(value_is_default(&null_i, &DefaultRetain::OnNull));
        assert!(!value_is_default(&zero_i, &DefaultRetain::OnNull));
        // OnInt matches the exact value, not null, not a different value.
        assert!(value_is_default(&zero_i, &DefaultRetain::OnInt(0)));
        assert!(!value_is_default(&zero_i, &DefaultRetain::OnInt(1)));
        assert!(!value_is_default(&null_i, &DefaultRetain::OnInt(0)));
        assert!(value_is_default(&five_l, &DefaultRetain::OnInt(5)));
        // OnBool matches the exact boolean.
        assert!(value_is_default(&t, &DefaultRetain::OnBool(true)));
        assert!(!value_is_default(&t, &DefaultRetain::OnBool(false)));
        // Never matches nothing.
        assert!(!value_is_default(&zero_i, &DefaultRetain::Never));
    }

    /// No base file, so only the log-vs-log blend can fill the null.
    #[test]
    fn test_log_vs_log_ignore_defaults_null_filled_from_prior_buffered_record() {
        let mut buffer = build_ignore_defaults_buffer();
        buffer
            .process_next_data_record(ignore_defaults_row("1", Some("full-value"), 1), "1")
            .unwrap();
        buffer
            .process_next_data_record(ignore_defaults_row("1", None, 2), "1")
            .unwrap();
        buffer.set_base_file_iterator(vec![]);

        let out = Box::new(buffer).merge_and_collect().unwrap();
        assert_eq!(out.num_rows(), 1, "one key survives");
        let payloads = out
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let tss = out.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(
            payloads.value(0),
            "full-value",
            "null (default) payload must be filled from the prior log record"
        );
        assert_eq!(tss.value(0), 2, "the newer ordering (ts=2) record wins");
    }

    /// The winner is filled from the loser in both directions, as in Java's
    /// `EventTimePartialRecordMerger#deltaMerge`.
    #[test]
    fn test_log_vs_log_ignore_defaults_existing_winner_backfilled_from_incoming() {
        let mut buffer = build_ignore_defaults_buffer();
        // Higher-ordering (ts=2) record with a DEFAULT (null) payload arrives FIRST.
        buffer
            .process_next_data_record(ignore_defaults_row("1", None, 2), "1")
            .unwrap();
        // Lower-ordering (ts=1) record carrying the REAL payload arrives SECOND.
        buffer
            .process_next_data_record(ignore_defaults_row("1", Some("real-value"), 1), "1")
            .unwrap();
        buffer.set_base_file_iterator(vec![]);

        let out = Box::new(buffer).merge_and_collect().unwrap();
        assert_eq!(out.num_rows(), 1, "one key survives");
        let payloads = out
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let tss = out.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(
            payloads.value(0),
            "real-value",
            "the winning (ts=2) record's default payload is back-filled from \
             the lower-ordering (ts=1) incoming record's real value"
        );
        assert_eq!(
            tss.value(0),
            2,
            "the higher ordering (ts=2) record still wins; only its default column is filled"
        );
    }

    #[test]
    fn test_log_vs_log_ignore_defaults_non_null_update_overwrites_normally() {
        let mut buffer = build_ignore_defaults_buffer();
        buffer
            .process_next_data_record(ignore_defaults_row("1", Some("v1"), 1), "1")
            .unwrap();
        buffer
            .process_next_data_record(ignore_defaults_row("1", Some("v2"), 2), "1")
            .unwrap();
        buffer.set_base_file_iterator(vec![]);

        let out = Box::new(buffer).merge_and_collect().unwrap();
        let payloads = out
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(payloads.value(0), "v2", "newer real value wins unchanged");
    }

    /// The table has no meta columns, so the `INT` column `id` is the record key.
    #[test]
    fn test_virtual_key_int_base_only_merge_returns_rows() {
        let merge_mode = "COMMIT_TIME_ORDERING";
        let base_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("longField", DataType::Int64, false),
        ]));

        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            "hoodie.populate.meta.fields".to_string(),
            "false".to_string(),
        );
        ctx.table_config.insert(
            "hoodie.table.recordkey.fields".to_string(),
            "id".to_string(),
        );
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "longField".to_string(),
        );
        ctx.rebuild_record_context(String::new());
        assert_eq!(ctx.record_key_field(), "id");

        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(base_schema.clone())
            .with_data_schema(base_schema.clone());
        let key_fields = ctx.record_key_fields();
        let ordering = ctx.record_context.ordering_field_names.clone();
        handler
            .prepare_required_schema(
                true,
                &key_fields,
                &ordering,
                &ctx.table_config,
                false,
                merge_mode,
            )
            .unwrap();
        ctx.schema_handler = handler;

        let mut buffer =
            KeyBasedFileGroupRecordBuffer::new(Arc::new(ctx), merge_mode.to_string(), false)
                .unwrap();
        let base = RecordBatch::try_new(
            base_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("Alice"), Some("Bob")])),
                Arc::new(Int64Array::from(vec![100, 200])),
            ],
        )
        .unwrap();
        buffer.set_base_file_iterator(vec![base]);

        let out = Box::new(buffer).merge_and_collect().unwrap();
        assert_eq!(out.num_rows(), 2, "both virtual-key base rows must survive");
        let ids = out
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let mut got: Vec<i32> = (0..ids.len()).map(|i| ids.value(i)).collect();
        got.sort_unstable();
        assert_eq!(got, vec![1, 2]);
    }

    /// EVENT_TIME buffer over a table without meta fields, keyed by the data columns in
    /// `key_fields_csv`. `avro_json` carries the declared field defaults.
    fn build_virtual_key_partial_update_buffer(
        schema: &Arc<Schema>,
        key_fields_csv: &str,
        avro_json: Option<&str>,
        table_config: &[(&str, &str)],
    ) -> KeyBasedFileGroupRecordBuffer {
        let merge_mode = "EVENT_TIME_ORDERING";
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            "hoodie.populate.meta.fields".to_string(),
            "false".to_string(),
        );
        ctx.table_config.insert(
            "hoodie.table.recordkey.fields".to_string(),
            key_fields_csv.to_string(),
        );
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "ts".to_string(),
        );
        for (k, v) in table_config {
            ctx.table_config.insert((*k).to_string(), (*v).to_string());
        }
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(schema.clone())
            .with_data_schema(schema.clone())
            .with_requested_schema(schema.clone());
        if let Some(json) = avro_json {
            handler = handler.with_data_schema_json(json.to_string());
        }
        let key_fields = ctx.record_key_fields();
        let ordering = ctx.record_context.ordering_field_names.clone();
        handler
            .prepare_required_schema(
                true,
                &key_fields,
                &ordering,
                &ctx.table_config,
                false,
                merge_mode,
            )
            .unwrap();
        ctx.schema_handler = handler;
        KeyBasedFileGroupRecordBuffer::new(Arc::new(ctx), merge_mode.to_string(), false).unwrap()
    }

    /// Merge one log block with one base batch through `FileGroupMergeStream`.
    fn merge_log_block_with_base_streaming(
        mut buffer: KeyBasedFileGroupRecordBuffer,
        log: RecordBatch,
        base: RecordBatch,
    ) -> RecordBatch {
        buffer
            .process_data_block(&mut make_data_block_inline(log, "i1"))
            .unwrap();
        let src_schema = base.schema();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            vec![Ok(base)].into_iter(),
            src_schema,
        )));
        let required = buffer
            .reader_context
            .schema_handler
            .required_schema
            .clone()
            .unwrap();
        let requested = buffer
            .reader_context
            .schema_handler
            .requested_schema
            .clone()
            .unwrap();
        let conv = buffer.reader_context.schema_handler.get_output_converter();
        let iter = new_buffered_test(
            buffer,
            required,
            requested.clone(),
            conv,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);
        arrow::compute::concat_batches(&requested, &batches).unwrap()
    }

    #[test]
    fn test_ignore_defaults_with_virtual_int_key() {
        let avro_json = r#"{"type":"record","name":"R","fields":[
            {"name":"id","type":"int"},
            {"name":"age","type":["int","null"],"default":0},
            {"name":"ts","type":"long"}
        ]}"#;
        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("age", DataType::Int32, true),
            Field::new("ts", DataType::Int64, false),
        ]));
        let buffer = build_virtual_key_partial_update_buffer(
            &schema,
            "id",
            Some(avro_json),
            &[(PARTIAL_UPDATE_MODE, PARTIAL_UPDATE_MODE_IGNORE_DEFAULTS)],
        );

        let row = |id: i32, age: Option<i32>, ts: i64| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![id])) as _,
                    Arc::new(Int32Array::from(vec![age])) as _,
                    Arc::new(Int64Array::from(vec![ts])) as _,
                ],
            )
            .unwrap()
        };
        // Winning log updates (ts 20): id=1 sets age to the declared default 0
        // (must keep prior 25); id=2 sets a real age 40 (must overwrite).
        let log =
            arrow::compute::concat_batches(&schema, &[row(1, Some(0), 20), row(2, Some(40), 20)])
                .unwrap();
        let base =
            arrow::compute::concat_batches(&schema, &[row(1, Some(25), 10), row(2, Some(15), 10)])
                .unwrap();

        let out = merge_log_block_with_base_streaming(buffer, log, base);
        let ids = out
            .column(out.schema().index_of("id").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let ages = out
            .column(out.schema().index_of("age").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let tss = out
            .column(out.schema().index_of("ts").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut got: Vec<(i32, i32, i64)> = (0..out.num_rows())
            .map(|i| (ids.value(i), ages.value(i), tss.value(i)))
            .collect();
        got.sort_unstable();
        assert_eq!(
            got,
            vec![(1, 25, 20), (2, 40, 20)],
            "virtual INT key: age==default 0 retains prior 25, real age 40 overwrites; \
             key column and ts come from the winning log rows untouched"
        );
    }

    #[test]
    fn test_ignore_defaults_with_composite_virtual_key() {
        let avro_json = r#"{"type":"record","name":"R","fields":[
            {"name":"id","type":"int"},
            {"name":"name","type":"string"},
            {"name":"age","type":["int","null"],"default":0},
            {"name":"ts","type":"long"}
        ]}"#;
        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("age", DataType::Int32, true),
            Field::new("ts", DataType::Int64, false),
        ]));
        let buffer = build_virtual_key_partial_update_buffer(
            &schema,
            "id,name",
            Some(avro_json),
            &[(PARTIAL_UPDATE_MODE, PARTIAL_UPDATE_MODE_IGNORE_DEFAULTS)],
        );

        let row = |id: i32, name: &str, age: Option<i32>, ts: i64| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![id])) as _,
                    Arc::new(StringArray::from(vec![name])) as _,
                    Arc::new(Int32Array::from(vec![age])) as _,
                    Arc::new(Int64Array::from(vec![ts])) as _,
                ],
            )
            .unwrap()
        };
        // Base (id:1,name:a) age=25; winning log update for the SAME composite
        // key sets age to the declared default 0 → prior 25 retained.
        let log = row(1, "a", Some(0), 20);
        let base = row(1, "a", Some(25), 10);

        let out = merge_log_block_with_base_streaming(buffer, log, base);
        assert_eq!(
            out.num_rows(),
            1,
            "base and log must pair on the composite key 'id:1,name:a' → one merged row"
        );
        let ids = out
            .column(out.schema().index_of("id").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let names = out
            .column(out.schema().index_of("name").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let ages = out
            .column(out.schema().index_of("age").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let tss = out
            .column(out.schema().index_of("ts").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(
            (ids.value(0), names.value(0), ages.value(0), tss.value(0)),
            (1, "a", 25, 20),
            "composite virtual key: key columns untouched, age==default retains prior 25, \
             ts comes from the winning log row"
        );
    }

    #[test]
    fn test_fill_unavailable_with_virtual_key() {
        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("payload", DataType::Utf8, true),
            Field::new("ts", DataType::Int64, false),
        ]));
        let buffer = build_virtual_key_partial_update_buffer(
            &schema,
            "id",
            None,
            &[(PARTIAL_UPDATE_UNAVAILABLE_VALUE, TOASTED_SENTINEL)],
        );

        let row = |id: i32, payload: &str, ts: i64| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![id])) as _,
                    Arc::new(StringArray::from(vec![payload])) as _,
                    Arc::new(Int64Array::from(vec![ts])) as _,
                ],
            )
            .unwrap()
        };
        // Winning log updates (ts 20): id=1 arrives toasted (sentinel payload →
        // fill "full-value" from base); id=2 carries a real payload (overwrite).
        let log = arrow::compute::concat_batches(
            &schema,
            &[row(1, TOASTED_SENTINEL, 20), row(2, "new-2", 20)],
        )
        .unwrap();
        let base = arrow::compute::concat_batches(
            &schema,
            &[row(1, "full-value", 10), row(2, "orig-2", 10)],
        )
        .unwrap();

        let out = merge_log_block_with_base_streaming(buffer, log, base);
        let ids = out
            .column(out.schema().index_of("id").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let payloads = out
            .column(out.schema().index_of("payload").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let tss = out
            .column(out.schema().index_of("ts").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut got: Vec<(i32, String, i64)> = (0..out.num_rows())
            .map(|i| (ids.value(i), payloads.value(i).to_string(), tss.value(i)))
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                (1, "full-value".to_string(), 20),
                (2, "new-2".to_string(), 20),
            ],
            "virtual key + FILL_UNAVAILABLE: toasted payload filled from base, key column \
             untouched, real payload overwrites"
        );
    }

    /// Java compares with reference `==`, which matches equal boxed integers only in the JVM
    /// cache range, -128 to 127.
    #[test]
    fn test_default_retain_cache_range_boundaries() {
        let json = r#"{"type":"record","name":"R","fields":[
            {"name":"below_int","type":["int","null"],"default":-129},
            {"name":"min_int","type":["int","null"],"default":-128},
            {"name":"max_long","type":["long","null"],"default":127},
            {"name":"above_long","type":["long","null"],"default":128}
        ]}"#;
        let m = parse_default_retains(json);
        assert_eq!(
            m["below_int"],
            DefaultRetain::Never,
            "int default -129 is below the JVM cache range → never retained"
        );
        assert_eq!(
            m["min_int"],
            DefaultRetain::OnInt(-128),
            "int default -128 is the cache-range lower bound → retained"
        );
        assert_eq!(
            m["max_long"],
            DefaultRetain::OnInt(127),
            "long default 127 is the cache-range upper bound → retained"
        );
        assert_eq!(
            m["above_long"],
            DefaultRetain::Never,
            "long default 128 is above the JVM cache range → never retained"
        );

        // The decision fn: a matching incoming value retains ONLY inside the range.
        assert!(
            value_is_default(&Int32Array::from(vec![Some(-128)]), &m["min_int"]),
            "incoming -128 matches the cached -128 default"
        );
        assert!(
            value_is_default(&Int64Array::from(vec![Some(127_i64)]), &m["max_long"]),
            "incoming 127 matches the cached 127 default"
        );
        assert!(
            !value_is_default(&Int32Array::from(vec![Some(-129)]), &m["below_int"]),
            "incoming -129 equals the declared default but must NOT retain (out of cache)"
        );
        assert!(
            !value_is_default(&Int64Array::from(vec![Some(128_i64)]), &m["above_long"]),
            "incoming 128 equals the declared default but must NOT retain (out of cache)"
        );
    }

    /// Java compares with reference `==`, which never matches two distinct `String` instances.
    #[test]
    fn test_string_default_never_retained() {
        let avro_json = r#"{"type":"record","name":"R","fields":[
            {"name":"_hoodie_record_key","type":"string"},
            {"name":"val","type":["string","null"],"default":"unknown"},
            {"name":"_event_lsn","type":"long"}
        ]}"#;
        assert_eq!(
            parse_default_retains(avro_json)["val"],
            DefaultRetain::Never,
            "a declared string default parses to Never (Java string == never matches)"
        );

        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("val", DataType::Utf8, true),
            Field::new("_event_lsn", DataType::Int64, false),
        ]));
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "_event_lsn".to_string(),
        );
        ctx.table_config.insert(
            PARTIAL_UPDATE_MODE.to_string(),
            PARTIAL_UPDATE_MODE_IGNORE_DEFAULTS.to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(schema.clone())
            .with_data_schema(schema.clone())
            .with_requested_schema(schema.clone())
            .with_data_schema_json(avro_json.to_string());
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
        let buffer = KeyBasedFileGroupRecordBuffer::new(
            Arc::new(ctx),
            "EVENT_TIME_ORDERING".to_string(),
            false,
        )
        .unwrap();

        let row = |key: &str, val: &str, lsn: i64| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec![key])) as _,
                    Arc::new(StringArray::from(vec![val])) as _,
                    Arc::new(Int64Array::from(vec![lsn])) as _,
                ],
            )
            .unwrap()
        };
        // Winning log update sets `val` to the declared string default "unknown":
        // it must OVERWRITE the prior "orig", not retain it.
        let log = row("k1", "unknown", 20);
        let base = row("k1", "orig", 10);

        let out = merge_log_block_with_base_streaming(buffer, log, base);
        assert_eq!(out.num_rows(), 1, "one key → one merged row");
        let keys = out
            .column(out.schema().index_of("_hoodie_record_key").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let vals = out
            .column(out.schema().index_of("val").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let lsns = out
            .column(out.schema().index_of("_event_lsn").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(
            (keys.value(0), vals.value(0), lsns.value(0)),
            ("k1", "unknown", 20),
            "string default 'unknown' must NOT retain the prior 'orig' — new value wins"
        );
    }

    // Helpers, as in Java's `BaseTestFileGroupRecordBuffer`.

    /// Wrap a RecordBatch in a LogBlock with content already populated.
    /// Used by tests so they can call `process_data_block(&mut block)` directly.
    fn make_data_block(batch: RecordBatch, instant: &str) -> LogBlock {
        let mut header = HashMap::new();
        header.insert(BlockMetadataKey::InstantTime, instant.to_string());
        LogBlock::new(
            LogFormatVersion::V1,
            BlockType::ParquetData,
            header,
            LogBlockContent::Records(RecordBatches::new_with_data_batches(vec![batch])),
            HashMap::new(),
        )
    }

    /// A delete block, so that a test runs the ordering extraction that a hand-built
    /// `DeleteRecord` skips.
    fn make_delete_block(entries: &[(&str, Option<i64>)], instant: &str) -> LogBlock {
        let schema = Arc::new(Schema::new(vec![
            Field::new("recordKey", DataType::Utf8, false),
            Field::new("partitionPath", DataType::Utf8, true),
            Field::new("orderingVal", DataType::Int64, true),
        ]));
        let keys: Vec<&str> = entries.iter().map(|(k, _)| *k).collect();
        let parts: Vec<&str> = entries.iter().map(|_| "").collect();
        let ords: Vec<Option<i64>> = entries.iter().map(|(_, o)| *o).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(StringArray::from(parts)),
                Arc::new(Int64Array::from(ords)),
            ],
        )
        .unwrap();
        let mut batches = RecordBatches::new();
        batches.push_delete_batch(batch, instant.to_string());
        let mut header = HashMap::new();
        header.insert(BlockMetadataKey::InstantTime, instant.to_string());
        LogBlock::new(
            LogFormatVersion::V1,
            BlockType::Delete,
            header,
            LogBlockContent::Records(batches),
            HashMap::new(),
        )
    }

    /// Like [`make_delete_block`] with an `Int32` ordering column: `0` decodes to
    /// [`OrderingValue::Default`], while an `Int64` `0` stays `Long(0)`, a real ordering value.
    fn make_delete_block_i32(entries: &[(&str, Option<i32>)], instant: &str) -> LogBlock {
        let schema = Arc::new(Schema::new(vec![
            Field::new("recordKey", DataType::Utf8, false),
            Field::new("partitionPath", DataType::Utf8, true),
            Field::new("orderingVal", DataType::Int32, true),
        ]));
        let keys: Vec<&str> = entries.iter().map(|(k, _)| *k).collect();
        let parts: Vec<&str> = entries.iter().map(|_| "").collect();
        let ords: Vec<Option<i32>> = entries.iter().map(|(_, o)| *o).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(StringArray::from(parts)),
                Arc::new(Int32Array::from(ords)),
            ],
        )
        .unwrap();
        let mut batches = RecordBatches::new();
        batches.push_delete_batch(batch, instant.to_string());
        let mut header = HashMap::new();
        header.insert(BlockMetadataKey::InstantTime, instant.to_string());
        LogBlock::new(
            LogFormatVersion::V1,
            BlockType::Delete,
            header,
            LogBlockContent::Records(batches),
            HashMap::new(),
        )
    }

    /// Schema: _hoodie_record_key (Utf8), counter (Int32), ts (Int64)
    /// Matches Java test schema: record_key, counter, ts
    fn create_test_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("counter", DataType::Int32, false),
            Field::new("ts", DataType::Int64, false),
        ]))
    }

    /// Create a multi-row RecordBatch from a list of (key, counter, ts).
    fn create_test_batch(records: &[(&str, i32, i64)]) -> RecordBatch {
        let schema = create_test_schema();
        let keys: Vec<&str> = records.iter().map(|(k, _, _)| *k).collect();
        let counters: Vec<i32> = records.iter().map(|(_, c, _)| *c).collect();
        let timestamps: Vec<i64> = records.iter().map(|(_, _, t)| *t).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(Int32Array::from(counters)),
                Arc::new(Int64Array::from(timestamps)),
            ],
        )
        .unwrap()
    }

    /// Build a KeyBasedFileGroupRecordBuffer with the given merge mode.
    fn build_key_based_buffer(merge_mode: &str) -> KeyBasedFileGroupRecordBuffer {
        build_key_based_buffer_with_reader_config(merge_mode, &[])
    }

    /// Build a buffer with the given merge mode and extra `hoodie_reader_config`
    /// entries (e.g. `hoodie.memory.merge.max.size` to force spilling).
    fn build_key_based_buffer_with_reader_config(
        merge_mode: &str,
        reader_config: &[(&str, &str)],
    ) -> KeyBasedFileGroupRecordBuffer {
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "ts".to_string(),
        );
        for (k, v) in reader_config {
            ctx.hoodie_reader_config
                .insert((*k).to_string(), (*v).to_string());
        }
        ctx.rebuild_record_context(String::new());
        // Prepare the schema handler so it creates and stores a DeleteContext
        // (required by KeyBasedFileGroupRecordBuffer::new).
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(create_test_schema())
            .with_data_schema(create_test_schema());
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
        let ctx = Arc::new(ctx);
        KeyBasedFileGroupRecordBuffer::new(ctx, merge_mode.to_string(), false).unwrap()
    }

    /// Extract (key, counter, ts) tuples from a RecordBatch, sorted by key.
    fn extract_records(batch: &RecordBatch) -> Vec<(String, i32, i64)> {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let counters = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let timestamps = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut result: Vec<(String, i32, i64)> = (0..batch.num_rows())
            .map(|i| {
                (
                    keys.value(i).to_string(),
                    counters.value(i),
                    timestamps.value(i),
                )
            })
            .collect();
        result.sort_by(|a, b| a.0.cmp(&b.0));
        result
    }

    // Compaction of sparse source batches.

    /// Build a wide source batch of `(key_i, i, i)` rows so the sparse-survivor
    /// pinning case has real per-row memory to release.
    fn wide_source_batch(num_rows: usize) -> Arc<RecordBatch> {
        let rows: Vec<(String, i32, i64)> = (0..num_rows)
            .map(|i| (format!("k{i:05}"), i as i32, i as i64))
            .collect();
        let refs: Vec<(&str, i32, i64)> =
            rows.iter().map(|(k, c, t)| (k.as_str(), *c, *t)).collect();
        Arc::new(create_test_batch(&refs))
    }

    /// Insert a `BatchRef` to every `stride`-th row of `src` and return the tuples of those rows.
    fn insert_strided_survivors(
        records: &mut MergeMap,
        src: &Arc<RecordBatch>,
        stride: usize,
    ) -> Vec<(String, i32, i64)> {
        let all = extract_records(src);
        let mut expected = Vec::new();
        for row in (0..src.num_rows()).step_by(stride) {
            // Row index `row` of src maps to value `(k{row}, row, row)` because
            // wide_source_batch is built in order; recover the tuple from src.
            let key = all
                .iter()
                .find(|(_, c, _)| *c == row as i32)
                .cloned()
                .unwrap();
            records.insert(
                key.0.clone(),
                BufferedRecord::new_batch_ref(key.0.clone(), src.clone(), row, None),
            );
            expected.push(key);
        }
        expected
    }

    /// Sum of `get_array_memory_size` over the DISTINCT pinned source batches
    /// referenced by the map (the real heap the BatchRefs hold alive).
    fn distinct_pinned_bytes(records: &MergeMap) -> usize {
        let mut seen: std::collections::HashSet<*const RecordBatch> =
            std::collections::HashSet::new();
        let mut total = 0;
        for r in records.values() {
            if let RecordPayload::BatchRef { batch, .. } = &r.payload
                && seen.insert(Arc::as_ptr(batch))
            {
                total += batch.get_array_memory_size();
            }
        }
        total
    }

    /// Read the (key, counter, ts) tuple a record currently resolves to (via its
    /// payload), for full-data identity assertions across a repoint.
    fn record_tuple(record: &BufferedRecord) -> (String, i32, i64) {
        let b = record.get_record().expect("data record");
        let recs = extract_records(&b);
        assert_eq!(recs.len(), 1);
        recs.into_iter().next().unwrap()
    }

    /// 16 of 512 rows survive, below `COMPACTION_LIVE_RATIO`.
    #[test]
    fn test_compaction_releases_dead_rows_and_preserves_data() {
        let mut records: MergeMap = HashMap::default();
        let src = wide_source_batch(512);
        let mut expected = insert_strided_survivors(&mut records, &src, 32); // 16 survivors
        expected.sort();

        // Drop our own strong ref so the map's BatchRefs are what pin `src`.
        let before_bytes = distinct_pinned_bytes(&records);
        let src_full_bytes = src.get_array_memory_size();
        drop(src);

        // Pre-compaction the 16 survivors pin the WHOLE 512-row batch.
        assert_eq!(
            before_bytes, src_full_bytes,
            "before compaction the survivors pin the full source batch"
        );

        compact_pinned_batches(&mut records, COMPACTION_LIVE_RATIO).unwrap();

        let after_bytes = distinct_pinned_bytes(&records);
        assert!(
            after_bytes * 4 < before_bytes,
            "compaction must release dead-row memory: before={before_bytes} after={after_bytes}"
        );

        // Full-data identity: every survivor still resolves to its original tuple.
        let mut got: Vec<(String, i32, i64)> = records.values().map(record_tuple).collect();
        got.sort();
        assert_eq!(got, expected, "data must survive the repoint byte-for-byte");

        // The compact batch holds exactly the live rows, no more.
        let compact_rows: std::collections::HashSet<usize> = records
            .values()
            .map(|r| match &r.payload {
                RecordPayload::BatchRef { batch, .. } => batch.num_rows(),
                _ => panic!("expected BatchRef after compaction"),
            })
            .collect();
        assert_eq!(
            compact_rows,
            std::collections::HashSet::from([expected.len()]),
            "the compact batch has exactly {} rows (the survivors)",
            expected.len()
        );
    }

    #[test]
    fn test_compaction_skips_dense_batches() {
        let mut records: MergeMap = HashMap::default();
        let src = wide_source_batch(10);
        // 8 of 10 rows survive → 0.8 live, above the 0.5 threshold.
        let mut expected = Vec::new();
        for row in 0..8 {
            let all = extract_records(&src);
            let t = all.iter().find(|(_, c, _)| *c == row).cloned().unwrap();
            records.insert(
                t.0.clone(),
                BufferedRecord::new_batch_ref(t.0.clone(), src.clone(), row as usize, None),
            );
            expected.push(t);
        }
        expected.sort();
        let src_ptr = Arc::as_ptr(&src);

        compact_pinned_batches(&mut records, COMPACTION_LIVE_RATIO).unwrap();

        // Still pointing at the ORIGINAL batch (not recompacted).
        for r in records.values() {
            match &r.payload {
                RecordPayload::BatchRef { batch, .. } => {
                    assert_eq!(
                        Arc::as_ptr(batch),
                        src_ptr,
                        "dense batch must not be recompacted"
                    );
                }
                _ => panic!("expected BatchRef"),
            }
        }
        let mut got: Vec<(String, i32, i64)> = records.values().map(record_tuple).collect();
        got.sort();
        assert_eq!(got, expected);
    }

    /// Compaction is idempotent: a second pass over already-compacted survivors
    /// changes nothing (data identical, no error).
    #[test]
    fn test_compaction_is_idempotent() {
        let mut records: MergeMap = HashMap::default();
        let src = wide_source_batch(256);
        let mut expected = insert_strided_survivors(&mut records, &src, 64); // 4 survivors
        expected.sort();
        drop(src);

        compact_pinned_batches(&mut records, COMPACTION_LIVE_RATIO).unwrap();
        let after_first = distinct_pinned_bytes(&records);
        compact_pinned_batches(&mut records, COMPACTION_LIVE_RATIO).unwrap();
        let after_second = distinct_pinned_bytes(&records);
        assert_eq!(
            after_first, after_second,
            "second compaction pass is a no-op on the size"
        );
        let mut got: Vec<(String, i32, i64)> = records.values().map(record_tuple).collect();
        got.sort();
        assert_eq!(got, expected);
    }

    /// Compaction leaves Delete payloads untouched (they pin nothing shared) and
    /// does not error on a mixed map.
    #[test]
    fn test_compaction_ignores_deletes() {
        let mut records: MergeMap = HashMap::default();
        let src = wide_source_batch(128);
        insert_strided_survivors(&mut records, &src, 64); // 2 sparse survivors
        records.insert(
            "del".to_string(),
            BufferedRecord::new_delete("del".into(), None),
        );
        drop(src);

        compact_pinned_batches(&mut records, COMPACTION_LIVE_RATIO).unwrap();

        assert!(
            records["del"].is_delete(),
            "delete tombstone must remain a delete after compaction"
        );
    }

    #[test]
    fn test_compaction_is_output_invariant_end_to_end() {
        fn populate() -> KeyBasedFileGroupRecordBuffer {
            let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");
            // The base batch shares no key with the log block, so all 8 log rows stay log-only.
            let block = create_test_batch(&[
                ("a", 1, 1),
                ("b", 2, 2),
                ("c", 3, 3),
                ("d", 4, 4),
                ("e", 5, 5),
                ("f", 6, 6),
                ("g", 7, 7),
                ("h", 8, 8),
            ]);
            buffer
                .process_data_block(&mut make_data_block(block, "i1"))
                .unwrap();
            buffer.set_base_file_iterator(vec![create_test_batch(&[("z", 0, 0)])]);
            buffer
        }

        let no_compact = Box::new(populate()).merge_and_collect().unwrap();
        let mut expected = extract_records(&no_compact);
        expected.sort();

        let mut compacted_buf = populate();
        compact_pinned_batches(compacted_buf.base.records.in_memory_mut(), 1.0).unwrap();
        let with_compact = Box::new(compacted_buf).merge_and_collect().unwrap();
        let mut got = extract_records(&with_compact);
        got.sort();

        assert_eq!(
            got, expected,
            "compaction must not change the merged output"
        );
    }

    /// A base-only row is emitted as a zero-copy `BatchRef` into the base batch.
    #[test]
    fn test_base_record_batch_ref_path() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");
        // Multi-row base, no log records → every output row is a base BatchRef.
        let base = create_test_batch(&[("b0", 10, 100), ("b1", 11, 101), ("b2", 12, 102)]);
        buffer.set_base_file_iterator(vec![base]);
        let result = Box::new(buffer).merge_and_collect().unwrap();
        let recs = extract_records(&result);
        assert_eq!(
            recs,
            vec![
                ("b0".to_string(), 10, 100),
                ("b1".to_string(), 11, 101),
                ("b2".to_string(), 12, 102),
            ],
            "base-only rows must pass through the BatchRef path with exact data"
        );
    }

    // CUSTOM merge mode: the merger decides base-vs-log, not `pick_winner`.

    /// One metadata record of the FILES type, holding `entries`.
    fn metadata_batch(key: &str, entries: &[(&str, i64)]) -> RecordBatch {
        use arrow_array::builder::{
            BooleanBuilder, Int64Builder, MapBuilder, StringBuilder, StructBuilder,
        };
        let value_fields = vec![
            Field::new("size", DataType::Int64, false),
            Field::new("isDeleted", DataType::Boolean, false),
        ];
        let mut builder = MapBuilder::new(
            None,
            StringBuilder::new(),
            StructBuilder::new(
                arrow_schema::Fields::from(value_fields),
                vec![
                    Box::new(Int64Builder::new()),
                    Box::new(BooleanBuilder::new()),
                ],
            ),
        );
        for (name, size) in entries {
            builder.keys().append_value(name);
            let values = builder.values();
            values
                .field_builder::<Int64Builder>(0)
                .unwrap()
                .append_value(*size);
            values
                .field_builder::<BooleanBuilder>(1)
                .unwrap()
                .append_value(false);
            values.append(true);
        }
        builder.append(true).unwrap();
        let map = builder.finish();

        // The builder names the entries struct and its fields its own way; the
        // schema is taken from the built array so the batch is self-consistent.
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("type", DataType::Int32, false),
            Field::new("filesystemMetadata", map.data_type().clone(), false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![key])),
                Arc::new(arrow_array::Int32Array::from(vec![2])),
                Arc::new(map),
            ],
        )
        .unwrap()
    }

    /// A buffer whose table config names the metadata payload, so CUSTOM resolves
    /// to the metadata merger.
    fn build_metadata_buffer(schema: SchemaRef) -> KeyBasedFileGroupRecordBuffer {
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::RecordKeyFields.as_ref().to_string(),
            "key".to_string(),
        );
        ctx.table_config.insert(
            HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
            "false".to_string(),
        );
        ctx.table_config.insert(
            "hoodie.compaction.payload.class".to_string(),
            "org.apache.hudi.metadata.HoodieMetadataPayload".to_string(),
        );
        ctx.table_config.insert(
            "hoodie.record.merge.strategy.id".to_string(),
            "00000000-0000-0000-0000-000000000000".to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(schema.clone())
            .with_data_schema(schema);
        let key_field = ctx.record_key_field().to_string();
        handler
            .prepare_required_schema(true, &[key_field], &[], &ctx.table_config, false, "CUSTOM")
            .unwrap();
        ctx.schema_handler = handler;
        KeyBasedFileGroupRecordBuffer::new(Arc::new(ctx), "CUSTOM".to_string(), false).unwrap()
    }

    /// The `filesystemMetadata` entries of the merged output, sorted.
    fn merged_entries(batch: &RecordBatch) -> Vec<(String, i64)> {
        use arrow_array::Array;
        use arrow_array::cast::AsArray;
        let map = batch
            .column_by_name("filesystemMetadata")
            .expect("the map column")
            .as_map();
        assert_eq!(batch.num_rows(), 1, "one key was merged");
        let entries = map.value(0);
        let names = entries.column(0).as_string::<i32>();
        let sizes = entries
            .column(1)
            .as_struct()
            .column_by_name("size")
            .unwrap()
            .as_primitive::<arrow_array::types::Int64Type>();
        let mut out: Vec<(String, i64)> = (0..names.len())
            .map(|i| (names.value(i).to_string(), sizes.value(i)))
            .collect();
        out.sort();
        out
    }

    /// Calls `merge_base_batch` because the vectorized kernel has its own winner selection;
    /// `merge_and_collect` takes the row path, which always asks the merger.
    #[test]
    fn custom_merge_mode_folds_the_base_row_rather_than_replacing_it() {
        let base = metadata_batch("p", &[("a.parquet", 100)]);
        let schema = base.schema();
        let mut buffer = build_metadata_buffer(schema.clone());

        // The log names a file the base does not, and vice versa.
        let mut block = make_data_block(metadata_batch("p", &[("b.parquet", 200)]), "002");
        buffer.process_data_block(&mut block).unwrap();

        let merged = buffer
            .merge_base_batch(&base, &schema)
            .unwrap()
            .expect("the conflicting row is merged, so a batch is produced");
        assert_eq!(
            merged_entries(&merged),
            vec![
                ("a.parquet".to_string(), 100),
                ("b.parquet".to_string(), 200)
            ],
            "the base file's entry must survive the merge; taking the log record \
             whole loses every file only the base listed"
        );
    }

    /// Ordering values are read from the `ts` column, through the row path.
    #[test]
    fn test_event_time_mor_lower_ordering_log_update_loses_to_base() {
        let mut buffer = build_key_based_buffer("EVENT_TIME_ORDERING");
        // Log update for k1 with LOWER ts (50) than the base (100), plus k3 with a
        // HIGHER ts (200) as a sanity that a genuinely-newer update DOES win.
        let mut lower = make_data_block(create_test_batch(&[("k1", 2, 50)]), "002");
        buffer.process_data_block(&mut lower).unwrap();
        let mut higher = make_data_block(create_test_batch(&[("k3", 2, 200)]), "002");
        buffer.process_data_block(&mut higher).unwrap();
        // Base file: k1 ts=100 (should beat the ts=50 update), k2 ts=100 (untouched),
        // k3 ts=100 (should lose to the ts=200 update).
        let base = create_test_batch(&[("k1", 1, 100), ("k2", 1, 100), ("k3", 1, 100)]);
        buffer.set_base_file_iterator(vec![base]);
        let out = Box::new(buffer).merge_and_collect().unwrap();
        let recs = extract_records(&out);
        assert_eq!(
            recs,
            vec![
                ("k1".to_string(), 1, 100), // base wins: ts 100 > 50 (lower update loses)
                ("k2".to_string(), 1, 100), // untouched base
                ("k3".to_string(), 2, 200), // update wins: ts 200 > 100 (higher update wins)
            ],
            "EVENT_TIME MOR: base with higher ts must beat a lower-ts log update; \
             a higher-ts update must beat the base"
        );
    }

    // Spill tier: the output must equal that of a run without a spill.

    /// Update every key in several log blocks, add a base file and merge. Returns the sorted
    /// rows and whether the merge map spilled.
    #[cfg(feature = "spill-rocksdb")]
    fn run_churn_merge(reader_config: &[(&str, &str)]) -> (Vec<(String, i32, i64)>, bool) {
        let mut buffer =
            build_key_based_buffer_with_reader_config("COMMIT_TIME_ORDERING", reader_config);
        const N: usize = 200;
        const ROUNDS: i32 = 4;
        // Several update rounds: every key rewritten each round (commit-time:
        // last writer wins → final round's value survives).
        for round in 0..ROUNDS {
            let rows: Vec<(String, i32, i64)> = (0..N)
                .map(|i| (format!("k{i:04}"), round * 1000 + i as i32, round as i64))
                .collect();
            let refs: Vec<(&str, i32, i64)> =
                rows.iter().map(|(k, c, t)| (k.as_str(), *c, *t)).collect();
            buffer
                .process_data_block(&mut make_data_block(
                    create_test_batch(&refs),
                    &format!("instant{round}"),
                ))
                .unwrap();
        }
        // Base file holds an older value for every key (the log must win).
        let base_rows: Vec<(String, i32, i64)> =
            (0..N).map(|i| (format!("k{i:04}"), -1, -1)).collect();
        let base_refs: Vec<(&str, i32, i64)> = base_rows
            .iter()
            .map(|(k, c, t)| (k.as_str(), *c, *t))
            .collect();
        buffer.set_base_file_iterator(vec![create_test_batch(&base_refs)]);

        let spilled = buffer.base.records.spill_fired();
        let out = Box::new(buffer).merge_and_collect().unwrap();
        let mut recs = extract_records(&out);
        recs.sort();
        (recs, spilled)
    }

    /// Times one `merge_base_batch` call with and without a spilled merge map. Run it with
    /// `cargo test -p hudi-core --release --lib <test name> -- --ignored --nocapture`.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    #[ignore = "measurement, not an assertion"]
    fn spilled_merge_blocking_duration() {
        use std::time::Instant;

        // Enough distinct keys to span far more spill batches than the decoded
        // cache holds, so a scattered probe order really does evict.
        const KEYS: usize = 50_000;
        // 1024 is the engine's `MERGE_CHUNK_ROWS`; 8192 shows the cost of a larger chunk.
        const CHUNK_SIZES: [usize; 2] = [1_024, 8_192];

        let build = |budget: &[(&str, &str)]| {
            let mut buffer =
                build_key_based_buffer_with_reader_config("COMMIT_TIME_ORDERING", budget);
            let rows: Vec<(String, i32, i64)> = (0..KEYS)
                .map(|i| (format!("k{i:06}"), i as i32, 1))
                .collect();
            // In chunks, so the map spills progressively as a real scan does.
            for chunk in rows.chunks(4096) {
                let refs: Vec<(&str, i32, i64)> =
                    chunk.iter().map(|(k, c, t)| (k.as_str(), *c, *t)).collect();
                buffer
                    .process_data_block(&mut make_data_block(create_test_batch(&refs), "i0"))
                    .unwrap();
            }
            buffer
        };

        let schema = create_test_schema();

        // The no-spill run is the baseline that shows the spill's own share of the time.
        let spill_budget: &[(&str, &str)] = &[("hoodie.memory.merge.max.size", "1024")];
        let no_budget: &[(&str, &str)] = &[];
        for rows in CHUNK_SIZES {
            // Ascending: consecutive keys, so one spilled batch is exhausted
            // before the next is touched.
            let ascending: Vec<String> = (0..rows).map(|i| format!("k{i:06}")).collect();
            // Consecutive rows land in different spilled batches, so the cache rarely hits.
            let scattered: Vec<String> = (0..rows)
                .map(|i| format!("k{:06}", (i * 7919) % KEYS))
                .collect();

            for (tier, budget) in [("no-spill", no_budget), ("spilled", spill_budget)] {
                for (order, keys) in [("ascending", &ascending), ("scattered", &scattered)] {
                    let mut buffer = build(budget);
                    let spilled = buffer.base.records.spill_fired();
                    assert_eq!(
                        spilled,
                        tier == "spilled",
                        "the {tier} leg must{} spill",
                        if tier == "spilled" { "" } else { " not" }
                    );
                    let refs: Vec<(&str, i32, i64)> =
                        keys.iter().map(|k| (k.as_str(), 0i32, 0i64)).collect();
                    let base = create_test_batch(&refs);

                    let start = Instant::now();
                    let merged = buffer.merge_base_batch(&base, &schema).unwrap();
                    let elapsed = start.elapsed();

                    let rows_out = merged.map(|b| b.num_rows()).unwrap_or(0);
                    println!(
                        "[spill-blocking] {rows:5} rows | {tier:8} | {order:9} -> {:>12?} \
                         ({rows_out} out, {:.2} us/row)",
                        elapsed,
                        elapsed.as_secs_f64() * 1e6 / rows as f64,
                    );
                }
            }
        }
    }

    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn test_churn_spill_output_matches_no_spill_baseline_and_spill_fires() {
        // Baseline: default 1 GiB budget → never spills for this small workload.
        let (baseline, baseline_spilled) = run_churn_merge(&[]);
        assert!(
            !baseline_spilled,
            "baseline (default budget) must not spill for this small workload"
        );
        assert_eq!(baseline.len(), 200, "200 distinct keys survive the merge");
        // Every key resolves to its FINAL update round value (round 3 = 3000+i).
        for (i, (key, counter, ts)) in baseline.iter().enumerate() {
            assert_eq!(key, &format!("k{i:04}"));
            assert_eq!(*counter, 3000 + i as i32, "log's last writer must win");
            assert_eq!(*ts, 3);
        }

        // Spill-engaged: a tiny budget (1 KiB → 0.8 KiB − reserved saturates to
        // 0) forces every NEW key to spill to RocksDB.
        let (spilled_out, did_spill) = run_churn_merge(&[("hoodie.memory.merge.max.size", "1024")]);
        assert!(
            did_spill,
            "a 1 KiB merge budget must engage the RocksDB spill tier"
        );

        // Byte-identical output despite the spill round-trip (Arrow IPC through
        // RocksDB and back): full-data equivalence, not just counts (guide §5).
        assert_eq!(
            spilled_out, baseline,
            "spilled output must be byte-identical to the no-spill baseline"
        );
    }

    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn test_churn_spill_preserves_deletes() {
        // Build two buffers (spill + no-spill) with one log delete among updates.
        fn run(reader_config: &[(&str, &str)]) -> (Vec<(String, i32, i64)>, bool) {
            let mut buffer =
                build_key_based_buffer_with_reader_config("COMMIT_TIME_ORDERING", reader_config);
            // 10 keys updated, then key "k0005" deleted via a tombstone.
            let rows: Vec<(String, i32, i64)> =
                (0..10i32).map(|i| (format!("k{i:04}"), i, 1)).collect();
            let refs: Vec<(&str, i32, i64)> =
                rows.iter().map(|(k, c, t)| (k.as_str(), *c, *t)).collect();
            buffer
                .process_data_block(&mut make_data_block(create_test_batch(&refs), "i0"))
                .unwrap();
            // Delete a key whose update is already buffered.
            buffer
                .process_next_deleted_record(
                    DeleteRecord {
                        record_key: "k0005".to_string(),
                        ordering_value: None,
                    },
                    "k0005",
                )
                .unwrap();
            let spilled = buffer.base.records.spill_fired();
            buffer.set_base_file_iterator(vec![]);
            let out = Box::new(buffer).merge_and_collect().unwrap();
            let mut recs = extract_records(&out);
            recs.sort();
            (recs, spilled)
        }
        let (baseline, _) = run(&[]);
        let (spilled, did_spill) = run(&[("hoodie.memory.merge.max.size", "1024")]);
        assert!(did_spill, "tiny budget must spill");
        assert!(
            !spilled.iter().any(|(k, _, _)| k == "k0005"),
            "deleted key must be absent from spilled output"
        );
        assert_eq!(
            spilled, baseline,
            "spilled output (with delete) must match no-spill baseline"
        );
    }

    // Ports of Java's `TestKeyBasedFileGroupRecordBuffer`.

    /// Build a KeyBasedFileGroupRecordBuffer with a custom delete marker.
    /// Mirrors Java's `buildKeyBasedFileGroupRecordBuffer(..., deleteMarkerKeyValue)`.
    fn build_key_based_buffer_with_delete_marker(
        merge_mode: &str,
        delete_key: &str,
        delete_marker_value: &str,
    ) -> KeyBasedFileGroupRecordBuffer {
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "ts".to_string(),
        );
        ctx.table_config.insert(
            "hoodie.record.merge.property.hoodie.payload.delete.field".to_string(),
            delete_key.to_string(),
        );
        ctx.table_config.insert(
            "hoodie.record.merge.property.hoodie.payload.delete.marker".to_string(),
            delete_marker_value.to_string(),
        );
        ctx.rebuild_record_context(String::new());
        // Prepare the schema handler so it creates and stores a DeleteContext.
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(create_test_schema())
            .with_data_schema(create_test_schema());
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
        let ctx = Arc::new(ctx);
        KeyBasedFileGroupRecordBuffer::new(ctx, merge_mode.to_string(), false).unwrap()
    }

    /// Port of Java's `TestKeyBasedFileGroupRecordBuffer#readWithCommitTimeOrdering`.
    /// `counter = 3` is the custom delete marker.
    #[test]
    fn test_read_with_commit_time_ordering() {
        let mut buffer =
            build_key_based_buffer_with_delete_marker("COMMIT_TIME_ORDERING", "counter", "3");

        // DataBlock1: testRecord1UpdateWithSameTime, testRecord2Update, testRecord2EarlierUpdate
        let block1 = create_test_batch(&[
            ("1", 2, 1), // record1UpdateWithSameTime
            ("2", 1, 2), // record2Update
            ("2", 1, 0), // record2EarlierUpdate (overwrites in commit-time)
        ]);
        buffer
            .process_data_block(&mut make_data_block(block1, "instant1"))
            .unwrap();

        // DataBlock2: testRecord2EarlierUpdate, testRecord3Update, testRecord3DeleteByFieldValue
        let block2 = create_test_batch(&[
            ("2", 1, 0), // record2EarlierUpdate (same value, overwrites)
            ("3", 1, 2), // record3Update
            ("3", 3, 1), // record3DeleteByFieldValue (counter=3 → delete, overwrites)
        ]);
        buffer
            .process_data_block(&mut make_data_block(block2, "instant2"))
            .unwrap();

        let base = create_test_batch(&[("1", 1, 1), ("2", 1, 1), ("3", 1, 1)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        // Java: assertEquals(Arrays.asList(testRecord1UpdateWithSameTime,
        //       testRecord2EarlierUpdate), actualRecords);
        assert_eq!(result.num_rows(), 2);
        assert_eq!(records[0], ("1".to_string(), 2, 1)); // record1UpdateWithSameTime
        assert_eq!(records[1], ("2".to_string(), 1, 0)); // record2EarlierUpdate (last write)
    }

    /// Java's `TestKeyBasedFileGroupRecordBuffer#readWithEventTimeOrdering` without its delete
    /// marker: the `counter = 3` row is a plain stale update here.
    #[test]
    fn test_read_with_event_time_ordering() {
        let mut buffer = build_key_based_buffer("EVENT_TIME_ORDERING");

        let block = create_test_batch(&[
            ("1", 2, 1), // record1 update (same time → new wins)
            ("2", 1, 2), // record2 update (ts=2)
            ("2", 1, 0), // record2 earlier update (ts=0 < ts=2 → ignored)
            ("3", 1, 2), // record3 update (ts=2)
            ("3", 3, 1), // record3 "delete" (ts=1 < ts=2 → ignored)
        ]);
        buffer
            .process_data_block(&mut make_data_block(block, "instant1"))
            .unwrap();

        let base = create_test_batch(&[("1", 1, 1), ("2", 1, 1), ("3", 1, 1)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        assert_eq!(result.num_rows(), 3);
        assert_eq!(records[0], ("1".to_string(), 2, 1)); // updated
        assert_eq!(records[1], ("2".to_string(), 1, 2)); // update with ts=2 wins
        assert_eq!(records[2], ("3".to_string(), 1, 2)); // update with ts=2 wins over "delete"
    }

    /// Buffer whose table and data schema are the given schema, for delete-flag
    /// scenarios that need columns beyond the default test schema.
    fn build_key_based_buffer_with_schema(
        merge_mode: &str,
        schema: Arc<Schema>,
    ) -> KeyBasedFileGroupRecordBuffer {
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "ts".to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(schema.clone())
            .with_data_schema(schema);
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
        KeyBasedFileGroupRecordBuffer::new(Arc::new(ctx), merge_mode.to_string(), false).unwrap()
    }

    /// Keys surviving a merge, for the delete-flag scenarios below.
    fn surviving_keys(batch: &RecordBatch) -> Vec<String> {
        let keys = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut out: Vec<String> = (0..batch.num_rows())
            .map(|i| keys.value(i).to_string())
            .collect();
        out.sort();
        out
    }

    /// `(key, ts, _hoodie_is_deleted)` batch for the flag-delete scenarios.
    fn flag_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("_hoodie_is_deleted", DataType::Boolean, true),
        ]))
    }

    fn flag_batch(rows: &[(&str, i64, Option<bool>)]) -> RecordBatch {
        use arrow_array::BooleanArray;
        RecordBatch::try_new(
            flag_schema(),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|(k, _, _)| *k).collect::<Vec<_>>(),
                )) as _,
                Arc::new(Int64Array::from(
                    rows.iter().map(|(_, t, _)| *t).collect::<Vec<_>>(),
                )) as _,
                Arc::new(BooleanArray::from(
                    rows.iter().map(|(_, _, d)| *d).collect::<Vec<_>>(),
                )) as _,
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_data_block_hoodie_is_deleted_flag_drives_the_merge() {
        let mut buffer = build_key_based_buffer_with_schema("COMMIT_TIME_ORDERING", flag_schema());
        let log = flag_batch(&[
            ("k1", 5, Some(true)),  // flag delete of a base row
            ("k2", 5, Some(false)), // ordinary update
            ("k4", 5, Some(true)),  // flag delete of an absent key: no output row
        ]);
        buffer
            .process_data_block(&mut make_data_block(log, "instant1"))
            .unwrap();
        buffer.set_base_file_iterator(vec![flag_batch(&[
            ("k1", 1, None),
            ("k2", 1, None),
            ("k3", 1, None),
        ])]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        assert_eq!(surviving_keys(&result), ["k2", "k3"]);
    }

    /// Under event-time ordering a stale `_hoodie_is_deleted` record loses the
    /// ordering comparison like any other delete: the base row survives.
    #[test]
    fn test_data_block_hoodie_is_deleted_stale_flag_loses_under_event_time() {
        let mut buffer = build_key_based_buffer_with_schema("EVENT_TIME_ORDERING", flag_schema());
        let log = flag_batch(&[
            ("k1", 1, Some(true)),  // stale flag delete: base ts=10 wins
            ("k2", 20, Some(true)), // newer flag delete: applies
        ]);
        buffer
            .process_data_block(&mut make_data_block(log, "instant1"))
            .unwrap();
        buffer.set_base_file_iterator(vec![flag_batch(&[("k1", 10, None), ("k2", 10, None)])]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        assert_eq!(surviving_keys(&result), ["k1"]);
    }

    #[test]
    fn test_data_block_hoodie_operation_delete_drives_the_merge() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("_hoodie_operation", DataType::Utf8, true),
        ]));
        let op_batch = |rows: &[(&str, i64, Option<&str>)]| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(
                        rows.iter().map(|(k, _, _)| *k).collect::<Vec<_>>(),
                    )) as _,
                    Arc::new(Int64Array::from(
                        rows.iter().map(|(_, t, _)| *t).collect::<Vec<_>>(),
                    )) as _,
                    Arc::new(StringArray::from(
                        rows.iter().map(|(_, _, o)| *o).collect::<Vec<_>>(),
                    )) as _,
                ],
            )
            .unwrap()
        };

        let mut buffer = build_key_based_buffer_with_schema("COMMIT_TIME_ORDERING", schema.clone());
        // Phase 2 of DeleteContext needs the reader schema to locate
        // `_hoodie_operation`, as the loader provides in production.
        buffer.set_reader_schema(schema.clone());
        let log = op_batch(&[
            ("k1", 5, Some("D")),  // delete
            ("k2", 5, Some("-U")), // update-before: also a delete
            ("k3", 5, Some("U")),  // ordinary update
        ]);
        buffer
            .process_data_block(&mut make_data_block(log, "instant1"))
            .unwrap();
        buffer.set_base_file_iterator(vec![op_batch(&[
            ("k1", 1, None),
            ("k2", 1, None),
            ("k3", 1, None),
            ("k4", 1, None),
        ])]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        assert_eq!(surviving_keys(&result), ["k3", "k4"]);
    }

    // Phase A scans log blocks, phase B merges base rows, phase C emits log-only rows.

    #[test]
    fn test_phase_a_data_record_overwrites_existing() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Two records for same key in one block
        let block = create_test_batch(&[("k", 1, 10), ("k", 2, 20)]);
        buffer
            .process_data_block(&mut make_data_block(block, "instant1"))
            .unwrap();

        assert_eq!(buffer.size(), 1);
        let record = buffer.base.records.get("k").unwrap().unwrap();
        // In commit-time: last writer wins → second record (counter=2, ts=20)
        assert!(!record.is_delete());
    }

    #[test]
    fn test_phase_b_key_in_both_base_and_log() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        let log_block = create_test_batch(&[("k1", 2, 2)]);
        buffer
            .process_data_block(&mut make_data_block(log_block, "instant1"))
            .unwrap();

        let base = create_test_batch(&[("k1", 1, 1)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        assert_eq!(result.num_rows(), 1);
        assert_eq!(records[0], ("k1".to_string(), 2, 2)); // log wins
    }

    #[test]
    fn test_phase_b_key_only_in_base() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");
        // No log records

        let base = create_test_batch(&[("k2", 1, 1)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        assert_eq!(result.num_rows(), 1);
        assert_eq!(records[0], ("k2".to_string(), 1, 1)); // base as-is
    }

    #[test]
    fn test_phase_b_delete_in_log() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Insert a delete record directly into the map
        buffer
            .base
            .records
            .insert(
                "k3".to_string(),
                BufferedRecord::new_delete("k3".to_string(), None),
            )
            .unwrap();

        let base = create_test_batch(&[("k3", 1, 1)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();

        assert_eq!(result.num_rows(), 0);
    }

    #[test]
    fn test_phase_c_log_only_insert() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        let log_block = create_test_batch(&[("k4", 1, 1)]);
        buffer
            .process_data_block(&mut make_data_block(log_block, "instant1"))
            .unwrap();

        // No base file
        buffer.set_base_file_iterator(vec![]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        assert_eq!(result.num_rows(), 1);
        assert_eq!(records[0], ("k4".to_string(), 1, 1)); // insert from log
    }

    /// An exhausted iterator would keep the RocksDB handle and the spill directory alive.
    #[test]
    fn test_drain_log_only_releases_iter_on_exhaustion() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");
        buffer
            .process_data_block(&mut make_data_block(
                create_test_batch(&[("k1", 1, 1), ("k2", 2, 2)]),
                "instant1",
            ))
            .unwrap();
        let schema = create_test_schema();
        // First call drains all log-only inserts (2 rows < DEFAULT_BATCH_SIZE), so
        // the drain is exhausted within this call.
        let chunk = buffer.drain_log_only_inserts(&schema).unwrap();
        assert!(chunk.is_some(), "log-only inserts drained as a chunk");
        assert!(
            buffer.base.log_drain_iter.is_none(),
            "exhausted drain iterator must be released (RocksDB handle + temp dir freed), \
             not held as an exhausted Some(..)"
        );
        // A subsequent call is a clean Ok(None).
        assert!(buffer.drain_log_only_inserts(&schema).unwrap().is_none());
    }

    #[test]
    fn test_phase_c_empty_log_map() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");
        // No log records

        let base = create_test_batch(&[("k1", 1, 1), ("k2", 2, 2)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        assert_eq!(result.num_rows(), 2);
        assert_eq!(records[0], ("k1".to_string(), 1, 1));
        assert_eq!(records[1], ("k2".to_string(), 2, 2));
    }

    #[test]
    fn test_phase_c_empty_base() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        let log_block = create_test_batch(&[("k1", 1, 1), ("k2", 2, 2)]);
        buffer
            .process_data_block(&mut make_data_block(log_block, "instant1"))
            .unwrap();

        buffer.set_base_file_iterator(vec![]);

        let result = Box::new(buffer).merge_and_collect().unwrap();

        assert_eq!(result.num_rows(), 2);
    }

    #[test]
    fn test_multiple_writes_same_key_commit_time() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Block 1: key "k" with counter=1
        let block1 = create_test_batch(&[("k", 1, 10)]);
        buffer
            .process_data_block(&mut make_data_block(block1, "i1"))
            .unwrap();

        // Block 2: same key with counter=2
        let block2 = create_test_batch(&[("k", 2, 20)]);
        buffer
            .process_data_block(&mut make_data_block(block2, "i2"))
            .unwrap();

        // Block 3: same key with counter=3
        let block3 = create_test_batch(&[("k", 3, 30)]);
        buffer
            .process_data_block(&mut make_data_block(block3, "i3"))
            .unwrap();

        assert_eq!(buffer.size(), 1);

        buffer.set_base_file_iterator(vec![]);
        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        assert_eq!(records[0], ("k".to_string(), 3, 30)); // last write wins
    }

    #[test]
    fn test_mixed_base_log_delete_insert() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Log: update k1, update k2
        let log_block = create_test_batch(&[("k1", 10, 100), ("k2", 20, 200)]);
        buffer
            .process_data_block(&mut make_data_block(log_block, "i1"))
            .unwrap();

        // Log: delete k3 (insert as delete record directly)
        buffer
            .base
            .records
            .insert(
                "k3".to_string(),
                BufferedRecord::new_delete("k3".to_string(), None),
            )
            .unwrap();

        // Log: insert k4 (new key not in base)
        let log_insert = create_test_batch(&[("k4", 40, 400)]);
        buffer
            .process_data_block(&mut make_data_block(log_insert, "i2"))
            .unwrap();

        // Base file
        let base = create_test_batch(&[("k1", 1, 1), ("k2", 2, 2), ("k3", 3, 3)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        // k1=updated, k2=updated, k3=deleted(absent), k4=inserted
        assert_eq!(result.num_rows(), 3);
        assert_eq!(records[0], ("k1".to_string(), 10, 100));
        assert_eq!(records[1], ("k2".to_string(), 20, 200));
        assert_eq!(records[2], ("k4".to_string(), 40, 400));
    }

    #[test]
    fn test_merge_stats_counts_inserts_updates_deletes() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Log: update k1, update k2.
        let log_block = create_test_batch(&[("k1", 10, 100), ("k2", 20, 200)]);
        buffer
            .process_data_block(&mut make_data_block(log_block, "i1"))
            .unwrap();

        // Log: delete k3.
        buffer
            .base
            .records
            .insert(
                "k3".to_string(),
                BufferedRecord::new_delete("k3".to_string(), None),
            )
            .unwrap();

        // Log: insert k4 (new key not in base).
        let log_insert = create_test_batch(&[("k4", 40, 400)]);
        buffer
            .process_data_block(&mut make_data_block(log_insert, "i2"))
            .unwrap();

        // Base file: k1, k2, k3.
        let base = create_test_batch(&[("k1", 1, 1), ("k2", 2, 2), ("k3", 3, 3)]);
        buffer.set_base_file_iterator(vec![base]);

        let (result, stats) = Box::new(buffer).merge_and_collect_with_stats().unwrap();

        assert_eq!(result.num_rows(), 3, "k1, k2 updated + k4 inserted");
        assert_eq!(stats.num_updates, 2, "k1 and k2 are base+log updates");
        assert_eq!(stats.num_deletes, 1, "k3 deleted");
        assert_eq!(stats.num_inserts, 1, "k4 is a log-only insert");
    }

    /// Process next data record increments total_log_records.
    #[test]
    fn test_process_next_data_record_increments_counter() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        let block = create_test_batch(&[("k1", 1, 1), ("k2", 2, 2)]);
        buffer
            .process_data_block(&mut make_data_block(block, "i1"))
            .unwrap();

        assert_eq!(buffer.get_total_log_records(), 2);
    }

    /// contains_log_record checks key existence.
    #[test]
    fn test_contains_log_record() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        let block = create_test_batch(&[("k1", 1, 1)]);
        buffer
            .process_data_block(&mut make_data_block(block, "i1"))
            .unwrap();

        assert!(buffer.contains_log_record("k1"));
        assert!(!buffer.contains_log_record("k2"));
    }

    /// Port of `TestKeyBasedFileGroupRecordBuffer#readWithCommitTimeOrderingWithRecords`.
    #[test]
    fn test_read_with_commit_time_ordering_with_records() {
        let mut buffer =
            build_key_based_buffer_with_delete_marker("COMMIT_TIME_ORDERING", "counter", "3");

        // Data records (log updates)
        let updates = create_test_batch(&[
            ("1", 2, 1), // record1UpdateWithSameTime
            ("2", 1, 2), // record2Update
            ("3", 1, 2), // record3Update
            ("4", 1, 0), // record4EarlierUpdate
            ("7", 1, 5), // record7 (log-only insert)
        ]);
        buffer
            .process_data_block(&mut make_data_block(updates, "instant2"))
            .unwrap();

        // Delete records with default ordering (0) for commit-time mode
        // In Java: convertToHoodieRecordsListForDeletes(..., true) → ordering=0 (default)
        let delete_5 = DeleteRecord {
            record_key: "5".to_string(),
            ordering_value: Some(OrderingValue::Long(0)),
        };
        buffer.process_next_deleted_record(delete_5, "5").unwrap();

        let delete_6 = DeleteRecord {
            record_key: "6".to_string(),
            ordering_value: Some(OrderingValue::Long(0)),
        };
        buffer.process_next_deleted_record(delete_6, "6").unwrap();

        // Base file: testRecord1-6
        let base = create_test_batch(&[
            ("1", 1, 1),
            ("2", 1, 1),
            ("3", 1, 1),
            ("4", 2, 1), // testRecord4 (counter=2)
            ("5", 1, 1),
            ("6", 1, 5), // testRecord6 (ts=5)
        ]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        // The log wins for every key: 1 to 4 are updated, 5 and 6 deleted, 7 inserted.
        assert_eq!(result.num_rows(), 5);
        assert_eq!(records[0], ("1".to_string(), 2, 1));
        assert_eq!(records[1], ("2".to_string(), 1, 2));
        assert_eq!(records[2], ("3".to_string(), 1, 2));
        assert_eq!(records[3], ("4".to_string(), 1, 0));
        assert_eq!(records[4], ("7".to_string(), 1, 5));
    }

    /// Port of `TestKeyBasedFileGroupRecordBuffer#readWithEventTimeOrderingAndDeleteBlock`.
    #[test]
    fn test_read_with_event_time_ordering_and_delete_block() {
        let mut buffer = build_key_based_buffer("EVENT_TIME_ORDERING");

        // DataBlock1
        let block1 = create_test_batch(&[
            ("1", 2, 1), // key 1 update (ts=1)
            ("2", 2, 2), // key 2 update (ts=2)
            ("3", 1, 1), // key 3 (ts=1)
        ]);
        buffer
            .process_data_block(&mut make_data_block(block1, "instant1"))
            .unwrap();

        // DeleteBlock: delete key "1" with ts=2 (wins over existing ts=1)
        // For EVENT_TIME_ORDERING, delete with higher ts wins
        let delete_record_1 = DeleteRecord {
            record_key: "1".to_string(),
            ordering_value: Some(OrderingValue::Long(2)),
        };
        buffer
            .process_next_deleted_record(delete_record_1, "1")
            .unwrap();

        // Delete key "2" with ts=-1 (loses to existing ts=2)
        let delete_record_2 = DeleteRecord {
            record_key: "2".to_string(),
            ordering_value: Some(OrderingValue::Long(-1)),
        };
        buffer
            .process_next_deleted_record(delete_record_2, "2")
            .unwrap();

        // Delete key "3" with no ordering (wins by default)
        let delete_record_3 = DeleteRecord {
            record_key: "3".to_string(),
            ordering_value: None,
        };
        buffer
            .process_next_deleted_record(delete_record_3, "3")
            .unwrap();

        // DataBlock2
        let block2 = create_test_batch(&[
            ("2", 1, 0), // key 2 earlier update (ts=0, loses to ts=2)
            ("3", 1, 2), // key 3 update (ts=2, wins over delete with no ordering)
        ]);
        buffer
            .process_data_block(&mut make_data_block(block2, "instant2"))
            .unwrap();

        // Base file
        let base = create_test_batch(&[("1", 1, 1), ("2", 1, 1), ("3", 1, 1)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        // key1: deleted (absent), key2: update(ts=2), key3: update(ts=2)
        assert_eq!(result.num_rows(), 2, "Expected 2 rows: key1 deleted");
        assert_eq!(records[0], ("2".to_string(), 2, 2)); // key2 with ts=2 update
        assert_eq!(records[1], ("3".to_string(), 1, 2)); // key3 with ts=2 update
    }

    #[test]
    fn test_event_time_delete_block_rejects_lower_ordering_delete() {
        // The delete goes through `process_delete_block`, which extracts its ordering value.
        let mut buffer = build_key_based_buffer("EVENT_TIME_ORDERING");

        // Existing records (log data block): keys 2,5,6 all at ts=100.
        let data = create_test_batch(&[("2", 20, 100), ("5", 50, 100), ("6", 60, 100)]);
        buffer
            .process_data_block(&mut make_data_block(data, "instant1"))
            .unwrap();

        // Key 2 is below ts=100 (the row survives), key 5 equal and key 6 above (both deleted).
        buffer
            .process_delete_block(&mut make_delete_block(
                &[("2", Some(99)), ("5", Some(100)), ("6", Some(101))],
                "instant2",
            ))
            .unwrap();

        buffer.set_base_file_iterator(vec![]);
        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);
        assert_eq!(
            result.num_rows(),
            1,
            "only key 2 survives: its ts=100 out-ranks the ts=99 delete"
        );
        assert_eq!(records[0], ("2".to_string(), 20, 100));
    }

    #[test]
    fn test_event_time_delete_block_vs_base_file_rejects_lower_ordering() {
        // The records are in the base file, so the final merge decides, not the log-vs-log merge.
        let mut buffer = build_key_based_buffer("EVENT_TIME_ORDERING");

        // Delete block FIRST (base not yet seen → delete buffered with its ts).
        buffer
            .process_delete_block(&mut make_delete_block(
                &[("2", Some(99)), ("5", Some(100)), ("6", Some(101))],
                "instant1",
            ))
            .unwrap();

        // Base file: keys 2,5,6 all at ts=100.
        let base = create_test_batch(&[("2", 20, 100), ("5", 50, 100), ("6", 60, 100)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);
        assert_eq!(
            result.num_rows(),
            1,
            "only key 2 survives: base ts=100 out-ranks the ts=99 delete"
        );
        assert_eq!(records[0], ("2".to_string(), 20, 100));
    }

    #[test]
    fn test_event_time_default_ordering_delete_applies_against_higher_base() {
        // An `int` 0 is `HoodieRecord.DEFAULT_ORDERING_VALUE`: the delete has no ordering of its
        // own and always applies, as in `BufferedRecordMergerFactory#deltaMergeDeleteRecord`.
        let mut buffer = build_key_based_buffer("EVENT_TIME_ORDERING");

        // Delete block: key "1" @ orderingVal=Int32(0) (the Integer default).
        buffer
            .process_delete_block(&mut make_delete_block_i32(&[("1", Some(0))], "instant2"))
            .unwrap();

        // Base file: key "1" @ ts=1000 (higher than the delete), key "2" untouched.
        let base = create_test_batch(&[("1", 11, 1000), ("2", 22, 1000)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);
        assert_eq!(
            result.num_rows(),
            1,
            "key 1 must be deleted: a default(0)-ordering delete always applies"
        );
        assert_eq!(records[0], ("2".to_string(), 22, 1000));
    }

    /// A `bigint` 0 is a real ordering value: Java's `OrderingValues#isDefault` is true only for
    /// `Integer(0)`.
    #[test]
    fn test_event_time_genuine_bigint_zero_delete_is_stale_row_kept() {
        let mut buffer = build_key_based_buffer("EVENT_TIME_ORDERING");
        // Delete key "1" @ genuine bigint orderingVal=0 (Int64 → Long(0)).
        buffer
            .process_delete_block(&mut make_delete_block(&[("1", Some(0))], "instant2"))
            .unwrap();
        let base = create_test_batch(&[("1", 11, 100), ("2", 22, 100)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);
        assert_eq!(
            result.num_rows(),
            2,
            "a genuine bigint-0 delete (< base ts=100) is stale; the row is kept"
        );
        assert_eq!(records[0], ("1".to_string(), 11, 100));
        assert_eq!(records[1], ("2".to_string(), 22, 100));
    }

    /// The one case where a delete loses: the base ordering value is strictly higher.
    #[test]
    fn test_event_time_stale_nondefault_delete_is_obsolete_base_kept() {
        let mut buffer = build_key_based_buffer("EVENT_TIME_ORDERING");
        // Delete key "1" @ orderingVal=5 (non-default but stale vs base ts=1000).
        buffer
            .process_delete_block(&mut make_delete_block(&[("1", Some(5))], "instant2"))
            .unwrap();
        let base = create_test_batch(&[("1", 11, 1000), ("2", 22, 1000)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);
        assert_eq!(
            result.num_rows(),
            2,
            "stale non-default delete (5 < base 1000) must NOT delete the base row"
        );
        assert_eq!(records[0], ("1".to_string(), 11, 1000));
        assert_eq!(records[1], ("2".to_string(), 22, 1000));
    }

    /// EVENT_TIME, NON-default delete that is NEWER than the base (delete
    /// ordering strictly exceeds base) → the delete applies.
    #[test]
    fn test_event_time_newer_nondefault_delete_applies() {
        let mut buffer = build_key_based_buffer("EVENT_TIME_ORDERING");
        // Delete key "1" @ orderingVal=2000 (newer than base ts=1000).
        buffer
            .process_delete_block(&mut make_delete_block(&[("1", Some(2000))], "instant2"))
            .unwrap();
        let base = create_test_batch(&[("1", 11, 1000), ("2", 22, 1000)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);
        assert_eq!(
            result.num_rows(),
            1,
            "newer non-default delete (2000 > base 1000) must delete the base row"
        );
        assert_eq!(records[0], ("2".to_string(), 22, 1000));
    }

    #[test]
    fn test_event_time_none_ordering_delete_applies() {
        let mut buffer = build_key_based_buffer("EVENT_TIME_ORDERING");
        // Delete key "1" with no orderingVal (None).
        buffer
            .process_delete_block(&mut make_delete_block(&[("1", None)], "instant2"))
            .unwrap();
        let base = create_test_batch(&[("1", 11, 1000), ("2", 22, 1000)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);
        assert_eq!(
            result.num_rows(),
            1,
            "a delete with absent ordering is never stale → must apply"
        );
        assert_eq!(records[0], ("2".to_string(), 22, 1000));
    }

    /// COMMIT_TIME_ORDERING: a delete ALWAYS applies regardless of ordering —
    /// even a stale non-default one that would be obsolete under EVENT_TIME.
    #[test]
    fn test_commit_time_delete_always_applies_regardless_of_ordering() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");
        // orderingVal=5 would be "stale" vs base 1000 under EVENT_TIME, but
        // COMMIT_TIME ignores ordering entirely for deletes.
        buffer
            .process_delete_block(&mut make_delete_block(&[("1", Some(5))], "instant2"))
            .unwrap();
        let base = create_test_batch(&[("1", 11, 1000), ("2", 22, 1000)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);
        assert_eq!(
            result.num_rows(),
            1,
            "COMMIT_TIME delete must apply regardless of ordering value"
        );
        assert_eq!(records[0], ("2".to_string(), 22, 1000));
    }

    // Log records merge into the running map one by one.

    #[test]
    fn test_running_map_single_record_updates_map() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        assert!(buffer.base.records.is_empty(), "Map should start empty");

        let block = create_test_batch(&[("k1", 1, 10)]);
        buffer
            .process_data_block(&mut make_data_block(block, "instant1"))
            .unwrap();

        // Map now has exactly 1 entry
        assert_eq!(buffer.base.records.len(), 1);
        assert!(buffer.base.records.contains_key("k1").unwrap());
        assert_eq!(buffer.base.total_log_records, 1);
    }

    /// Checks the counts only; `test_running_map_across_three_instants` checks the value.
    #[test]
    fn test_running_map_same_key_overwrites_inline() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // First record
        let block1 = create_test_batch(&[("k1", 1, 10)]);
        buffer
            .process_data_block(&mut make_data_block(block1, "i1"))
            .unwrap();
        assert_eq!(buffer.base.records.len(), 1);

        // Second record for same key — overwrites
        let block2 = create_test_batch(&[("k1", 2, 20)]);
        buffer
            .process_data_block(&mut make_data_block(block2, "i2"))
            .unwrap();

        // Still 1 entry (same key), but value updated
        assert_eq!(buffer.base.records.len(), 1);
        assert_eq!(buffer.base.total_log_records, 2);
    }

    #[test]
    fn test_running_map_across_three_instants() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Simulate oldest→newest processing order (as pollLast produces)
        let block_i1 = create_test_batch(&[("K", 1, 10)]); // oldest
        buffer
            .process_data_block(&mut make_data_block(block_i1, "i1"))
            .unwrap();
        assert_eq!(buffer.base.records.len(), 1);

        let block_i2 = create_test_batch(&[("K", 2, 20)]);
        buffer
            .process_data_block(&mut make_data_block(block_i2, "i2"))
            .unwrap();
        assert_eq!(buffer.base.records.len(), 1); // still 1 key

        let block_i3 = create_test_batch(&[("K", 3, 30)]); // newest
        buffer
            .process_data_block(&mut make_data_block(block_i3, "i3"))
            .unwrap();
        assert_eq!(buffer.base.records.len(), 1);

        // total_log_records counts ALL records processed, not just unique keys
        assert_eq!(buffer.base.total_log_records, 3);

        // Verify final map state: newest wins
        buffer.set_base_file_iterator(vec![]);
        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);
        assert_eq!(records[0], ("K".to_string(), 3, 30)); // i3 value
    }

    #[test]
    fn test_running_map_delete_overwrites_data() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Data record first
        let block = create_test_batch(&[("k1", 1, 10)]);
        buffer
            .process_data_block(&mut make_data_block(block, "i1"))
            .unwrap();
        assert!(!buffer.base.records.get("k1").unwrap().unwrap().is_delete());

        // Delete for same key
        let delete = DeleteRecord {
            record_key: "k1".to_string(),
            ordering_value: None,
        };
        buffer.process_next_deleted_record(delete, "k1").unwrap();

        // Map entry is now a delete
        assert!(buffer.base.records.get("k1").unwrap().unwrap().is_delete());
        assert_eq!(buffer.base.total_log_records, 2);

        // When merged with base, k1 should be absent
        let base = create_test_batch(&[("k1", 1, 1)]);
        buffer.set_base_file_iterator(vec![base]);
        let result = Box::new(buffer).merge_and_collect().unwrap();
        assert_eq!(result.num_rows(), 0, "Deleted key should be absent");
    }

    /// Phase A scans the log, B merges the base rows, C drains the log-only records.
    #[test]
    fn test_full_chain_phase_a_b_c() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Phase A: process log blocks oldest→newest
        let block_i1 = create_test_batch(&[("A", 1, 10), ("B", 1, 10)]);
        buffer
            .process_data_block(&mut make_data_block(block_i1, "i1"))
            .unwrap();

        let block_i2 = create_test_batch(&[("A", 2, 20)]);
        buffer
            .process_data_block(&mut make_data_block(block_i2, "i2"))
            .unwrap();

        // Delete B
        let delete_b = DeleteRecord {
            record_key: "B".to_string(),
            ordering_value: None,
        };
        buffer.process_next_deleted_record(delete_b, "B").unwrap();

        // Verify Phase A map state
        assert_eq!(buffer.base.records.len(), 2); // A and B
        assert!(!buffer.base.records.get("A").unwrap().unwrap().is_delete());
        assert!(buffer.base.records.get("B").unwrap().unwrap().is_delete());

        // Phase B + C
        let base = create_test_batch(&[("A", 0, 0), ("B", 0, 0), ("C", 9, 99)]);
        buffer.set_base_file_iterator(vec![base]);

        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        assert_eq!(result.num_rows(), 2, "A=updated, B=deleted, C=base");
        assert_eq!(records[0], ("A".to_string(), 2, 20)); // log wins
        assert_eq!(records[1], ("C".to_string(), 9, 99)); // base passthrough
    }

    // Commit-time ordering: the last block wins, for deletes as well.

    #[test]
    fn test_commit_time_delete_then_reinsert_across_blocks() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Block i1: insert key "k".
        let block1 = create_test_batch(&[("k", 1, 10)]);
        buffer
            .process_data_block(&mut make_data_block(block1, "i1"))
            .unwrap();

        // Delete "k" (processed between blocks, as a delete block at i2).
        let delete = DeleteRecord {
            record_key: "k".to_string(),
            ordering_value: None,
        };
        buffer.process_next_deleted_record(delete, "k").unwrap();
        assert!(
            buffer.base.records.get("k").unwrap().unwrap().is_delete(),
            "after delete the running-map entry must be a delete"
        );

        // Block i3 (latest): reinsert "k" with a new value.
        let block3 = create_test_batch(&[("k", 9, 90)]);
        buffer
            .process_data_block(&mut make_data_block(block3, "i3"))
            .unwrap();
        assert!(
            !buffer.base.records.get("k").unwrap().unwrap().is_delete(),
            "the later data block must overwrite the delete (last block wins)"
        );

        // Base file has the original "k". The reinsert (log) wins over base.
        let base = create_test_batch(&[("k", 0, 0)]);
        buffer.set_base_file_iterator(vec![base]);
        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        assert_eq!(
            result.num_rows(),
            1,
            "key reinserted after delete must survive"
        );
        assert_eq!(records[0], ("k".to_string(), 9, 90));
    }

    #[test]
    fn test_commit_time_delete_of_nonexistent_key() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // One real key in a data block.
        let block = create_test_batch(&[("present", 1, 1)]);
        buffer
            .process_data_block(&mut make_data_block(block, "i1"))
            .unwrap();

        // Delete a key that was never written.
        let delete = DeleteRecord {
            record_key: "ghost".to_string(),
            ordering_value: None,
        };
        buffer.process_next_deleted_record(delete, "ghost").unwrap();

        // The tombstone is recorded but matches no base/log data record.
        assert!(
            buffer
                .base
                .records
                .get("ghost")
                .unwrap()
                .unwrap()
                .is_delete()
        );

        let base = create_test_batch(&[("present", 0, 0)]);
        buffer.set_base_file_iterator(vec![base]);
        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        assert_eq!(
            result.num_rows(),
            1,
            "only the real key survives; the ghost delete emits nothing"
        );
        assert_eq!(records[0], ("present".to_string(), 1, 1));
    }

    /// `test_running_map_delete_overwrites_data` covers the opposite order.
    #[test]
    fn test_commit_time_update_after_delete_across_blocks() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Earlier block: delete "k".
        let delete = DeleteRecord {
            record_key: "k".to_string(),
            ordering_value: None,
        };
        buffer.process_next_deleted_record(delete, "k").unwrap();
        assert!(buffer.base.records.get("k").unwrap().unwrap().is_delete());

        // Later block: update "k" — must overwrite the delete.
        let block = create_test_batch(&[("k", 7, 70)]);
        buffer
            .process_data_block(&mut make_data_block(block, "i2"))
            .unwrap();
        assert!(
            !buffer.base.records.get("k").unwrap().unwrap().is_delete(),
            "later update must overwrite earlier delete"
        );

        buffer.set_base_file_iterator(vec![]);
        let result = Box::new(buffer).merge_and_collect().unwrap();
        let records = extract_records(&result);

        assert_eq!(result.num_rows(), 1);
        assert_eq!(records[0], ("k".to_string(), 7, 70));
    }

    // Streaming output against `merge_and_collect` on the same buffer.

    use crate::file_group::reader_v2::merge_iterator::{
        FileGroupMergeStream, new_stream_stats_handle,
    };

    /// Builds a merge stream. `_batch_size` is ignored: chunks follow the base source's batches.
    fn new_buffered_test(
        mut buffer: KeyBasedFileGroupRecordBuffer,
        merge_schema: SchemaRef,
        output_schema: SchemaRef,
        output_converter: Option<
            Box<dyn crate::file_group::reader_v2::output_converter::OutputConverter>,
        >,
        _batch_size: usize,
    ) -> FileGroupMergeStream {
        let base_source = take_base_source(&mut buffer, &merge_schema);
        FileGroupMergeStream::new_buffered(
            Box::new(buffer),
            base_source,
            merge_schema,
            output_schema,
            output_converter,
            new_stream_stats_handle(),
        )
    }

    /// Moves the base source from the buffer to the stream, which owns it in a read.
    /// Without one, the base file reads as empty.
    fn take_base_source(
        buffer: &mut KeyBasedFileGroupRecordBuffer,
        _schema: &SchemaRef,
    ) -> crate::file_group::reader_v2::merge_iterator::BaseBatchStream {
        use futures::StreamExt;
        match buffer.base.base_file_source.take() {
            Some(reader) => futures::stream::iter(
                reader
                    .map(|b| {
                        b.map_err(|e| {
                            crate::error::CoreError::ReadFileSliceError(format!(
                                "base file source error: {e}"
                            ))
                        })
                    })
                    .collect::<Vec<_>>(),
            )
            .boxed(),
            None => futures::stream::empty().boxed(),
        }
    }

    /// As [`drain_ok`], but keeping each chunk's `Result`.
    fn drain(
        mut merge: crate::file_group::reader_v2::merge_iterator::FileGroupMergeStream,
    ) -> Vec<Result<RecordBatch>> {
        futures::executor::block_on(async {
            let mut out = Vec::new();
            while let Some(chunk) = merge.next_chunk().await {
                out.push(chunk);
            }
            out
        })
    }

    /// Drive a merge to exhaustion from a synchronous test. The base sources
    /// here are in-memory, so a local executor is enough.
    fn drain_ok(
        mut merge: crate::file_group::reader_v2::merge_iterator::FileGroupMergeStream,
    ) -> Vec<RecordBatch> {
        futures::executor::block_on(async {
            let mut out = Vec::new();
            while let Some(chunk) = merge.next_chunk().await {
                out.push(chunk.unwrap());
            }
            out
        })
    }

    /// Counter 3 marks a delete, so key 3 is deleted and keys 1 and 2 survive.
    fn build_commit_time_ordering_fixture() -> (KeyBasedFileGroupRecordBuffer, SchemaRef) {
        let mut buffer =
            build_key_based_buffer_with_delete_marker("COMMIT_TIME_ORDERING", "counter", "3");
        let block1 = create_test_batch(&[("1", 2, 1), ("2", 1, 2), ("2", 1, 0)]);
        buffer
            .process_data_block(&mut make_data_block(block1, "instant1"))
            .unwrap();
        let block2 = create_test_batch(&[("2", 1, 0), ("3", 1, 2), ("3", 3, 1)]);
        buffer
            .process_data_block(&mut make_data_block(block2, "instant2"))
            .unwrap();
        let base = create_test_batch(&[("1", 1, 1), ("2", 1, 1), ("3", 1, 1)]);
        buffer.set_base_file_iterator(vec![base]);
        let schema = create_test_schema();
        (buffer, schema)
    }

    /// The legacy single-batch output for the fixture, sorted by key — the
    /// reference every streaming variant must reproduce exactly.
    fn legacy_records_sorted() -> Vec<(String, i32, i64)> {
        let (buffer, _) = build_commit_time_ordering_fixture();
        let legacy = Box::new(buffer).merge_and_collect().unwrap();
        let mut recs = extract_records(&legacy);
        recs.sort_by(|a, b| a.0.cmp(&b.0));
        recs
    }

    fn collect_stream(
        buffer: KeyBasedFileGroupRecordBuffer,
        schema: SchemaRef,
        batch_size: usize,
    ) -> Vec<RecordBatch> {
        let it = new_buffered_test(buffer, schema.clone(), schema, None, batch_size);
        drain_ok(it)
    }

    /// Streaming with batch_size larger than the merged-row count → one chunk;
    /// full data matches the legacy single-batch output.
    #[test]
    fn stream_single_chunk_matches_legacy() {
        let (buffer, schema) = build_commit_time_ordering_fixture();
        let chunks = collect_stream(buffer, schema.clone(), 4096);
        assert_eq!(chunks.len(), 1, "should fit in one chunk");
        let chunk_refs: Vec<&RecordBatch> = chunks.iter().collect();
        let concat = arrow::compute::concat_batches(&schema, chunk_refs).unwrap();
        let mut recs = extract_records(&concat);
        recs.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(recs, legacy_records_sorted());
    }

    /// `batch_size` 1 has no effect: chunks follow the base source's batches.
    #[test]
    fn stream_one_row_per_chunk_matches_legacy() {
        let (buffer, schema) = build_commit_time_ordering_fixture();
        let legacy = legacy_records_sorted();
        let chunks = collect_stream(buffer, schema.clone(), 1);
        let total_rows: usize = chunks.iter().map(|c| c.num_rows()).sum();
        assert_eq!(
            total_rows,
            legacy.len(),
            "all output rows emitted across chunks"
        );
        let chunk_refs: Vec<&RecordBatch> = chunks.iter().collect();
        let concat = arrow::compute::concat_batches(&schema, chunk_refs).unwrap();
        let mut recs = extract_records(&concat);
        recs.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            recs, legacy,
            "chunk-of-1 output must equal legacy row-for-row"
        );
    }

    /// `batch_size` 2 has no effect: the one base batch becomes one chunk with both rows.
    #[test]
    fn stream_buffered_chunking_row_counts_and_partial_tail() {
        let (buffer, schema) = build_commit_time_ordering_fixture();
        let legacy = legacy_records_sorted();
        let total = legacy.len();
        let chunks = collect_stream(buffer, schema.clone(), 2);

        // Expected chunk shape: ceil(total / 2) chunks; all but the last hold
        // exactly 2 rows; the last holds total % 2 (or 2 if it divides evenly).
        let expected_chunks = total.div_ceil(2);
        assert_eq!(chunks.len(), expected_chunks, "chunk count = ceil(total/2)");
        let summed: usize = chunks.iter().map(|c| c.num_rows()).sum();
        assert_eq!(summed, total, "no rows dropped across chunks");
        for c in &chunks[..chunks.len() - 1] {
            assert_eq!(c.num_rows(), 2, "non-final chunks are full (2 rows)");
        }
        let last = chunks.last().unwrap().num_rows();
        let expected_last = if total.is_multiple_of(2) {
            2
        } else {
            total % 2
        };
        assert_eq!(last, expected_last, "final chunk is the partial remainder");

        let chunk_refs: Vec<&RecordBatch> = chunks.iter().collect();
        let concat = arrow::compute::concat_batches(&schema, chunk_refs).unwrap();
        let mut recs = extract_records(&concat);
        recs.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(recs, legacy);
    }

    #[test]
    fn stream_multi_row_group_base_matches_eager_across_chunk_sizes() {
        let legacy = legacy_records_sorted();

        // Same log and base rows as the fixture, with the base in three batches.
        let build_multi_rg_buffer = || {
            let mut buffer =
                build_key_based_buffer_with_delete_marker("COMMIT_TIME_ORDERING", "counter", "3");
            buffer
                .process_data_block(&mut make_data_block(
                    create_test_batch(&[("1", 2, 1), ("2", 1, 2), ("2", 1, 0)]),
                    "instant1",
                ))
                .unwrap();
            buffer
                .process_data_block(&mut make_data_block(
                    create_test_batch(&[("2", 1, 0), ("3", 1, 2), ("3", 3, 1)]),
                    "instant2",
                ))
                .unwrap();
            let schema = create_test_schema();
            let reader = arrow_array::RecordBatchIterator::new(
                vec![
                    Ok(create_test_batch(&[("1", 1, 1)])),
                    Ok(create_test_batch(&[("2", 1, 1)])),
                    Ok(create_test_batch(&[("3", 1, 1)])),
                ]
                .into_iter(),
                schema,
            );
            buffer.set_base_file_source(Box::new(reader));
            buffer
        };

        for bs in [1usize, 2, 3, 4096] {
            let schema = create_test_schema();
            let chunks = collect_stream(build_multi_rg_buffer(), schema.clone(), bs);
            let total: usize = chunks.iter().map(|c| c.num_rows()).sum();
            assert_eq!(total, legacy.len(), "no rows dropped at batch_size={bs}");
            let chunk_refs: Vec<&RecordBatch> = chunks.iter().collect();
            let concat = arrow::compute::concat_batches(&schema, chunk_refs).unwrap();
            let mut recs = extract_records(&concat);
            recs.sort_by(|a, b| a.0.cmp(&b.0));
            assert_eq!(
                recs, legacy,
                "multi-row-group streamed base must equal eager output at batch_size={bs}"
            );
        }
    }

    /// Empty file group (no base, no log records) → the stream yields no chunks.
    #[test]
    fn stream_empty_file_group_yields_no_chunks() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");
        buffer.set_base_file_iterator(vec![]);
        let schema = create_test_schema();
        let chunks = collect_stream(buffer, schema, 4096);
        assert!(chunks.is_empty(), "empty FG emits zero chunks");
    }

    /// Deletes-only: a delete tombstone with no surviving base/log data record
    /// → no output rows, matching `merge_and_collect`.
    #[test]
    fn stream_deletes_only_yields_no_rows() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");
        let delete = DeleteRecord {
            record_key: "gone".to_string(),
            ordering_value: None,
        };
        buffer.process_next_deleted_record(delete, "gone").unwrap();
        buffer.set_base_file_iterator(vec![]);
        let schema = create_test_schema();

        // Legacy reference.
        let mut legacy_buf = build_key_based_buffer("COMMIT_TIME_ORDERING");
        let del2 = DeleteRecord {
            record_key: "gone".to_string(),
            ordering_value: None,
        };
        legacy_buf
            .process_next_deleted_record(del2, "gone")
            .unwrap();
        legacy_buf.set_base_file_iterator(vec![]);
        let legacy = Box::new(legacy_buf).merge_and_collect().unwrap();
        assert_eq!(legacy.num_rows(), 0, "legacy deletes-only output is empty");

        let chunks = collect_stream(buffer, schema, 4096);
        let rows: usize = chunks.iter().map(|c| c.num_rows()).sum();
        assert_eq!(rows, 0, "deletes-only stream emits no rows");
    }

    /// Checks the merged rows only; the counts in `stats` are not asserted.
    #[test]
    fn stream_snapshots_update_stats_on_exhaustion() {
        let (buffer, schema) = build_commit_time_ordering_fixture();
        let stats = new_stream_stats_handle();
        let mut buffer = buffer;
        let base_source = take_base_source(&mut buffer, &schema);
        let it = FileGroupMergeStream::new_buffered(
            Box::new(buffer),
            base_source,
            schema.clone(),
            schema,
            None,
            stats.clone(),
        );
        let chunks: Vec<RecordBatch> = drain_ok(it);
        assert_eq!(chunks.len(), 1, "should fit in one chunk");
        let records = extract_records(&chunks[0]);
        assert_eq!(chunks[0].num_rows(), 2);
        assert_eq!(records[0], ("1".to_string(), 2, 1));
        assert_eq!(records[1], ("2".to_string(), 1, 0));
    }

    #[test]
    fn stream_matches_legacy_row_content() {
        let (buffer1, schema1) = build_commit_time_ordering_fixture();
        let it = new_buffered_test(
            buffer1,
            schema1.clone(),
            schema1.clone(),
            None,
            1, // batch_size ignored on the new path
        );
        let chunks: Vec<RecordBatch> = drain_ok(it);
        let total_rows: usize = chunks.iter().map(|c| c.num_rows()).sum();
        assert_eq!(total_rows, 2, "two output rows total");

        // Concatenate chunks and verify they equal the legacy result row-for-row.
        let (buffer2, _) = build_commit_time_ordering_fixture();
        let legacy = Box::new(buffer2).merge_and_collect().unwrap();
        let chunk_refs: Vec<&RecordBatch> = chunks.iter().collect();
        let concat = arrow::compute::concat_batches(&schema1, chunk_refs).unwrap();
        assert_eq!(extract_records(&concat), extract_records(&legacy));
    }

    /// The schema is known before the first chunk is produced.
    #[test]
    fn stream_schema_is_constructor_schema() {
        let (buffer, schema) = build_commit_time_ordering_fixture();
        let it = new_buffered_test(buffer, schema.clone(), schema.clone(), None, 1);
        use arrow_array::RecordBatchReader as _;
        assert_eq!(it.schema(), schema);
    }

    /// The log side of `build_commit_time_ordering_fixture`, without a base source.
    fn commit_time_ordering_log_side() -> KeyBasedFileGroupRecordBuffer {
        let mut buffer =
            build_key_based_buffer_with_delete_marker("COMMIT_TIME_ORDERING", "counter", "3");
        buffer
            .process_data_block(&mut make_data_block(
                create_test_batch(&[("1", 2, 1), ("2", 1, 2), ("2", 1, 0)]),
                "instant1",
            ))
            .unwrap();
        buffer
            .process_data_block(&mut make_data_block(
                create_test_batch(&[("2", 1, 0), ("3", 1, 2), ("3", 3, 1)]),
                "instant2",
            ))
            .unwrap();
        buffer
    }

    /// Each merged base batch emits its kept rows first, then the log rows that replace the rest.
    #[test]
    fn batch_boundaries_change_the_merged_row_order() {
        let schema = create_test_schema();
        // Log replaces "b" and "d" only; "a", "c", "e" survive from the base.
        // Counters avoid 3, which this fixture treats as a delete marker.
        let mut whole =
            build_key_based_buffer_with_delete_marker("COMMIT_TIME_ORDERING", "counter", "3");
        let mut split =
            build_key_based_buffer_with_delete_marker("COMMIT_TIME_ORDERING", "counter", "3");
        for buffer in [&mut whole, &mut split] {
            buffer
                .process_data_block(&mut make_data_block(
                    create_test_batch(&[("b", 20, 5), ("d", 40, 5)]),
                    "instant1",
                ))
                .unwrap();
        }

        let all = create_test_batch(&[
            ("a", 10, 1),
            ("b", 11, 1),
            ("c", 12, 1),
            ("d", 13, 1),
            ("e", 14, 1),
        ]);
        let first = create_test_batch(&[("a", 10, 1), ("b", 11, 1), ("c", 12, 1)]);
        let second = create_test_batch(&[("d", 13, 1), ("e", 14, 1)]);

        // In ROW order. `extract_records` sorts by key, which would make this
        // test assert nothing about the very thing it exists to pin.
        let keys_of = |b: &RecordBatch| -> Vec<String> {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("key column");
            (0..b.num_rows())
                .map(|i| col.value(i).to_string())
                .collect()
        };

        let mut whole_rows: Vec<String> = Vec::new();
        if let Some(b) = whole.merge_base_batch(&all, &schema).unwrap() {
            whole_rows.extend(keys_of(&b));
        }
        let mut split_rows: Vec<String> = Vec::new();
        for b in [&first, &second] {
            if let Some(m) = split.merge_base_batch(b, &schema).unwrap() {
                split_rows.extend(keys_of(&m));
            }
        }

        assert_eq!(
            whole_rows,
            vec!["a", "c", "e", "b", "d"],
            "a whole base batch emits the surviving base rows, then the replacements"
        );
        assert_eq!(
            split_rows,
            vec!["a", "c", "b", "e", "d"],
            "a split base interleaves them per batch"
        );

        let mut w = whole_rows.clone();
        let mut sp = split_rows.clone();
        w.sort();
        sp.sort();
        assert_eq!(w, sp, "the same rows either way - only the order differs");
        assert_ne!(
            whole_rows, split_rows,
            "if these ever match, this test has stopped pinning anything"
        );
    }

    /// Includes the log-only drain, where a merge that consumed other log records would show.
    #[test]
    fn merge_base_batch_matches_the_source_owning_pull() {
        let schema = create_test_schema();
        // Two batches, so the merge crosses a batch boundary. Key 4 has no log record.
        let base = vec![
            create_test_batch(&[("1", 1, 1), ("2", 1, 1)]),
            create_test_batch(&[("3", 1, 1), ("4", 7, 7)]),
        ];

        // Route A: the buffer owns the source and pulls each batch itself.
        let mut pulling = commit_time_ordering_log_side();
        pulling.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            base.iter().cloned().map(Ok).collect::<Vec<_>>().into_iter(),
            schema.clone(),
        )));
        let mut pulled: Vec<(String, i32, i64)> = Vec::new();
        while let Some(b) = pulling.next_merged_base_batch(&schema).unwrap() {
            pulled.extend(extract_records(&b));
        }
        while let Some(b) = pulling.drain_log_only_inserts(&schema).unwrap() {
            pulled.extend(extract_records(&b));
        }

        // Route B: the caller owns the batches and hands them over one at a time.
        let mut handed = commit_time_ordering_log_side();
        let mut handed_rows: Vec<(String, i32, i64)> = Vec::new();
        for b in &base {
            if let Some(m) = handed.merge_base_batch(b, &schema).unwrap() {
                handed_rows.extend(extract_records(&m));
            }
        }
        while let Some(b) = handed.drain_log_only_inserts(&schema).unwrap() {
            handed_rows.extend(extract_records(&b));
        }

        assert!(
            pulled.iter().any(|(k, _, _)| k == "4"),
            "the base-only key must reach the output, or this comparison cannot \
             distinguish merging from draining"
        );
        assert_eq!(
            handed_rows, pulled,
            "who pulls the base batch must not change what the merge produces"
        );
    }

    /// `set_base_file_source` with two batches against `set_base_file_iterator` with one.
    #[test]
    fn lazy_base_source_matches_eager_vec() {
        // Eager reference run.
        let (eager_buffer, schema) = build_commit_time_ordering_fixture();
        let eager_result = Box::new(eager_buffer).merge_and_collect().unwrap();
        let eager_records = extract_records(&eager_result);

        let mut lazy_buffer =
            build_key_based_buffer_with_delete_marker("COMMIT_TIME_ORDERING", "counter", "3");
        lazy_buffer
            .process_data_block(&mut make_data_block(
                create_test_batch(&[("1", 2, 1), ("2", 1, 2), ("2", 1, 0)]),
                "instant1",
            ))
            .unwrap();
        lazy_buffer
            .process_data_block(&mut make_data_block(
                create_test_batch(&[("2", 1, 0), ("3", 1, 2), ("3", 3, 1)]),
                "instant2",
            ))
            .unwrap();

        // Split the base file across two RecordBatches → tests the
        // multi-batch source path through next_base_row.
        let base1 = create_test_batch(&[("1", 1, 1), ("2", 1, 1)]);
        let base2 = create_test_batch(&[("3", 1, 1)]);
        let reader = arrow_array::RecordBatchIterator::new(
            vec![Ok(base1), Ok(base2)].into_iter(),
            schema.clone(),
        );
        lazy_buffer.set_base_file_source(Box::new(reader));

        let lazy_result = Box::new(lazy_buffer).merge_and_collect().unwrap();
        let lazy_records = extract_records(&lazy_result);

        assert_eq!(lazy_records, eager_records);
    }

    /// Ending the base scan on the error would silently drop the rest of the base file.
    #[test]
    fn lazy_base_source_error_propagates() {
        let mut buffer =
            build_key_based_buffer_with_delete_marker("COMMIT_TIME_ORDERING", "counter", "3");
        // One log block introducing key "A" and key "Z".
        buffer
            .process_data_block(&mut make_data_block(
                create_test_batch(&[("A", 5, 10), ("Z", 9, 9)]),
                "instant1",
            ))
            .unwrap();
        let schema = create_test_schema();
        // Base: one good batch ("A"), then an error.
        let base_ok = create_test_batch(&[("A", 1, 1)]);
        let reader = arrow_array::RecordBatchIterator::new(
            vec![
                Ok(base_ok),
                Err(arrow_schema::ArrowError::ExternalError(
                    "simulated base read failure".into(),
                )),
            ]
            .into_iter(),
            schema.clone(),
        );
        buffer.set_base_file_source(Box::new(reader));

        // The base source error must surface as an Err, not a silently-truncated
        // partial result that happens to still contain some rows.
        let err = Box::new(buffer)
            .merge_and_collect()
            .expect_err("base source error must propagate, not be swallowed");
        assert!(
            matches!(err, crate::error::CoreError::ReadFileSliceError(_)),
            "base source error propagates as the expected variant (not silently dropped): {err:?}"
        );
    }

    // Merges through `FileGroupMergeStream`, which a merging read uses.

    use crate::file_group::reader_v2::merge_iterator::DEFAULT_BATCH_SIZE;

    /// Drains the stream into its batches and panics on an error.
    fn drain_streaming(iter: FileGroupMergeStream) -> Vec<RecordBatch> {
        drain_ok(iter)
    }

    #[test]
    fn t1_buffered_log_only_drains_map() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Push 5 records via the real process_data_block path so they carry
        // the same metadata/ordering values production records would.
        let log_block = create_test_batch(&[
            ("k1", 1, 1),
            ("k2", 2, 2),
            ("k3", 3, 3),
            ("k4", 4, 4),
            ("k5", 5, 5),
        ]);
        buffer
            .process_data_block(&mut make_data_block(log_block, "i1"))
            .unwrap();
        assert_eq!(buffer.size(), 5, "5 records should be in the buffer");

        // Empty base source (mimics a streaming parquet reader that finds no
        // base file, or a row group that yields zero batches).
        let schema = create_test_schema();
        let empty_reader =
            arrow_array::RecordBatchIterator::new(std::iter::empty(), schema.clone());
        buffer.set_base_file_source(Box::new(empty_reader));

        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

        assert_eq!(
            total_rows, 5,
            "expected all 5 log-only records to emerge as inserts"
        );
    }

    #[test]
    fn t2_buffered_empty_log_streams_base() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");
        assert_eq!(buffer.size(), 0);

        let schema = create_test_schema();
        let b1 = create_test_batch(&[("k1", 1, 1), ("k2", 2, 2)]);
        let b2 = create_test_batch(&[("k3", 3, 3)]);
        let reader =
            arrow_array::RecordBatchIterator::new(vec![Ok(b1), Ok(b2)].into_iter(), schema.clone());
        buffer.set_base_file_source(Box::new(reader));

        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total_rows, 3,
            "expected 3 base rows preserved across the 2-batch source"
        );
    }

    /// T3 — pins the base-vs-log merge correctness for the streaming path.
    /// k1 in both base AND log map → log values must win; k2, k3 base-only.
    #[test]
    fn t3_buffered_base_with_log_overlap() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        let log_block = create_test_batch(&[("k1", 99, 100)]);
        buffer
            .process_data_block(&mut make_data_block(log_block, "i1"))
            .unwrap();
        assert_eq!(buffer.size(), 1);

        let schema = create_test_schema();
        let base = create_test_batch(&[("k1", 1, 1), ("k2", 2, 2), ("k3", 3, 3)]);
        let reader =
            arrow_array::RecordBatchIterator::new(vec![Ok(base)].into_iter(), schema.clone());
        buffer.set_base_file_source(Box::new(reader));

        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3, "k1 (updated) + k2 + k3 base passthrough");

        let concat = arrow::compute::concat_batches(&schema, &batches).unwrap();
        let records = extract_records(&concat);
        assert_eq!(
            records[0],
            ("k1".to_string(), 99, 100),
            "k1 must reflect the log-side update"
        );
        assert_eq!(records[1], ("k2".to_string(), 2, 2));
        assert_eq!(records[2], ("k3".to_string(), 3, 3));
    }

    /// A one-row log record that carries only the record key and `counter`.
    fn partial_counter_record(key: &str, counter: i32) -> BufferedRecord {
        let narrow_schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("counter", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            narrow_schema,
            vec![
                Arc::new(StringArray::from(vec![key])) as _,
                Arc::new(Int32Array::from(vec![counter])) as _,
            ],
        )
        .unwrap();
        BufferedRecord::new_data(key.to_string(), batch, None)
    }

    #[test]
    fn test_partial_update_base_vs_log_overlay() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");
        buffer
            .process_next_data_record(partial_counter_record("k1", 99), "k1")
            .unwrap();

        let schema = create_test_schema();
        let base = create_test_batch(&[("k1", 1, 1), ("k2", 2, 2)]);
        let reader =
            arrow_array::RecordBatchIterator::new(vec![Ok(base)].into_iter(), schema.clone());
        buffer.set_base_file_source(Box::new(reader));

        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let concat = arrow::compute::concat_batches(&schema, &drain_streaming(iter)).unwrap();
        let records = extract_records(&concat);
        assert_eq!(records.len(), 2);
        assert_eq!(
            records[0],
            ("k1".to_string(), 99, 1),
            "counter overlaid from partial log; ts kept from base"
        );
        assert_eq!(records[1], ("k2".to_string(), 2, 2), "untouched base row");
    }

    /// A one-row list column whose child field is named `child` (Avro `item`, Parquet `element`).
    fn list_i32_col(child: &str, vals: &[i32]) -> ArrayRef {
        use arrow_array::{Int32Array, ListArray};
        use arrow_buffer::OffsetBuffer;
        Arc::new(ListArray::new(
            Arc::new(Field::new(child, DataType::Int32, true)),
            OffsetBuffer::new(vec![0, vals.len() as i32].into()),
            Arc::new(Int32Array::from(vals.to_vec())),
            None,
        ))
    }

    fn list_i32_type(child: &str) -> DataType {
        DataType::List(Arc::new(Field::new(child, DataType::Int32, true)))
    }

    /// The prior row's `tags` differs from the target only in the name of the list's child field.
    #[test]
    fn test_overlay_keeps_prior_column_with_reconcilable_nested_name() {
        use arrow_array::{Int32Array, ListArray};
        let target: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("tags", list_i32_type("element"), true),
        ]));
        // Partial carries only `key`; `tags` must come from the prior row.
        let partial = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["k"]))],
        )
        .unwrap();
        let prior = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("tags", list_i32_type("item"), true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["k"])),
                list_i32_col("item", &[7, 8]),
            ],
        )
        .unwrap();
        let out = overlay_partial_over_prior(&partial, &prior, &target).unwrap();
        assert_eq!(
            out.schema(),
            target,
            "output uses the target (element) child name"
        );
        let tags = out.column(1).as_any().downcast_ref::<ListArray>().unwrap();
        assert!(
            !tags.is_null(0),
            "reconcilable-nested base column KEPT, not nulled"
        );
        let inner = tags.value(0);
        let inner = inner.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(
            inner.values().to_vec(),
            vec![7, 8],
            "base list values preserved through name reconcile"
        );
    }

    /// The partial record's `tags` differs from the target only in the name of the list's child.
    #[test]
    fn test_overlay_reconciles_partial_column_nested_name() {
        use arrow_array::{Int32Array, ListArray};
        let target: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("tags", list_i32_type("element"), true),
        ]));
        let partial = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("key", DataType::Utf8, false),
                Field::new("tags", list_i32_type("item"), true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["k"])),
                list_i32_col("item", &[9]),
            ],
        )
        .unwrap();
        let prior = RecordBatch::try_new(
            target.clone(),
            vec![
                Arc::new(StringArray::from(vec!["k"])),
                list_i32_col("element", &[1]),
            ],
        )
        .unwrap();
        let out = overlay_partial_over_prior(&partial, &prior, &target).unwrap();
        let tags = out.column(1).as_any().downcast_ref::<ListArray>().unwrap();
        let inner = tags.value(0);
        let inner = inner.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(
            inner.values().to_vec(),
            vec![9],
            "partial list overlaid (name-reconciled), not errored"
        );
    }

    /// `b` is nullable, so a partial record that omits it can be filled with null.
    fn nb_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, true),
        ]))
    }

    /// A COMMIT_TIME buffer over [`nb_schema`].
    fn build_partial_buffer() -> KeyBasedFileGroupRecordBuffer {
        build_partial_buffer_with(&[])
    }

    /// [`build_partial_buffer`] with extra reader config entries.
    fn build_partial_buffer_with(reader_config: &[(&str, &str)]) -> KeyBasedFileGroupRecordBuffer {
        let merge_mode = "COMMIT_TIME_ORDERING";
        let mut ctx = ReaderContext::empty();
        for (k, v) in reader_config {
            ctx.hoodie_reader_config
                .insert((*k).to_string(), (*v).to_string());
        }
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "a".to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(nb_schema())
            .with_data_schema(nb_schema());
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
        KeyBasedFileGroupRecordBuffer::new(Arc::new(ctx), merge_mode.to_string(), false).unwrap()
    }

    /// A partial record carrying `_hoodie_record_key` + exactly one of `a`/`b`.
    fn nb_partial(key: &str, field: &str, val: i32) -> BufferedRecord {
        let s = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new(field, DataType::Int32, field == "b"),
        ]));
        let batch = RecordBatch::try_new(
            s,
            vec![
                Arc::new(StringArray::from(vec![key])) as _,
                Arc::new(Int32Array::from(vec![val])) as _,
            ],
        )
        .unwrap();
        BufferedRecord::new_data(key.to_string(), batch, None)
    }

    fn nb_row(c: &RecordBatch, col: usize) -> (Option<i32>, Option<i32>) {
        let a = c.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        let b = c.column(2).as_any().downcast_ref::<Int32Array>().unwrap();
        let av = if a.is_null(col) {
            None
        } else {
            Some(a.value(col))
        };
        let bv = if b.is_null(col) {
            None
        } else {
            Some(b.value(col))
        };
        (av, bv)
    }

    #[test]
    fn test_partial_update_log_only_insert_null_fills() {
        let mut buffer = build_partial_buffer();
        buffer
            .process_next_data_record(nb_partial("k9", "a", 42), "k9")
            .unwrap();
        let schema = nb_schema();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            std::iter::empty(),
            schema.clone(),
        )));
        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let concat = arrow::compute::concat_batches(&schema, &drain_streaming(iter)).unwrap();
        assert_eq!(concat.num_rows(), 1);
        assert_eq!(
            nb_row(&concat, 0),
            (Some(42), None),
            "a kept; omitted b null-filled"
        );
    }

    #[test]
    fn test_partial_update_log_vs_log_union() {
        let mut buffer = build_partial_buffer();
        buffer
            .process_next_data_record(nb_partial("k1", "a", 1), "k1")
            .unwrap();
        buffer
            .process_next_data_record(nb_partial("k1", "b", 5), "k1")
            .unwrap();
        let schema = nb_schema();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            std::iter::empty(),
            schema.clone(),
        )));
        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let concat = arrow::compute::concat_batches(&schema, &drain_streaming(iter)).unwrap();
        assert_eq!(concat.num_rows(), 1);
        assert_eq!(
            nb_row(&concat, 0),
            (Some(1), Some(5)),
            "a from update1, b from update2 (union of two disjoint partials)"
        );
    }

    // ── EVENT_TIME partial-update (ordering decides the winner, then overlay) ──

    /// Schema with an ordering column `ts` and a NULLABLE `note` a partial may omit.
    fn pu_event_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("a", DataType::Int32, false),
            Field::new("note", DataType::Utf8, true),
        ]))
    }

    fn build_pu_event_buffer() -> KeyBasedFileGroupRecordBuffer {
        build_pu_buffer("EVENT_TIME_ORDERING")
    }

    fn build_pu_buffer(merge_mode: &str) -> KeyBasedFileGroupRecordBuffer {
        build_pu_buffer_requesting(merge_mode, None)
    }

    /// [`build_pu_buffer`] for a read that requests `requested` columns.
    fn build_pu_buffer_requesting(
        merge_mode: &str,
        requested: Option<SchemaRef>,
    ) -> KeyBasedFileGroupRecordBuffer {
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "ts".to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(pu_event_schema())
            .with_data_schema(pu_event_schema());
        if let Some(requested) = requested {
            handler = handler.with_requested_schema(requested);
        }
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
        KeyBasedFileGroupRecordBuffer::new(Arc::new(ctx), merge_mode.to_string(), false).unwrap()
    }

    /// A partial record carrying `_hoodie_record_key` + `ts` + `a` (omits `note`),
    /// with ordering value = `ts`.
    fn pu_event_partial(key: &str, ts: i64, a: i32) -> BufferedRecord {
        let s = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("a", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            s,
            vec![
                Arc::new(StringArray::from(vec![key])) as _,
                Arc::new(Int64Array::from(vec![ts])) as _,
                Arc::new(Int32Array::from(vec![a])) as _,
            ],
        )
        .unwrap();
        BufferedRecord::new_data(key.to_string(), batch, Some(OrderingValue::Long(ts)))
    }

    /// A partial record that carries `ts` and `note` and omits `a`, with ordering value = `ts`.
    fn pu_event_partial_note(key: &str, ts: i64, note: &str) -> BufferedRecord {
        let s = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("note", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            s,
            vec![
                Arc::new(StringArray::from(vec![key])) as _,
                Arc::new(Int64Array::from(vec![ts])) as _,
                Arc::new(StringArray::from(vec![Some(note)])) as _,
            ],
        )
        .unwrap();
        BufferedRecord::new_data(key.to_string(), batch, Some(OrderingValue::Long(ts)))
    }

    fn pu_event_base() -> RecordBatch {
        RecordBatch::try_new(
            pu_event_schema(),
            vec![
                Arc::new(StringArray::from(vec!["k1"])) as _,
                Arc::new(Int64Array::from(vec![5i64])) as _,
                Arc::new(Int32Array::from(vec![10])) as _,
                Arc::new(StringArray::from(vec![Some("keep")])) as _,
            ],
        )
        .unwrap()
    }

    fn pu_event_drain(buffer: KeyBasedFileGroupRecordBuffer) -> (i64, i32, Option<String>) {
        let schema = pu_event_schema();
        let mut buffer = buffer;
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            vec![Ok(pu_event_base())].into_iter(),
            schema.clone(),
        )));
        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let c = arrow::compute::concat_batches(&schema, &drain_streaming(iter)).unwrap();
        assert_eq!(c.num_rows(), 1);
        let ts = c
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        let a = c
            .column(2)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0);
        let note_col = c.column(3).as_any().downcast_ref::<StringArray>().unwrap();
        let note = if note_col.is_null(0) {
            None
        } else {
            Some(note_col.value(0).to_string())
        };
        (ts, a, note)
    }

    /// EVENT_TIME: a NEWER partial update (ts=9 > base ts=5) wins the ordering and
    /// overlays — `a` updated, omitted `note` kept from base.
    #[test]
    fn test_partial_update_event_time_newer_wins_and_overlays() {
        let mut buffer = build_pu_event_buffer();
        buffer
            .process_next_data_record(pu_event_partial("k1", 9, 99), "k1")
            .unwrap();
        assert_eq!(
            pu_event_drain(buffer),
            (9, 99, Some("keep".to_string())),
            "newer partial wins; a overlaid, note kept from base"
        );
    }

    /// EVENT_TIME: a STALE partial update (ts=2 < base ts=5) loses the ordering, so
    /// the base row is kept unchanged and the partial is NOT overlaid.
    #[test]
    fn test_partial_update_event_time_stale_loses_no_overlay() {
        let mut buffer = build_pu_event_buffer();
        buffer
            .process_next_data_record(pu_event_partial("k1", 2, 99), "k1")
            .unwrap();
        assert_eq!(
            pu_event_drain(buffer),
            (5, 10, Some("keep".to_string())),
            "stale partial loses; base row kept intact"
        );
    }

    /// The higher ordering value arrives first; the second record loses and still fills `note`.
    #[test]
    fn test_partial_update_event_time_out_of_order_folds_loser_columns() {
        let mut buffer = build_pu_event_buffer();
        buffer
            .process_next_data_record(pu_event_partial("k1", 9, 99), "k1")
            .unwrap();
        buffer
            .process_next_data_record(pu_event_partial_note("k1", 2, "late"), "k1")
            .unwrap();
        assert_eq!(
            pu_event_drain(buffer),
            (9, 99, Some("late".to_string())),
            "winner keeps a=99 at ts=9; the losing partial still contributes note"
        );
    }

    /// The losing record's `note` folds in whether or not the read requests `a`.
    #[test]
    fn test_projection_does_not_change_whether_log_records_fold() {
        let note_of = |requested: Option<SchemaRef>| {
            let mut buffer = build_pu_buffer_requesting("EVENT_TIME_ORDERING", requested);
            buffer
                .process_next_data_record(pu_event_partial("k1", 9, 99), "k1")
                .unwrap();
            buffer
                .process_next_data_record(pu_event_partial_note("k1", 2, "late"), "k1")
                .unwrap();
            let merge_schema = buffer.base.reader_schema.clone().unwrap();
            let base = pu_event_base();
            let columns = merge_schema
                .fields()
                .iter()
                .map(|f| {
                    base.column(base.schema().index_of(f.name()).unwrap())
                        .clone()
                })
                .collect();
            let base = RecordBatch::try_new(merge_schema.clone(), columns).unwrap();
            buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
                vec![Ok(base)].into_iter(),
                merge_schema.clone(),
            )));
            let iter = new_buffered_test(
                buffer,
                merge_schema.clone(),
                merge_schema.clone(),
                None,
                DEFAULT_BATCH_SIZE,
            );
            let c = arrow::compute::concat_batches(&merge_schema, &drain_streaming(iter)).unwrap();
            c.column(c.schema().index_of("note").unwrap())
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0)
                .to_string()
        };
        assert_eq!(note_of(None), "late");
        let projected = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("note", DataType::Utf8, true),
        ]));
        assert_eq!(note_of(Some(projected)), "late");
    }

    /// The records lack `region`, which the read leaves out. If that made them partial, they would
    /// skip the IGNORE_DEFAULTS fill and keep the winner's null `payload`.
    #[test]
    fn test_json_path_full_records_under_a_projection_are_not_partial() {
        let data_json = r#"{"type":"record","name":"rec","fields":[
            {"name":"_hoodie_record_key","type":"string"},
            {"name":"payload","type":["null","string"],"default":null},
            {"name":"ts","type":"long"},
            {"name":"region","type":["null","string"],"default":null}]}"#;
        let requested_json = r#"{"type":"record","name":"rec","fields":[
            {"name":"_hoodie_record_key","type":"string"},
            {"name":"payload","type":["null","string"],"default":null},
            {"name":"ts","type":"long"}]}"#;
        let to_arrow = |json: &str| {
            Arc::new(crate::schema::resolver::avro_json_to_arrow_schema(json).unwrap())
        };
        let merge_mode = "EVENT_TIME_ORDERING";
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "ts".to_string(),
        );
        ctx.table_config.insert(
            PARTIAL_UPDATE_MODE.to_string(),
            PARTIAL_UPDATE_MODE_IGNORE_DEFAULTS.to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(to_arrow(data_json))
            .with_data_schema(to_arrow(data_json))
            .with_requested_schema(to_arrow(requested_json))
            .with_data_schema_json(data_json.to_string())
            .with_requested_schema_json(requested_json.to_string());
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
        assert!(handler.reader_schema_json.is_some());
        ctx.schema_handler = handler;
        let mut buffer =
            KeyBasedFileGroupRecordBuffer::new(Arc::new(ctx), merge_mode.to_string(), false)
                .unwrap();
        let schema = buffer.base.reader_schema.clone().unwrap();
        let row = |payload: Option<&str>, ts: i64| {
            let columns = schema
                .fields()
                .iter()
                .map(|f| -> ArrayRef {
                    match f.name().as_str() {
                        "_hoodie_record_key" => Arc::new(StringArray::from(vec!["1"])),
                        "payload" => Arc::new(StringArray::from(vec![payload])),
                        "ts" => Arc::new(Int64Array::from(vec![ts])),
                        other => panic!("unexpected required column {other}"),
                    }
                })
                .collect();
            let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
            BufferedRecord::new_data("1".to_string(), batch, Some(OrderingValue::Long(ts)))
        };
        buffer
            .process_next_data_record(row(Some("full-value"), 1), "1")
            .unwrap();
        buffer.process_next_data_record(row(None, 2), "1").unwrap();
        buffer.set_base_file_iterator(vec![]);

        let out = Box::new(buffer).merge_and_collect().unwrap();
        let payloads = out
            .column(out.schema().index_of("payload").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(payloads.value(0), "full-value");
    }

    /// If the folded record carried the loser's ts=2, the third update would win.
    #[test]
    fn test_partial_update_event_time_fold_keeps_winner_ordering() {
        let mut buffer = build_pu_event_buffer();
        buffer
            .process_next_data_record(pu_event_partial("k1", 9, 99), "k1")
            .unwrap();
        buffer
            .process_next_data_record(pu_event_partial_note("k1", 2, "late"), "k1")
            .unwrap();
        buffer
            .process_next_data_record(pu_event_partial("k1", 5, 55), "k1")
            .unwrap();
        assert_eq!(
            pu_event_drain(buffer),
            (9, 99, Some("late".to_string())),
            "ts=5 loses to the union's winner ordering of 9"
        );
    }

    /// Both records carry `a`; with disjoint columns the overlay direction would not show.
    #[test]
    fn test_partial_update_event_time_newer_wins_overlapping_column() {
        let mut buffer = build_pu_event_buffer();
        buffer
            .process_next_data_record(pu_event_partial("k1", 2, 11), "k1")
            .unwrap();
        buffer
            .process_next_data_record(pu_event_partial("k1", 9, 99), "k1")
            .unwrap();
        assert_eq!(
            pu_event_drain(buffer),
            (9, 99, Some("keep".to_string())),
            "both partials carry `a`; the ts=9 winner's value must survive, not the ts=2 loser's"
        );
    }

    /// `test_partial_update_event_time_fold_keeps_winner_ordering`, with the later record winning.
    #[test]
    fn test_partial_update_event_time_newer_wins_fold_keeps_winner_ordering() {
        let mut buffer = build_pu_event_buffer();
        buffer
            .process_next_data_record(pu_event_partial("k1", 2, 11), "k1")
            .unwrap();
        buffer
            .process_next_data_record(pu_event_partial("k1", 9, 99), "k1")
            .unwrap();
        buffer
            .process_next_data_record(pu_event_partial("k1", 5, 55), "k1")
            .unwrap();
        assert_eq!(
            pu_event_drain(buffer),
            (9, 99, Some("keep".to_string())),
            "ts=5 loses to a union whose winner sat at ts=9, not to the ts=2 loser it folded"
        );
    }

    /// Comparing the ordering values would pick the first record.
    #[test]
    fn test_partial_update_commit_time_later_write_wins_a_lower_ordering_value() {
        let mut buffer = build_pu_buffer("COMMIT_TIME_ORDERING");
        buffer
            .process_next_data_record(pu_event_partial("k1", 9, 99), "k1")
            .unwrap();
        buffer
            .process_next_data_record(pu_event_partial("k1", 2, 11), "k1")
            .unwrap();
        assert_eq!(
            pu_event_drain(buffer),
            (2, 11, Some("keep".to_string())),
            "last writer wins on a commit-time table, whichever way the ordering value moved"
        );
    }

    /// A partial column whose type disagrees with the table schema is a LOUD error
    /// (not a silent null) — a present value must never be dropped.
    #[test]
    fn test_partial_update_type_mismatch_is_loud() {
        let target = nb_schema(); // a: Int32
        // Partial carries `a` as Int64 — wrong type for the table's Int32 `a`.
        let bad = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("_hoodie_record_key", DataType::Utf8, false),
                Field::new("a", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["k1"])) as _,
                Arc::new(Int64Array::from(vec![1i64])) as _,
            ],
        )
        .unwrap();
        let prior = RecordBatch::try_new(
            target.clone(),
            vec![
                Arc::new(StringArray::from(vec!["k1"])) as _,
                Arc::new(Int32Array::from(vec![10])) as _,
                Arc::new(Int32Array::from(vec![20])) as _,
            ],
        )
        .unwrap();
        let err = overlay_partial_over_prior(&bad, &prior, &target).unwrap_err();
        assert!(
            matches!(err, crate::error::CoreError::Unsupported(_)),
            "type-mismatched partial column must error loudly, got: {err:?}"
        );
        assert!(
            pad_partial_to_target(&bad, &target).is_err(),
            "pad must also reject it"
        );
    }

    /// The meta columns give the record more fields than the target, so a count would miss this.
    #[test]
    fn test_schema_is_partial_detects_missing_field_despite_extra_meta_columns() {
        // Target (projected reader) schema: 3 data columns, key meta pruned out.
        let target = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("ts", DataType::Int32, true),
        ]);
        // Partial record: only the updated `ts`, plus meta columns the block
        // carries — 4 fields (MORE than the target's 3), yet missing `id`/`name`.
        let partial = Schema::new(vec![
            Field::new("_hoodie_commit_time", DataType::Utf8, true),
            Field::new("_hoodie_record_key", DataType::Utf8, true),
            Field::new("_hoodie_partition_path", DataType::Utf8, true),
            Field::new("ts", DataType::Int32, true),
        ]);
        assert!(
            schema_is_partial(&partial, &target),
            "a record missing target columns (id, name) is partial even though its \
             field count is >= the target's (extra meta columns)"
        );
    }

    /// A full `nb_schema` base batch from `(key, a, b)` rows (`b` nullable).
    fn nb_base(rows: &[(&str, i32, Option<i32>)]) -> RecordBatch {
        RecordBatch::try_new(
            nb_schema(),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )) as _,
                Arc::new(Int32Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )) as _,
                Arc::new(Int32Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )) as _,
            ],
        )
        .unwrap()
    }

    /// A narrow `(_hoodie_record_key, a)` partial batch (omits `b`).
    fn nb_narrow_batch(key: &str, a: i32) -> RecordBatch {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("_hoodie_record_key", DataType::Utf8, false),
                Field::new("a", DataType::Int32, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec![key])) as _,
                Arc::new(Int32Array::from(vec![a])) as _,
            ],
        )
        .unwrap()
    }

    /// `(key, a, b)` rows of an `nb_schema` batch, sorted by key.
    fn nb_rows(c: &RecordBatch) -> Vec<(String, Option<i32>, Option<i32>)> {
        let keys = c.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let a = c.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        let b = c.column(2).as_any().downcast_ref::<Int32Array>().unwrap();
        let mut out: Vec<_> = (0..c.num_rows())
            .map(|i| {
                let av = if a.is_null(i) { None } else { Some(a.value(i)) };
                let bv = if b.is_null(i) { None } else { Some(b.value(i)) };
                (keys.value(i).to_string(), av, bv)
            })
            .collect();
        out.sort();
        out
    }

    /// Goes through `process_data_block`, not a hand-built `BufferedRecord`.
    #[test]
    fn test_partial_update_end_to_end_via_process_data_block() {
        let mut buffer = build_partial_buffer();
        buffer
            .process_data_block(&mut make_data_block(nb_narrow_batch("k1", 99), "i1"))
            .unwrap();
        let schema = nb_schema();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            vec![Ok(nb_base(&[("k1", 1, Some(2)), ("k2", 3, Some(4))]))].into_iter(),
            schema.clone(),
        )));
        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let c = arrow::compute::concat_batches(&schema, &drain_streaming(iter)).unwrap();
        assert_eq!(
            nb_rows(&c),
            vec![
                ("k1".to_string(), Some(99), Some(2)),
                ("k2".to_string(), Some(3), Some(4)),
            ],
            "k1: a overlaid from partial log block, b kept from base; k2 passthrough"
        );
    }

    /// Also with a spilled map, where each reloaded record carries a schema of its own.
    #[test]
    fn test_partial_and_full_records_win_rows_of_one_base_batch() {
        let mut configs: Vec<&[(&str, &str)]> = vec![&[]];
        if cfg!(feature = "spill-rocksdb") {
            configs.push(&[("hoodie.memory.merge.max.size", "1024")]);
        }
        for reader_config in configs {
            let mut buffer = build_partial_buffer_with(reader_config);
            for (batch, instant) in [
                (nb_base(&[("k1", 77, Some(88))]), "i1"),
                (nb_narrow_batch("k2", 99), "i2"),
                (nb_base(&[("k3", 66, Some(67))]), "i3"),
                (nb_narrow_batch("k4", 55), "i4"),
            ] {
                buffer
                    .process_data_block(&mut make_data_block(batch, instant))
                    .unwrap();
            }
            assert_eq!(buffer.merge_map_spilled(), !reader_config.is_empty());
            let schema = nb_schema();
            buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
                vec![Ok(nb_base(&[
                    ("k1", 1, Some(2)),
                    ("k2", 3, Some(4)),
                    ("k3", 5, Some(6)),
                    ("k4", 7, Some(8)),
                ]))]
                .into_iter(),
                schema.clone(),
            )));
            let iter = new_buffered_test(
                buffer,
                schema.clone(),
                schema.clone(),
                None,
                DEFAULT_BATCH_SIZE,
            );
            let c = arrow::compute::concat_batches(&schema, &drain_streaming(iter)).unwrap();
            assert_eq!(
                nb_rows(&c),
                vec![
                    ("k1".to_string(), Some(77), Some(88)),
                    ("k2".to_string(), Some(99), Some(4)),
                    ("k3".to_string(), Some(66), Some(67)),
                    ("k4".to_string(), Some(55), Some(8)),
                ],
                "reader config {reader_config:?}"
            );
        }
    }

    #[test]
    fn test_partial_update_then_delete_drops_key() {
        let mut buffer = build_partial_buffer();
        buffer
            .process_data_block(&mut make_data_block(nb_narrow_batch("k1", 99), "i1"))
            .unwrap();
        buffer
            .process_delete_block(&mut make_delete_block(&[("k1", None)], "i2"))
            .unwrap();
        let schema = nb_schema();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            vec![Ok(nb_base(&[("k1", 1, Some(2)), ("k2", 3, Some(4))]))].into_iter(),
            schema.clone(),
        )));
        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let c = arrow::compute::concat_batches(&schema, &drain_streaming(iter)).unwrap();
        assert_eq!(
            nb_rows(&c),
            vec![("k2".to_string(), Some(3), Some(4))],
            "k1 deleted despite the prior partial update; k2 survives"
        );
    }

    #[test]
    fn t4_buffered_chunks_at_batch_boundary() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        let n = DEFAULT_BATCH_SIZE + 1;
        let owned_keys: Vec<String> = (0..n).map(|i| format!("k{i:05}")).collect();
        let recs: Vec<(&str, i32, i64)> = owned_keys
            .iter()
            .enumerate()
            .map(|(i, k)| (k.as_str(), i as i32, i as i64))
            .collect();
        let log_block = create_test_batch(&recs);
        buffer
            .process_data_block(&mut make_data_block(log_block, "i1"))
            .unwrap();
        assert_eq!(buffer.size(), n);

        let schema = create_test_schema();
        let empty_reader =
            arrow_array::RecordBatchIterator::new(std::iter::empty(), schema.clone());
        buffer.set_base_file_source(Box::new(empty_reader));

        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, n, "no records lost in the drain phase");

        // The drain is chunked so that a spilled map is not loaded back in one piece.
        assert_eq!(
            batches.len(),
            2,
            "log-only drain emits bounded DEFAULT_BATCH_SIZE chunks, not one giant batch"
        );
        assert_eq!(batches[0].num_rows(), DEFAULT_BATCH_SIZE);
        assert_eq!(batches[1].num_rows(), 1);
        assert!(
            batches.iter().all(|b| b.num_rows() <= DEFAULT_BATCH_SIZE),
            "no drain chunk exceeds DEFAULT_BATCH_SIZE"
        );

        // A row count alone would miss one row dropped and another duplicated.
        let concat = arrow::compute::concat_batches(&schema, batches.iter()).unwrap();
        let got = extract_records(&concat); // already sorted by key
        let expected: Vec<(String, i32, i64)> = (0..n)
            .map(|i| (format!("k{i:05}"), i as i32, i as i64))
            .collect();
        assert_eq!(
            got, expected,
            "chunked drain preserves every row's exact payload, no dup/drop/corruption"
        );
    }

    // Output projection and a schema mismatch through the stream.

    use crate::file_group::reader_v2::output_converter::ProjectionConverter;

    #[test]
    fn t5_buffered_with_projection_output_converter() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        let log_block = create_test_batch(&[("k1", 99, 100)]);
        buffer
            .process_data_block(&mut make_data_block(log_block, "i1"))
            .unwrap();

        let merge_schema = create_test_schema();
        let base = create_test_batch(&[("k1", 1, 1), ("k2", 2, 2), ("k3", 3, 3)]);
        let reader =
            arrow_array::RecordBatchIterator::new(vec![Ok(base)].into_iter(), merge_schema.clone());
        buffer.set_base_file_source(Box::new(reader));

        // Drops `ts`, as a read's projection to the requested columns does.
        let target_schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("counter", DataType::Int32, false),
        ]));
        let converter = Box::new(ProjectionConverter::new(&target_schema));

        let iter = new_buffered_test(
            buffer,
            merge_schema.clone(),
            target_schema.clone(),
            Some(converter),
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total_rows, 3,
            "projection must not drop rows — expected k1+k2+k3"
        );

        // Each chunk now has the projected (2-column) schema.
        for b in &batches {
            assert_eq!(
                b.num_columns(),
                2,
                "every chunk must have the projected schema"
            );
            assert_eq!(b.schema().field(0).name(), "_hoodie_record_key");
            assert_eq!(b.schema().field(1).name(), "counter");
        }
    }

    /// The drain pads a nullable column that the records lack with null.
    #[test]
    fn t6_buffered_merge_schema_extra_column_fails_loudly() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        let log_block = create_test_batch(&[("k1", 1, 1), ("k2", 2, 2)]);
        buffer
            .process_data_block(&mut make_data_block(log_block, "i1"))
            .unwrap();
        assert_eq!(buffer.size(), 2);

        // merge_schema has 4 columns, but the records carry only 3.
        let bogus_schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("counter", DataType::Int32, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("col_that_does_not_exist", DataType::Utf8, true),
        ]));

        let schema_for_empty_source = create_test_schema();
        let empty_reader =
            arrow_array::RecordBatchIterator::new(std::iter::empty(), schema_for_empty_source);
        buffer.set_base_file_source(Box::new(empty_reader));

        let iter = new_buffered_test(
            buffer,
            bogus_schema.clone(),
            bogus_schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );

        // Rows, an error or a panic are accepted; an empty stream without an error is not.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drain(iter)));

        match result {
            Ok(chunks) => {
                let any_err = chunks.iter().any(|r| r.is_err());
                let total_rows: usize = chunks
                    .iter()
                    .filter_map(|r| r.as_ref().ok())
                    .map(|b| b.num_rows())
                    .sum();
                assert!(
                    any_err || total_rows > 0,
                    "schema mismatch produced 0 rows and 0 errors — this IS the silent-loss pattern"
                );
            }
            Err(_) => {
                // Panic propagated up. Production would see this as an
                // executor crash, not 0 rows. So this is NOT the q99 bug.
            }
        }
    }

    // A read of a subset of the columns: log batches still carry the full writer schema.

    fn build_wide_schema_buffer() -> KeyBasedFileGroupRecordBuffer {
        // Mimics a real Hudi table with hudi meta cols + 4 data cols.
        let wide_schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("_hoodie_commit_time", DataType::Utf8, true),
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("_hoodie_partition_path", DataType::Utf8, true),
            Field::new("a_id", DataType::Int32, false),
            Field::new("b_count", DataType::Int32, false),
            Field::new("c_label", DataType::Utf8, true),
            Field::new("d_ts", DataType::Int64, false),
        ]));
        // The requested schema is a strict subset of the table's.
        let requested_schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("a_id", DataType::Int32, false),
            Field::new("b_count", DataType::Int32, false),
        ]));
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "d_ts".to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(wide_schema.clone())
            .with_data_schema(wide_schema.clone())
            .with_requested_schema(requested_schema.clone());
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
        let ctx = Arc::new(ctx);
        KeyBasedFileGroupRecordBuffer::new(ctx, "COMMIT_TIME_ORDERING".to_string(), false).unwrap()
    }

    fn make_wide_log_batch(rows: &[(&str, i32, i32, &str, i64)]) -> RecordBatch {
        // 7-col batch matching the wide writer schema.
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_commit_time", DataType::Utf8, true),
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("_hoodie_partition_path", DataType::Utf8, true),
            Field::new("a_id", DataType::Int32, false),
            Field::new("b_count", DataType::Int32, false),
            Field::new("c_label", DataType::Utf8, true),
            Field::new("d_ts", DataType::Int64, false),
        ]));
        let commits: Vec<&str> = rows.iter().map(|_| "instant_log").collect();
        let keys: Vec<&str> = rows.iter().map(|r| r.0).collect();
        let parts: Vec<&str> = rows.iter().map(|_| "p=1").collect();
        let a_ids: Vec<i32> = rows.iter().map(|r| r.1).collect();
        let b_counts: Vec<i32> = rows.iter().map(|r| r.2).collect();
        let c_labels: Vec<&str> = rows.iter().map(|r| r.3).collect();
        let d_tss: Vec<i64> = rows.iter().map(|r| r.4).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(commits)),
                Arc::new(StringArray::from(keys)),
                Arc::new(StringArray::from(parts)),
                Arc::new(Int32Array::from(a_ids)),
                Arc::new(Int32Array::from(b_counts)),
                Arc::new(StringArray::from(c_labels)),
                Arc::new(Int64Array::from(d_tss)),
            ],
        )
        .unwrap()
    }

    fn make_projected_base_batch(rows: &[(&str, i32, i32)]) -> RecordBatch {
        // Columns in file order, as a parquet projection returns them: the record key comes first.
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("a_id", DataType::Int32, false),
            Field::new("b_count", DataType::Int32, false),
        ]));
        let keys: Vec<&str> = rows.iter().map(|r| r.0).collect();
        let a_ids: Vec<i32> = rows.iter().map(|r| r.1).collect();
        let b_counts: Vec<i32> = rows.iter().map(|r| r.2).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(Int32Array::from(a_ids)),
                Arc::new(Int32Array::from(b_counts)),
            ],
        )
        .unwrap()
    }

    #[test]
    fn t9_subset_projection_log_plus_base_merge() {
        let mut buffer = build_wide_schema_buffer();

        // Push 2 log records via the real process_data_block path. These
        // carry the FULL 7-col schema (writer schema).
        let log_block = make_wide_log_batch(&[
            ("k1", 1001, 11, "log-k1", 1_000_000),
            ("k2", 1002, 12, "log-k2", 1_000_001),
        ]);
        buffer
            .process_data_block(&mut make_data_block_inline(log_block, "i1"))
            .unwrap();
        assert_eq!(buffer.size(), 2, "two records in the buffer's map");

        // k1 and k2 overlap with the log, k3 is only in the base file.
        let base = make_projected_base_batch(&[("k1", 1, 1), ("k2", 2, 2), ("k3", 3, 3)]);
        let source_schema = base.schema();
        let reader =
            arrow_array::RecordBatchIterator::new(vec![Ok(base)].into_iter(), source_schema);
        buffer.set_base_file_source(Box::new(reader));

        // The merge schema and the output converter that a read uses.
        let required_schema = buffer
            .reader_context
            .schema_handler
            .required_schema
            .clone()
            .unwrap();
        let output_converter = buffer.reader_context.schema_handler.get_output_converter();
        let requested_schema = buffer
            .reader_context
            .schema_handler
            .requested_schema
            .clone()
            .unwrap();

        let iter = new_buffered_test(
            buffer,
            required_schema,
            requested_schema.clone(),
            output_converter,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

        assert_eq!(
            total_rows, 3,
            "all 3 unique keys must emerge (log-wins for k1+k2, base for k3)"
        );

        // Concat + spot-check the projected column values.
        let concat = arrow::compute::concat_batches(&requested_schema, &batches).unwrap();
        // Pull a_id and b_count cols by name.
        let a_id_col = concat
            .column(concat.schema().index_of("a_id").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("a_id column should be Int32");
        let b_count_col = concat
            .column(concat.schema().index_of("b_count").unwrap())
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("b_count column should be Int32");

        // Build (a_id, b_count) sorted lists for stable comparison
        // (HashMap iter order is non-deterministic).
        let mut pairs: Vec<(i32, i32)> = (0..concat.num_rows())
            .map(|i| (a_id_col.value(i), b_count_col.value(i)))
            .collect();
        pairs.sort();
        // Expected: k1→(1001,11) from log, k2→(1002,12) from log, k3→(3,3) base.
        assert_eq!(
            pairs,
            vec![(3, 3), (1001, 11), (1002, 12)],
            "projected a_id/b_count VALUES must match source (log wins for k1+k2, base for k3)"
        );
    }

    /// Wrapper around `make_data_block` that doesn't shadow `super::*` names.
    fn make_data_block_inline(batch: RecordBatch, instant: &str) -> LogBlock {
        make_data_block(batch, instant)
    }

    // A base batch larger than DEFAULT_BATCH_SIZE is not split: it becomes one chunk.
    #[test]
    fn t10_buffered_emits_multiple_chunks_when_base_exceeds_batch_size() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        let n = DEFAULT_BATCH_SIZE * 2 + 100;
        let owned_keys: Vec<String> = (0..n).map(|i| format!("k{i:05}")).collect();
        let recs: Vec<(&str, i32, i64)> = owned_keys
            .iter()
            .enumerate()
            .map(|(i, k)| (k.as_str(), i as i32, i as i64))
            .collect();
        let base = create_test_batch(&recs);
        let schema = create_test_schema();
        let reader =
            arrow_array::RecordBatchIterator::new(vec![Ok(base)].into_iter(), schema.clone());
        buffer.set_base_file_source(Box::new(reader));
        assert_eq!(buffer.size(), 0, "log map must be empty");

        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);

        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(
            total, n,
            "all base rows must emerge (correctness — no row loss)"
        );
        assert_eq!(
            batches.len(),
            1,
            "one source batch → one merged chunk (vectorized path)"
        );
        assert_eq!(batches[0].num_rows(), n);
    }

    /// A wrapper that empties every batch still gets every chunk of the stream.
    #[test]
    fn t11_wrapper_with_always_false_filter_drives_iterator_to_completion() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        let n = DEFAULT_BATCH_SIZE * 2 + 100;
        let owned_keys: Vec<String> = (0..n).map(|i| format!("k{i:05}")).collect();
        let recs: Vec<(&str, i32, i64)> = owned_keys
            .iter()
            .enumerate()
            .map(|(i, k)| (k.as_str(), i as i32, i as i64))
            .collect();
        let base = create_test_batch(&recs);
        let schema = create_test_schema();
        let reader =
            arrow_array::RecordBatchIterator::new(vec![Ok(base)].into_iter(), schema.clone());
        buffer.set_base_file_source(Box::new(reader));

        let inner = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );

        // Minimal Rust analogue of PostMergePredicateFilter that returns
        // an EMPTY batch for every merged chunk (i.e. filter rejects all).
        struct AlwaysFalseFilter<I> {
            inner: I,
            chunks_in: usize,
            chunks_out: usize,
        }
        impl<I> Iterator for AlwaysFalseFilter<I>
        where
            I: Iterator<Item = RecordBatch>,
        {
            type Item = Result<RecordBatch>;
            fn next(&mut self) -> Option<Self::Item> {
                let batch = self.inner.next()?;
                self.chunks_in += 1;
                let empty = RecordBatch::new_empty(batch.schema());
                self.chunks_out += 1;
                Some(Ok(empty))
            }
        }

        let mut wrapped = AlwaysFalseFilter {
            inner: drain_ok(inner).into_iter(),
            chunks_in: 0,
            chunks_out: 0,
        };
        let mut emitted = 0usize;
        for item in wrapped.by_ref() {
            let b = item.expect("no errors");
            assert_eq!(b.num_rows(), 0, "filter rejected all rows in this chunk");
            emitted += 1;
        }
        assert_eq!(
            wrapped.chunks_in, 1,
            "inner iterator called once for the single source batch"
        );
        assert_eq!(emitted, 1);
    }

    // The vectorized base merge and the log-only drain.

    #[test]
    fn v1_vectorized_multi_batch_base_with_log_overlap() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Log map: overlap with key in each base batch + one log-only insert.
        let log_block = create_test_batch(&[
            ("a", 100, 100), // overlaps base batch 1
            ("c", 300, 300), // overlaps base batch 2
            ("e", 500, 500), // overlaps base batch 3
            ("z", 999, 999), // log-only insert (no base match)
        ]);
        buffer
            .process_data_block(&mut make_data_block(log_block, "i1"))
            .unwrap();

        let schema = create_test_schema();
        let b1 = create_test_batch(&[("a", 1, 1), ("b", 2, 2)]);
        let b2 = create_test_batch(&[("c", 3, 3), ("d", 4, 4)]);
        let b3 = create_test_batch(&[("e", 5, 5), ("f", 6, 6)]);
        let reader = arrow_array::RecordBatchIterator::new(
            vec![Ok(b1), Ok(b2), Ok(b3)].into_iter(),
            schema.clone(),
        );
        buffer.set_base_file_source(Box::new(reader));

        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);

        // 3 base chunks + 1 drain chunk = 4 chunks.
        assert_eq!(batches.len(), 4);

        let concat = arrow::compute::concat_batches(&schema, &batches).unwrap();
        let records = extract_records(&concat);

        // a=log(100), b=base, c=log(300), d=base, e=log(500), f=base, z=log(insert)
        assert_eq!(records.len(), 7);
        assert_eq!(records[0], ("a".to_string(), 100, 100)); // log wins
        assert_eq!(records[1], ("b".to_string(), 2, 2)); // base passthrough
        assert_eq!(records[2], ("c".to_string(), 300, 300));
        assert_eq!(records[3], ("d".to_string(), 4, 4));
        assert_eq!(records[4], ("e".to_string(), 500, 500));
        assert_eq!(records[5], ("f".to_string(), 6, 6));
        assert_eq!(records[6], ("z".to_string(), 999, 999)); // log-only insert
    }

    /// The stream skips a merged batch without rows and goes on to the next base batch.
    #[test]
    fn v2_vectorized_base_batch_all_deleted_no_chunk_emitted() {
        let mut buffer = build_key_based_buffer("COMMIT_TIME_ORDERING");

        // Put one delete in the log map for every key in base batch 1.
        for k in &["a", "b"] {
            buffer
                .base
                .records
                .insert(
                    (*k).to_string(),
                    BufferedRecord::new_delete((*k).to_string(), None),
                )
                .unwrap();
        }

        let schema = create_test_schema();
        // batch 1: entirely deleted; batch 2: passes through
        let b1 = create_test_batch(&[("a", 1, 1), ("b", 2, 2)]);
        let b2 = create_test_batch(&[("c", 3, 3)]);
        let reader =
            arrow_array::RecordBatchIterator::new(vec![Ok(b1), Ok(b2)].into_iter(), schema.clone());
        buffer.set_base_file_source(Box::new(reader));

        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 1, "only base batch 2's row 'c' survives");
        let concat = arrow::compute::concat_batches(&schema, &batches).unwrap();
        let records = extract_records(&concat);
        assert_eq!(records[0], ("c".to_string(), 3, 3));
    }

    /// The stream counterpart of `test_read_with_event_time_ordering`.
    #[test]
    fn t7_buffered_event_time_ordering_matches_bulk() {
        let mut buffer = build_key_based_buffer("EVENT_TIME_ORDERING");

        // Same block as test_read_with_event_time_ordering.
        let block = create_test_batch(&[
            ("1", 2, 1),
            ("2", 1, 2),
            ("2", 1, 0),
            ("3", 1, 2),
            ("3", 3, 1),
        ]);
        buffer
            .process_data_block(&mut make_data_block(block, "instant1"))
            .unwrap();

        let schema = create_test_schema();
        let base = create_test_batch(&[("1", 1, 1), ("2", 1, 1), ("3", 1, 1)]);
        let reader =
            arrow_array::RecordBatchIterator::new(vec![Ok(base)].into_iter(), schema.clone());
        buffer.set_base_file_source(Box::new(reader));

        let iter = new_buffered_test(
            buffer,
            schema.clone(),
            schema.clone(),
            None,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);
        let concat = arrow::compute::concat_batches(&schema, &batches).unwrap();
        let records = extract_records(&concat);

        // Same expectations as test_read_with_event_time_ordering.
        assert_eq!(concat.num_rows(), 3);
        assert_eq!(records[0], ("1".to_string(), 2, 1));
        assert_eq!(records[1], ("2".to_string(), 1, 2));
        assert_eq!(records[2], ("3".to_string(), 1, 2));
    }

    // Postgres tables fed by Debezium: a marker stands for a value the source did not capture.

    /// EVENT_TIME (LSN-ordered) buffer over a minimal Debezium-shaped table:
    /// `(_hoodie_record_key, val, _event_lsn)`, precombine = `_event_lsn`.
    fn build_debezium_event_time_buffer() -> KeyBasedFileGroupRecordBuffer {
        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("val", DataType::Utf8, true),
            Field::new("_event_lsn", DataType::Int64, false),
        ]));
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            HudiTableConfig::OrderingFields.as_ref().to_string(),
            "_event_lsn".to_string(),
        );
        // A column that holds this marker keeps the prior value.
        ctx.hoodie_reader_config.insert(
            "hoodie.record.merge.property.hoodie.write.partial.update.unavailable.value"
                .to_string(),
            "__debezium_unavailable_value".to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(schema.clone())
            .with_data_schema(schema.clone())
            .with_requested_schema(schema.clone());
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
        let ctx = Arc::new(ctx);
        KeyBasedFileGroupRecordBuffer::new(ctx, "EVENT_TIME_ORDERING".to_string(), false).unwrap()
    }

    fn debezium_batch(rows: &[(&str, &str, i64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("val", DataType::Utf8, true),
            Field::new("_event_lsn", DataType::Int64, false),
        ]));
        let keys: Vec<&str> = rows.iter().map(|r| r.0).collect();
        let vals: Vec<&str> = rows.iter().map(|r| r.1).collect();
        let lsns: Vec<i64> = rows.iter().map(|r| r.2).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(StringArray::from(vals)),
                Arc::new(Int64Array::from(lsns)),
            ],
        )
        .unwrap()
    }

    #[test]
    fn gap_postgres_debezium_toasted_value_keeps_prior() {
        const SENTINEL: &str = "__debezium_unavailable_value";
        let mut buffer = build_debezium_event_time_buffer();

        // Both log records win by LSN. `val` is the marker for k1 and a real value for k2.
        let log = debezium_batch(&[("k1", SENTINEL, 20), ("k2", "updated_k2", 20)]);
        buffer
            .process_data_block(&mut make_data_block_inline(log, "i1"))
            .unwrap();

        // Base file holds the prior (LSN 10) values.
        let base = debezium_batch(&[("k1", "orig_k1", 10), ("k2", "orig_k2", 10)]);
        let src_schema = base.schema();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            vec![Ok(base)].into_iter(),
            src_schema,
        )));

        let required = buffer
            .reader_context
            .schema_handler
            .required_schema
            .clone()
            .unwrap();
        let requested = buffer
            .reader_context
            .schema_handler
            .requested_schema
            .clone()
            .unwrap();
        let conv = buffer.reader_context.schema_handler.get_output_converter();
        let iter = new_buffered_test(
            buffer,
            required,
            requested.clone(),
            conv,
            DEFAULT_BATCH_SIZE,
        );
        let batches = drain_streaming(iter);
        let concat = arrow::compute::concat_batches(&requested, &batches).unwrap();

        let keys = concat
            .column(concat.schema().index_of("_hoodie_record_key").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let vals = concat
            .column(concat.schema().index_of("val").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut got: Vec<(String, String)> = (0..concat.num_rows())
            .map(|i| (keys.value(i).to_string(), vals.value(i).to_string()))
            .collect();
        got.sort();

        assert_eq!(
            got,
            vec![
                // TOASTED: Postgres semantics KEEP the prior base value.
                ("k1".to_string(), "orig_k1".to_string()),
                // ordinary update: log wins (this part already works).
                ("k2".to_string(), "updated_k2".to_string()),
            ],
            "toasted `val` for k1 must retain the prior base value, not the \
             '{SENTINEL}' sentinel that the log record carried"
        );
    }

    /// Nothing to fill the marker from, so it stays, as in Java. An incremental read of only the
    /// update's commit reaches this.
    #[test]
    fn test_toasted_log_only_insert_with_no_prior_keeps_sentinel() {
        const SENTINEL: &str = "__debezium_unavailable_value";
        let debz_schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("val", DataType::Utf8, true),
            Field::new("_event_lsn", DataType::Int64, false),
        ]));

        let mut buffer = build_debezium_event_time_buffer();
        buffer
            .process_data_block(&mut make_data_block_inline(
                debezium_batch(&[("k_new", SENTINEL, 20)]),
                "i1",
            ))
            .unwrap();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            std::iter::empty(),
            debz_schema.clone(),
        )));
        let required = buffer
            .reader_context
            .schema_handler
            .required_schema
            .clone()
            .unwrap();
        let requested = buffer
            .reader_context
            .schema_handler
            .requested_schema
            .clone()
            .unwrap();
        let conv = buffer.reader_context.schema_handler.get_output_converter();
        let iter = new_buffered_test(buffer, required, requested, conv, DEFAULT_BATCH_SIZE);
        let batches: Vec<RecordBatch> = drain(iter)
            .into_iter()
            .collect::<Result<Vec<RecordBatch>>>()
            .unwrap();
        assert_eq!(batches, vec![debezium_batch(&[("k_new", SENTINEL, 20)])]);
    }

    /// EVENT_TIME buffer over `(_hoodie_record_key, val, _event_bin_file, _event_pos)`
    /// with a two-field ordering — the MySql Debezium shape.
    fn build_mysql_composite_buffer() -> KeyBasedFileGroupRecordBuffer {
        let schema: Arc<Schema> = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("val", DataType::Utf8, true),
            Field::new("_event_bin_file", DataType::Utf8, false),
            Field::new("_event_pos", DataType::Int64, false),
        ]));
        let mut ctx = ReaderContext::empty();
        ctx.table_config.insert(
            "hoodie.table.ordering.fields".to_string(),
            "_event_bin_file,_event_pos".to_string(),
        );
        ctx.rebuild_record_context(String::new());
        let mut handler = FileGroupReaderSchemaHandler::new()
            .with_table_schema(schema.clone())
            .with_data_schema(schema.clone())
            .with_requested_schema(schema.clone());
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
        let ctx = Arc::new(ctx);
        KeyBasedFileGroupRecordBuffer::new(ctx, "EVENT_TIME_ORDERING".to_string(), false).unwrap()
    }

    fn mysql_batch(rows: &[(&str, &str, &str, i64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("val", DataType::Utf8, true),
            Field::new("_event_bin_file", DataType::Utf8, false),
            Field::new("_event_pos", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.3).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    #[test]
    fn composite_ordering_compares_file_then_pos() {
        let mut buffer = build_mysql_composite_buffer();

        // k1 is older than the base by position, k2 is newer by file despite a lower position.
        let log = mysql_batch(&[
            ("k1", "log_k1", "bin.0001", 499),
            ("k2", "log_k2", "bin.0002", 10),
        ]);
        buffer
            .process_data_block(&mut make_data_block_inline(log, "i1"))
            .unwrap();

        let base = mysql_batch(&[
            ("k1", "base_k1", "bin.0001", 500),
            ("k2", "base_k2", "bin.0001", 999),
        ]);
        let src_schema = base.schema();
        buffer.set_base_file_source(Box::new(arrow_array::RecordBatchIterator::new(
            vec![Ok(base)].into_iter(),
            src_schema,
        )));

        let required = buffer
            .reader_context
            .schema_handler
            .required_schema
            .clone()
            .unwrap();
        let requested = buffer
            .reader_context
            .schema_handler
            .requested_schema
            .clone()
            .unwrap();
        let conv = buffer.reader_context.schema_handler.get_output_converter();
        let iter = new_buffered_test(
            buffer,
            required,
            requested.clone(),
            conv,
            DEFAULT_BATCH_SIZE,
        );
        let concat = arrow::compute::concat_batches(&requested, &drain_streaming(iter)).unwrap();

        let keys = concat
            .column(concat.schema().index_of("_hoodie_record_key").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let vals = concat
            .column(concat.schema().index_of("val").unwrap())
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let mut got: Vec<(String, String)> = (0..concat.num_rows())
            .map(|i| (keys.value(i).to_string(), vals.value(i).to_string()))
            .collect();
        got.sort();

        assert_eq!(
            got,
            vec![
                // same file, log pos 499 < base 500 → base wins
                ("k1".to_string(), "base_k1".to_string()),
                // log file bin.0002 > base bin.0001 → log wins despite lower pos
                ("k2".to_string(), "log_k2".to_string()),
            ],
            "composite ordering must compare _event_bin_file before _event_pos"
        );
    }
}
