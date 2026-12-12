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

//! Mirrors `org.apache.hudi.common.table.read.UpdateProcessor`.
//!
//! Strategy interface for processing record updates during the
//! base-file-vs-log merge phase. The default implementation passes through the
//! merged record and increments the read-stats counters (inserts / updates /
//! deletes), mirroring Java's `StandardUpdateProcessor`.
//!
use super::buffered_record::BufferedRecord;
use crate::Result;
use crate::metadata::meta_field::{MetaField, Operation};
use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, new_null_array};
use arrow_schema::SchemaRef;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// Per-merge counts of insert / update / delete operations.
///
/// Mirrors the `numInserts` / `numUpdates` / `numDeletes` that Java's
/// `StandardUpdateProcessor` increments on `HoodieReadStats`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UpdateStats {
    pub num_inserts: u64,
    pub num_updates: u64,
    pub num_deletes: u64,
}

/// Strategy for processing record updates during merge iteration.
///
/// Mirrors Java's `UpdateProcessor<T>` interface.
///
/// Created by factory method based on merge mode and configuration.
/// Wrapped optionally in a `CallbackProcessor` for update callbacks.
pub trait UpdateProcessor: Send + Sync + std::fmt::Debug {
    /// Process an update (base record merged with log record).
    ///
    /// `previous_record` is the pre-merge base record when this record came
    /// from a base+log merge (the update path), and `None` when it came from a
    /// log-only record (the insert path) — matching Java's
    /// `processUpdate(recordKey, previousRecord, mergedRecord, isDelete)`.
    ///
    /// Returns the record to emit, or `None` to skip.
    fn process_update(
        &self,
        record_key: &str,
        previous_record: Option<&BufferedRecord>,
        merged_record: &BufferedRecord,
        is_delete: bool,
    ) -> Result<Option<BufferedRecord>>;

    /// Snapshot the accumulated insert / update / delete counts.
    ///
    /// Mirrors the counters Java's `StandardUpdateProcessor` writes onto
    /// `HoodieReadStats` (`incrementNumInserts/Updates/Deletes`). The reader
    /// drains these into its `HoodieReadStats` after the merge completes.
    fn read_stats_counts(&self) -> UpdateStats {
        UpdateStats::default()
    }
}

/// Default update processor: passes through the merged record and counts
/// inserts / updates / deletes.
///
/// Corresponds to Java's `StandardUpdateProcessor<T>`
/// (`UpdateProcessor.java:75-120`). Counting uses interior mutability
/// (`AtomicU64`) because the processor is shared behind a `&self` trait
/// method, matching the way the buffer iterator calls `processUpdate` while
/// holding the processor by reference.
///
#[derive(Debug, Default)]
pub struct StandardUpdateProcessor {
    num_inserts: AtomicU64,
    num_updates: AtomicU64,
    num_deletes: AtomicU64,
    changelog_schema: Option<SchemaRef>,
    record_key_fields: Vec<String>,
    encoded_single_key: bool,
}

impl UpdateProcessor for StandardUpdateProcessor {
    fn process_update(
        &self,
        record_key: &str,
        previous_record: Option<&BufferedRecord>,
        merged_record: &BufferedRecord,
        is_delete: bool,
    ) -> Result<Option<BufferedRecord>> {
        // Mirrors gold StandardUpdateProcessor.processUpdate (UpdateProcessor.java:88-119).
        if is_delete {
            self.num_deletes.fetch_add(1, Ordering::Relaxed);
            let Some(schema) = &self.changelog_schema else {
                return Ok(None);
            };
            let image = merged_record.delete_image().cloned();
            let operation = image
                .as_ref()
                .and_then(|row| {
                    let op = row
                        .column_by_name(MetaField::Operation.as_ref())?
                        .as_any()
                        .downcast_ref::<StringArray>()?;
                    (!op.is_null(0))
                        .then(|| Operation::from_name(op.value(0)).ok())
                        .flatten()
                })
                .filter(|op| *op == Operation::UpdateBefore)
                .unwrap_or(Operation::Delete);
            let row = match image {
                Some(row) => row,
                None => delete_row(
                    schema,
                    record_key,
                    &self.record_key_fields,
                    self.encoded_single_key,
                )?,
            };
            let tagged = tag_row(&row, schema, operation)?;
            return Ok(Some(BufferedRecord::new_data(
                record_key.to_owned(),
                tagged,
                None,
            )));
        }
        // handleNonDeletes: prev present → update; prev absent → insert.
        if previous_record.is_some() {
            self.num_updates.fetch_add(1, Ordering::Relaxed);
        } else {
            self.num_inserts.fetch_add(1, Ordering::Relaxed);
        }
        if let (Some(schema), Some(row)) = (&self.changelog_schema, merged_record.get_record()) {
            let operation = if previous_record.is_some() {
                Operation::UpdateAfter
            } else {
                Operation::Insert
            };
            let rows = tag_row(&row, schema, operation)?;
            return Ok(Some(BufferedRecord::new_data(
                merged_record.record_key.clone(),
                rows,
                merged_record.ordering_value.clone(),
            )));
        }
        Ok(Some(merged_record.clone()))
    }

    fn read_stats_counts(&self) -> UpdateStats {
        UpdateStats {
            num_inserts: self.num_inserts.load(Ordering::Relaxed),
            num_updates: self.num_updates.load(Ordering::Relaxed),
            num_deletes: self.num_deletes.load(Ordering::Relaxed),
        }
    }
}

fn delete_row(
    schema: &SchemaRef,
    key: &str,
    key_fields: &[String],
    encoded_single_key: bool,
) -> Result<RecordBatch> {
    let mut parts = Vec::with_capacity(key_fields.len());
    match key_fields {
        [] => {}
        [name] => {
            let value = if encoded_single_key {
                key.strip_prefix(&format!("{name}:")).unwrap_or(key)
            } else {
                key
            };
            parts.push((name.as_str(), value));
        }
        [first, remaining @ ..] => {
            let invalid_key = || {
                crate::error::CoreError::InvalidValue(format!(
                    "cannot decode composite record key '{key}' for a changelog delete"
                ))
            };
            let mut value = key
                .strip_prefix(&format!("{first}:"))
                .ok_or_else(invalid_key)?;
            let mut name = first;
            for field in remaining {
                let (part, rest) = value
                    .split_once(&format!(",{field}:"))
                    .ok_or_else(invalid_key)?;
                parts.push((name.as_str(), part));
                value = rest;
                name = field;
            }
            parts.push((name.as_str(), value));
        }
    }
    let arrays = schema
        .fields()
        .iter()
        .map(|field| {
            let value = if field.name() == MetaField::RecordKey.as_ref() {
                Some(key)
            } else {
                parts
                    .iter()
                    .find(|(name, _)| *name == field.name())
                    .map(|(_, value)| *value)
            };
            match value {
                Some("__empty__") if field.name() != MetaField::RecordKey.as_ref() => Ok(
                    arrow::compute::cast(&StringArray::from(vec![""]), field.data_type())?,
                ),
                Some(value)
                    if value != "__null__" || field.name() == MetaField::RecordKey.as_ref() =>
                {
                    Ok(arrow::compute::cast(
                        &StringArray::from(vec![value]),
                        field.data_type(),
                    )?)
                }
                _ => Ok(new_null_array(field.data_type(), 1)),
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema.clone(), arrays)?)
}

pub(crate) fn tag_row(
    row: &RecordBatch,
    schema: &SchemaRef,
    operation: Operation,
) -> Result<RecordBatch> {
    let mut row = crate::schema::batch_evolution::project_batch_to_schema(row, schema)?;
    let column = schema.index_of(MetaField::Operation.as_ref())?;
    let mut columns = row.columns().to_vec();
    columns[column] =
        Arc::new(StringArray::from(vec![operation.as_name(); row.num_rows()])) as ArrayRef;
    row = RecordBatch::try_new(schema.clone(), columns)?;
    Ok(row)
}

pub fn create_update_processor(
    changelog_schema: Option<SchemaRef>,
    record_key_fields: Vec<String>,
    encoded_single_key: bool,
) -> Box<dyn UpdateProcessor> {
    Box::new(StandardUpdateProcessor {
        changelog_schema,
        record_key_fields,
        encoded_single_key,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_group::reader_v2::buffered_record::BufferedRecord;
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn make_record(key: &str) -> BufferedRecord {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1i64]))]).unwrap();
        BufferedRecord::new_data(key.to_string(), batch, None)
    }

    /// gold StandardUpdateProcessor increments numInserts (prev=None),
    /// numUpdates (prev=Some), numDeletes (is_delete=true).
    #[test]
    fn test_standard_update_processor_counts_inserts_updates_deletes() {
        let proc = StandardUpdateProcessor::default();
        let rec = make_record("k1");

        // Insert: no previous record.
        let out = proc.process_update("k1", None, &rec, false).unwrap();
        assert!(out.is_some(), "insert should be emitted");

        // Two updates: previous record present.
        proc.process_update("k2", Some(&rec), &rec, false).unwrap();
        proc.process_update("k3", Some(&rec), &rec, false).unwrap();

        // Delete: dropped from output, counted.
        let del_out = proc.process_update("k4", Some(&rec), &rec, true).unwrap();
        assert!(
            del_out.is_none(),
            "delete must be dropped (emit_delete off)"
        );

        let counts = proc.read_stats_counts();
        assert_eq!(counts.num_inserts, 1, "one insert");
        assert_eq!(counts.num_updates, 2, "two updates");
        assert_eq!(counts.num_deletes, 1, "one delete");
    }
}
