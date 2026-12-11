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
//! Changelog reads over splits planned by a caller that owns the timeline.

use std::sync::Arc;

use arrow_array::{Array, BooleanArray, RecordBatch, StringArray, UInt8Array};
use arrow_schema::SchemaRef;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};

use super::{
    BaseFileReadOptions, CoreError, FileGroupReader, HudiReadConfig, MetaField, Result,
    commit_time_membership_mask,
};
use crate::file_group::log_file::content::Decoder;
use crate::file_group::log_file::log_block::{BlockMetadataKey, BlockType, LogBlock};
use crate::file_group::log_file::reader::LogFileReader;
use crate::file_group::reader_v2::log_record_reader::{
    CompletionGate, forward_scan_pass1, reverse_scan_pass2,
};
use crate::schema::batch_evolution::project_batch_to_schema;

mod cdc;

pub use cdc::CdcFileSplit;

/// One row's operation. The discriminants match Flink's `RowKind` byte values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum ChangelogKind {
    /// A new record.
    Insert = 0,
    /// The old image of an update.
    UpdateBefore = 1,
    /// The new image of an update.
    UpdateAfter = 2,
    /// A removed record.
    Delete = 3,
}

/// Arrow row images and one operation byte per row, in the same order.
#[derive(Debug)]
pub struct ChangelogBatch {
    /// Row images in the requested schema.
    pub rows: RecordBatch,
    /// Values defined by [`ChangelogKind`].
    pub kinds: UInt8Array,
}

/// Table-relative files in a caller-selected file slice.
#[derive(Clone, Debug, Default)]
pub struct ChangelogFileSlice {
    /// The base file, if the slice has one.
    pub base_file: Option<String>,
    /// Delta logs in Hudi file-slice scan order.
    pub log_files: Vec<String>,
}

impl ChangelogFileSlice {
    fn base_path(&self) -> &str {
        self.base_file.as_deref().unwrap_or_default()
    }
}

impl FileGroupReader {
    /// Stream the stored intermediate row kinds of a caller-planned MOR slice.
    ///
    /// Base rows are followed by data-log rows in scan order. The stored
    /// `_hoodie_operation` yields all four kinds, including update-before.
    /// Records without an operation are inserts, or deletes if marked as such.
    /// Key-only delete blocks carry no row image, so this path skips them like
    /// Flink's unmerged reader. Compaction can discard intermediate history.
    ///
    /// Use [`Self::with_incremental_instant_times`] to select the exact requested
    /// instants in a poll. Otherwise the reader's requested-time bounds apply.
    /// The caller supplies files visible to that window and an output schema.
    ///
    /// # Example
    ///
    /// ```
    /// use arrow_schema::SchemaRef;
    /// use futures::StreamExt;
    /// use hudi_core::file_group::reader::{ChangelogFileSlice, FileGroupReader};
    ///
    /// # async fn read_split(
    /// #     reader: FileGroupReader,
    /// #     slice: ChangelogFileSlice,
    /// #     schema: SchemaRef,
    /// #     instants: &[String],
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let reader = reader.with_incremental_instant_times(instants)?;
    /// let mut changes = reader.read_intermediate_changelog(&slice, schema).await?;
    /// while let Some(batch) = changes.next().await {
    ///     let batch = batch?;
    ///     assert_eq!(batch.rows.num_rows(), batch.kinds.len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Invalid operations, unreadable files, partial updates, and incompatible
    /// schemas produce errors.
    pub async fn read_intermediate_changelog(
        &self,
        slice: &ChangelogFileSlice,
        output_schema: SchemaRef,
    ) -> Result<BoxStream<'static, Result<ChangelogBatch>>> {
        validate_output(&output_schema)?;
        let range = self.create_instant_range_for_log_file_scan()?;
        let base = if let Some(path) = &slice.base_file {
            let range = range.clone();
            let bounded = range.is_bounded_below() || range.end_timestamp()?.is_some();
            self.changelog_base_stream(path)
                .await?
                .map(move |item| {
                    let batch = item?;
                    if bounded {
                        let mask = commit_time_membership_mask(&range, &batch)?;
                        Ok(arrow_select::filter::filter_record_batch(&batch, &mask)?)
                    } else {
                        Ok(batch)
                    }
                })
                .boxed()
        } else {
            stream::empty().boxed()
        };
        let latest: Option<String> = self
            .hudi_configs
            .try_get(HudiReadConfig::EndTimestamp)?
            .map(Into::into);
        let gate = self
            .completion_gate_inputs
            .as_deref()
            .map(CompletionGate::new);
        let mut scan = forward_scan_pass1(
            self.changelog_log_headers(&slice.log_files).await?,
            latest.as_deref().unwrap_or("99999999999999999"),
            &Some(range.clone()),
            range.timezone(),
            gate.as_ref(),
        )?;
        let blocks = reverse_scan_pass2(&mut scan).current_instant_log_blocks;
        let logs = self.decode_changelog_blocks(blocks.into_iter().rev(), false);
        Ok(base
            .chain(logs)
            .map(move |item| {
                let rows = item?;
                let kinds = intermediate_kinds(&rows)?;
                Ok(ChangelogBatch {
                    rows: project_batch_to_schema(&rows, &output_schema)?,
                    kinds,
                })
            })
            .try_filter(|batch| futures::future::ready(batch.rows.num_rows() != 0))
            .boxed())
    }

    async fn changelog_base_stream(
        &self,
        path: &str,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        self.refuse_bootstrap_skeleton(path)?;
        let batch_size = self
            .hudi_configs
            .get_or_default(HudiReadConfig::StreamBatchSize)
            .into();
        Ok(self
            .reader_for_path(path)?
            .read_stream(
                path,
                BaseFileReadOptions::default().with_batch_size(batch_size),
            )
            .await?
            .into_stream()
            .map_err(CoreError::from)
            .boxed())
    }

    async fn changelog_log_headers(&self, paths: &[String]) -> Result<Vec<LogBlock>> {
        let mut blocks = Vec::new();
        let mut resident_budget = crate::storage::reader::stream_window_size(&self.hudi_configs)?;
        for path in paths {
            let mut reader =
                LogFileReader::new_streaming(self.hudi_configs.clone(), self.storage.clone(), path)
                    .await?;
            blocks.extend(
                reader
                    .read_all_blocks_metadata_only(&mut resident_budget)
                    .await?,
            );
        }
        Ok(blocks)
    }

    fn decode_changelog_blocks(
        &self,
        blocks: impl Iterator<Item = LogBlock> + Send + 'static,
        supplemental: bool,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        let decoder = Arc::new(Decoder::new(self.hudi_configs.clone()));
        stream::iter(blocks.filter(move |block| {
            if supplemental {
                block.block_type == BlockType::CdcData
            } else {
                matches!(
                    block.block_type,
                    BlockType::AvroData | BlockType::ParquetData | BlockType::HfileData
                )
            }
        }))
        .then(move |mut block| {
            let decoder = decoder.clone();
            async move {
                if block
                    .header
                    .get(&BlockMetadataKey::IsPartial)
                    .is_some_and(|value| value.eq_ignore_ascii_case("true"))
                {
                    return Err(CoreError::Unsupported(
                        "partial updates in changelog data blocks".into(),
                    ));
                }
                block.load_content(&decoder).await?;
                Ok(stream::iter(
                    block
                        .content
                        .into_records()
                        .ok_or_else(|| {
                            CoreError::LogBlockError("changelog block has no Arrow records".into())
                        })?
                        .data_batches
                        .into_iter()
                        .map(Ok),
                ))
            }
        })
        .try_flatten()
        .boxed()
    }
}

fn validate_output(schema: &SchemaRef) -> Result<()> {
    if schema.fields().is_empty() {
        return Err(CoreError::Schema(
            "changelog output schema must have at least one column".into(),
        ));
    }
    Ok(())
}

fn intermediate_kinds(batch: &RecordBatch) -> Result<UInt8Array> {
    let operations = string_column(batch, MetaField::Operation.as_ref())?;
    let marker = batch
        .column_by_name("_hoodie_is_deleted")
        .and_then(|array| array.as_any().downcast_ref::<BooleanArray>());
    let kinds = (0..batch.num_rows())
        .map(|row| {
            match operations.and_then(|array| (!array.is_null(row)).then(|| array.value(row))) {
                Some("I") => Ok(ChangelogKind::Insert),
                Some("-U") => Ok(ChangelogKind::UpdateBefore),
                Some("U") => Ok(ChangelogKind::UpdateAfter),
                Some("D") => Ok(ChangelogKind::Delete),
                None if marker.is_some_and(|array| !array.is_null(row) && array.value(row)) => {
                    Ok(ChangelogKind::Delete)
                }
                None => Ok(ChangelogKind::Insert),
                Some(other) => Err(CoreError::InvalidValue(format!(
                    "unknown stored Hudi operation '{other}'"
                ))),
            }
            .map(|kind| kind as u8)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(UInt8Array::from(kinds))
}

fn string_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<Option<&'a StringArray>> {
    batch
        .column_by_name(name)
        .map(|array| {
            array.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                CoreError::Schema(format!("changelog column '{name}' must be UTF-8"))
            })
        })
        .transpose()
}

#[cfg(test)]
mod tests;
