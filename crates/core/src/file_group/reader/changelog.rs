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
use arrow_schema::{DataType, Field, Schema};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};

use super::{
    BaseFileReadOptions, CoreError, FileGroupReader, HudiReadConfig, MetaField, ReadOptions,
    Result, commit_time_membership_mask, project_batch_by_names,
};
use crate::config::read_options::EMIT_DELETE;
use crate::file_group::log_file::content::Decoder;
#[cfg(test)]
use crate::file_group::log_file::log_block::BlockMetadataKey;
use crate::file_group::log_file::log_block::{BlockType, LogBlock};
use crate::file_group::reader_v2::log_record_reader::{
    CompletionGate, select_log_blocks, walk_log_headers,
};
use crate::file_group::reader_v2::reader_context::CONFIG_MERGE_TYPE;

mod cdc;

use crate::cdc::ChangelogBatch;
use crate::file_group::file_slice::FileSlicePaths;
use crate::metadata::meta_field::Operation;
use crate::timeline::selector::InstantRange;

impl FileGroupReader {
    /// Stream the stored intermediate row operations of a caller-planned MOR slice.
    ///
    /// Set `hoodie.datasource.merge.type=skip_merge` for an unmerged log-only
    /// slice. In this mode, rows are read in log order. The stored
    /// `_hoodie_operation` yields all four operations, including update-before.
    /// Records without an operation are inserts.
    /// Key-only delete blocks carry no row image, so this path skips them like
    /// Flink's unmerged reader. Compaction can discard intermediate history.
    ///
    /// Use [`Self::with_incremental_instant_times`] to select the exact requested
    /// instants in a poll. Otherwise the reader's requested-time bounds apply.
    /// The caller supplies files visible to that window. With the default
    /// `payload_combine` merge type, base and log records go through the
    /// file-group merger. Set [`ReadOptions::with_emit_delete`] to receive deletes,
    /// including key-only rows when the log carries only the key.
    /// [`ReadOptions::with_projection`] and [`ReadOptions::with_batch_size`] apply
    /// to both paths. Predicates on changelog rows are applied after the read.
    /// Supply [`Self::with_data_schema`] for a log-only merged slice.
    ///
    /// # Example
    ///
    /// ```
    /// use futures::StreamExt;
    /// use hudi_core::file_group::file_slice::FileSlicePaths;
    /// use hudi_core::file_group::reader::FileGroupReader;
    /// use hudi_core::table::ReadOptions;
    ///
    /// # async fn read_split(
    /// #     reader: FileGroupReader,
    /// #     slice: FileSlicePaths,
    /// #     instants: &[String],
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let reader = reader.with_incremental_instant_times(instants)?;
    /// let options = ReadOptions::new().with_hudi_option("hoodie.datasource.merge.type", "skip_merge");
    /// let mut changes = reader.read_changelog_stream(&slice, &options).await?;
    /// while let Some(batch) = changes.next().await {
    ///     let batch = batch?;
    ///     assert_eq!(batch.rows.num_rows(), batch.operations.len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Invalid operations, unreadable files, and incompatible
    /// schemas produce errors.
    pub async fn read_changelog_stream(
        &self,
        slice: &FileSlicePaths,
        options: &ReadOptions,
    ) -> Result<BoxStream<'static, Result<ChangelogBatch>>> {
        let mut reader = self.clone();
        let mut configs = reader.hudi_configs.as_options();
        for key in [HudiReadConfig::StartTimestamp, HudiReadConfig::EndTimestamp] {
            if let Some(value) = options.hudi_options.get(key.as_ref()) {
                configs.insert(key.as_ref().into(), value.clone());
            }
        }
        reader.hudi_configs = Arc::new(crate::config::HudiConfigs::new(configs));
        let merge_type = options
            .hudi_options
            .get(CONFIG_MERGE_TYPE)
            .map(String::as_str)
            .or_else(|| reader.hudi_configs.get_raw(CONFIG_MERGE_TYPE))
            .unwrap_or("payload_combine");
        let unmerged = merge_type.eq_ignore_ascii_case("skip_merge");
        let batches = if unmerged {
            if slice.base_file.is_some() {
                return Err(CoreError::InvalidValue(
                    "skip_merge changelog reads require a log-only file slice".into(),
                ));
            }
            let range = reader.create_instant_range_for_log_file_scan()?;
            let blocks = reader.changelog_log_blocks(&slice.log_files, range).await?;
            reader
                .decode_changelog_blocks(
                    blocks
                        .into_iter()
                        .filter(|block| is_data_block(&block.block_type)),
                )
                .map_ok(|(_, batch)| (batch, false))
                .boxed()
        } else if merge_type.eq_ignore_ascii_case("payload_combine") {
            reader.read_merged_changelog(slice, options).await?
        } else {
            return Err(CoreError::InvalidValue(format!(
                "unknown changelog merge type '{merge_type}'"
            )));
        };
        let target_schema = reader.data_schema_override.clone().filter(|_| unmerged);
        let changes = batches.map(move |item| {
            let (mut rows, synthetic_operation) = item?;
            let operations = intermediate_operations(&rows)?;
            if synthetic_operation {
                let idx = rows.schema_ref().index_of(MetaField::Operation.as_ref())?;
                rows.remove_column(idx);
            }
            if let Some(schema) = &target_schema {
                rows = crate::schema::batch_evolution::project_batch_to_schema(&rows, schema)?;
            }
            Ok(ChangelogBatch { rows, operations })
        });
        self.finish_changelog(changes.boxed(), options)
    }

    async fn read_merged_changelog(
        &self,
        slice: &FileSlicePaths,
        options: &ReadOptions,
    ) -> Result<BoxStream<'static, Result<(RecordBatch, bool)>>> {
        let range = self.create_instant_range_for_log_file_scan()?;
        let bounded = bool::from(
            self.hudi_configs
                .get_or_default(super::HudiTableConfig::PopulatesMetaFields),
        ) && (range.is_bounded_below() || range.end_timestamp()?.is_some());
        let configs = self.v2_reader_configs(options)?;
        let emit_delete = options
            .hudi_options
            .get(EMIT_DELETE)
            .map(|raw| {
                raw.parse::<bool>().map_err(|err| {
                    CoreError::InvalidValue(format!("invalid {EMIT_DELETE} value '{raw}': {err}"))
                })
            })
            .transpose()?
            .unwrap_or(false);

        let (batches, synthetic_operation) = if slice.log_files.is_empty() {
            let batches = if let Some(path) = &slice.base_file {
                self.changelog_base_stream(path, options).await?
            } else {
                stream::empty().boxed()
            };
            (batches, false)
        } else {
            if let Some(path) = &slice.base_file {
                self.refuse_bootstrap_skeleton(path)?;
            }
            let data_schema = self.resolved_data_schema(slice.base_path()).await?;
            let op_name = MetaField::Operation.as_ref();
            let synthetic_operation = data_schema.column_with_name(op_name).is_none();
            let schema = if emit_delete || synthetic_operation {
                let mut fields = data_schema.fields().to_vec();
                if emit_delete {
                    for field in &mut fields {
                        *field = Arc::new(field.as_ref().clone().with_nullable(true));
                    }
                }
                if synthetic_operation {
                    fields.push(Arc::new(Field::new(op_name, DataType::Utf8, true)));
                }
                Arc::new(Schema::new_with_metadata(
                    fields,
                    data_schema.metadata().clone(),
                ))
            } else {
                data_schema
            };
            let mut configs = configs.as_options();
            configs.remove(CONFIG_MERGE_TYPE);
            let partition =
                std::path::Path::new(slice.base_file.as_ref().unwrap_or(&slice.log_files[0]))
                    .parent()
                    .map(|parent| parent.to_string_lossy().into_owned())
                    .unwrap_or_default();
            let (batches, _) = crate::file_group::reader_v2::adapter::read_file_slice_stream(
                Arc::new(crate::config::HudiConfigs::new(configs)),
                self.storage.clone(),
                slice.base_path(),
                None,
                slice.log_files.clone(),
                partition,
                None,
                Some(schema),
                None,
                self.completion_gate_inputs.clone(),
                None,
                emit_delete,
            )
            .await?;
            (batches, synthetic_operation)
        };
        // Synthesized key-only delete rows have no commit time. Their log block
        // has already passed the instant selection; keep them through row filtering.
        Ok(batches
            .map(move |item| {
                let rows = item?;
                let rows = if bounded {
                    let mask = commit_time_membership_mask(&range, &rows)?;
                    if emit_delete
                        && let Some(ops) = string_column(&rows, MetaField::Operation.as_ref())?
                    {
                        let mask = BooleanArray::from_iter((0..rows.num_rows()).map(|row| {
                            Some(
                                mask.is_valid(row) && mask.value(row)
                                    || ops.is_valid(row)
                                        && ops.value(row) == Operation::Delete.as_name(),
                            )
                        }));
                        arrow_select::filter::filter_record_batch(&rows, &mask)?
                    } else {
                        arrow_select::filter::filter_record_batch(&rows, &mask)?
                    }
                } else {
                    rows
                };
                Ok((rows, synthetic_operation))
            })
            .boxed())
    }

    async fn changelog_log_blocks(
        &self,
        paths: &[String],
        range: InstantRange,
    ) -> Result<Vec<LogBlock>> {
        let latest: Option<String> = self
            .hudi_configs
            .try_get(HudiReadConfig::EndTimestamp)?
            .map(Into::into);
        let gate = self
            .completion_gate_inputs
            .as_deref()
            .map(CompletionGate::new);
        let timezone = range.timezone().to_owned();
        let (_, scan) = select_log_blocks(
            self.changelog_log_headers(paths).await?,
            latest.as_deref().unwrap_or("99999999999999999"),
            &Some(range),
            &timezone,
            gate.as_ref(),
        )?;
        Ok(scan.current_instant_log_blocks.into_iter().rev().collect())
    }

    fn finish_changelog(
        &self,
        changes: BoxStream<'static, Result<ChangelogBatch>>,
        options: &ReadOptions,
    ) -> Result<BoxStream<'static, Result<ChangelogBatch>>> {
        let options = options.clone();
        let default_size = self
            .hudi_configs
            .get_or_default(HudiReadConfig::StreamBatchSize)
            .into();
        let batch_size = options.batch_size()?.unwrap_or(default_size);
        Ok(changes
            .map(move |item| {
                let ChangelogBatch {
                    mut rows,
                    mut operations,
                } = item?;
                if !options.filters.is_empty() {
                    super::validate_fields_against_schemas(
                        &options.filters,
                        [rows.schema_ref().as_ref()],
                    )?;
                    let mask = super::filters_to_row_mask(&options.filters, &rows)?;
                    rows = arrow_select::filter::filter_record_batch(&rows, &mask)?;
                    let filtered = arrow_select::filter::filter(&operations, &mask)?;
                    operations = arrow_array::cast::as_primitive_array(&filtered).clone();
                }
                let rows = project_batch_by_names(rows, options.projection.as_deref())?;
                let parts = (0..rows.num_rows()).step_by(batch_size).map(move |start| {
                    let len = batch_size.min(rows.num_rows() - start);
                    Ok(ChangelogBatch {
                        rows: rows.slice(start, len),
                        operations: operations.slice(start, len),
                    })
                });
                Ok::<_, CoreError>(stream::iter(parts))
            })
            .try_flatten()
            .boxed())
    }

    async fn changelog_base_stream(
        &self,
        path: &str,
        options: &ReadOptions,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        self.refuse_bootstrap_skeleton(path)?;
        let default_size = self
            .hudi_configs
            .get_or_default(HudiReadConfig::StreamBatchSize)
            .into();
        let batch_size = options.batch_size()?.unwrap_or(default_size);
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
        walk_log_headers(
            self.hudi_configs.clone(),
            self.storage.clone(),
            paths.to_vec(),
        )
        .await
        .map(|files| files.into_iter().flatten().collect())
    }

    fn decode_changelog_blocks(
        &self,
        blocks: impl Iterator<Item = LogBlock> + Send + 'static,
    ) -> BoxStream<'static, Result<(BlockType, RecordBatch)>> {
        let decoder = Arc::new(Decoder::new(self.hudi_configs.clone()));
        stream::iter(blocks)
            .then(move |mut block| {
                let decoder = decoder.clone();
                async move {
                    block.load_content(&decoder).await?;
                    let block_type = block.block_type;
                    let records = block.content.into_records().ok_or_else(|| {
                        CoreError::LogBlockError("changelog block has no Arrow records".into())
                    })?;
                    Ok::<_, CoreError>(stream::iter(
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
}

fn is_data_block(block_type: &BlockType) -> bool {
    matches!(
        block_type,
        BlockType::AvroData | BlockType::ParquetData | BlockType::HfileData
    )
}

fn intermediate_operations(batch: &RecordBatch) -> Result<UInt8Array> {
    let operations = string_column(batch, MetaField::Operation.as_ref())?;
    let operations = (0..batch.num_rows())
        .map(|row| {
            operations
                .and_then(|array| (!array.is_null(row)).then(|| array.value(row)))
                .map_or(Ok(Operation::Insert), Operation::from_name)
                .map(|operation| operation as u8)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(UInt8Array::from(operations))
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
