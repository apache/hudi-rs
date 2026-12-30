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
//! Full CDC image assembly from supplemental logs or ordinary file slices.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StringArray, StructArray, UInt8Array, UInt32Array};
use arrow_schema::{Schema, SchemaRef};
use arrow_select::interleave::interleave_record_batch;
use arrow_select::take::take_record_batch;
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};

use super::{
    ChangelogBatch, CoreError, FileGroupReader, FileSlicePaths, HudiReadConfig, MetaField,
    Operation, Result, is_data_block, string_column,
};
use crate::cdc::CdcFileSplit;
use crate::config::HudiConfigs;
use crate::config::internal::HudiInternalConfig;
use crate::file_group::log_file::BlockType;
use crate::file_group::reader_v2::buffer::key_based::{
    overlay_partial_over_prior, pad_partial_to_target, schema_is_partial,
};
use crate::file_group::reader_v2::buffer::row_extraction::records_to_batch;
use crate::file_group::reader_v2::buffer::spillable_map::{SpillConfig, SpillableRecordMap};
use crate::file_group::reader_v2::buffered_record::{BufferedRecord, DeleteRecord, RecordPayload};
use crate::file_group::reader_v2::delete_context::DeleteContext;
use crate::file_group::reader_v2::reader_context::CONFIG_MERGE_TYPE;
use crate::file_group::reader_v2::record_merger::BufferedRecordMergerFactory;
use crate::file_group::reader_v2::resolver::resolve_reader_context;
use crate::schema::batch_evolution::project_batch_to_schema;
use crate::table::ReadOptions;
use crate::timeline::instant::{instant_time_sort_key, previous_instant_time};
use crate::timeline::selector::InstantRange;
use crate::timeline::util::parse_timeline_format;

impl FileGroupReader {
    /// Read a caller-planned full CDC split for one completed requested instant.
    ///
    /// Supplemental files may contain both images, only the before image, or
    /// only the key. The reader loads omitted images from the supplied slices.
    /// MOR inference walks the delta log against a spillable before-image map.
    /// Supply the physical table schema via [`Self::with_data_schema`] for a
    /// log-only image slice.
    ///
    /// # Example
    ///
    /// ```
    /// use futures::TryStreamExt;
    /// use hudi_core::cdc::CdcFileSplit;
    /// use hudi_core::file_group::reader::FileGroupReader;
    /// use hudi_core::table::ReadOptions;
    ///
    /// # async fn read_split(
    /// #     reader: &FileGroupReader,
    /// #     instant: &str,
    /// #     cdc_files: Vec<String>,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let split = CdcFileSplit::AsIs {
    ///     cdc_files,
    ///     before_file_slice: None,
    ///     after_file_slice: None,
    /// };
    /// let options = ReadOptions::new().with_batch_size(4096)?;
    /// let mut changes = reader.read_cdc_file_split_stream(instant, &split, &options).await?;
    /// while let Some(batch) = changes.try_next().await? {
    ///     assert_eq!(batch.rows.num_rows(), batch.operations.len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Invalid instants, unsupported CDC files, missing images, or incompatible
    /// schemas produce errors.
    pub async fn read_cdc_file_split_stream(
        &self,
        instant: &str,
        split: &CdcFileSplit,
        options: &ReadOptions,
    ) -> Result<BoxStream<'static, Result<ChangelogBatch>>> {
        crate::util::boxed(self.read_cdc_file_split_stream_inner(instant, split, options)).await
    }

    async fn read_cdc_file_split_stream_inner(
        &self,
        instant: &str,
        split: &CdcFileSplit,
        options: &ReadOptions,
    ) -> Result<BoxStream<'static, Result<ChangelogBatch>>> {
        options.refuse_connector_keys()?;
        let instant = parse_timeline_format(instant)?;
        let mut reader = self.clone();
        reader.hudi_configs = self.v2_reader_configs(options)?;
        let changes = match split {
            CdcFileSplit::BaseFileInsert(path) => with_kind(
                reader.changelog_base_stream(path, options).await?,
                reader.data_schema_override.clone(),
                Operation::Insert,
            ),
            CdcFileSplit::BaseFileDelete(slice) | CdcFileSplit::ReplaceCommit(slice) => {
                let batches = reader
                    .cdc_snapshot_reader(&previous_instant(&instant)?)
                    .read_file_slice_from_paths_stream(
                        slice.base_path(),
                        &slice.log_files,
                        &ReadOptions::new(),
                    )
                    .await?;
                with_kind(batches, None, Operation::Delete)
            }
            CdcFileSplit::AsIs {
                cdc_files,
                before_file_slice,
                after_file_slice,
            } => {
                let before = reader
                    .load_cdc_images(&previous_instant(&instant)?, before_file_slice.as_ref())
                    .await?;
                let after = reader
                    .load_cdc_images(&instant, after_file_slice.as_ref())
                    .await?;
                let schema = reader.data_schema_override.clone().or_else(|| {
                    after
                        .as_ref()
                        .or(before.as_ref())
                        .map(|image| image.rows.schema())
                });
                stream::iter(cdc_files.clone())
                    .then(move |path| {
                        let reader = reader.clone();
                        let instant = instant.clone();
                        async move { reader.read_supplemental_file(&path, &instant).await }
                    })
                    .try_flatten()
                    .map(move |batch| {
                        let batch = batch?;
                        let schema = schema
                            .clone()
                            .or_else(|| embedded_image_schema(&batch))
                            .ok_or_else(|| {
                                CoreError::Schema("CDC split has no row image schema".into())
                            })?;
                        // Embedded images can omit metadata carried by a snapshot.
                        let fields = schema
                            .fields()
                            .iter()
                            .map(|field| Arc::new(field.as_ref().clone().with_nullable(true)))
                            .collect::<Vec<_>>();
                        let schema =
                            Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
                        supplemental_changes(&batch, before.as_ref(), after.as_ref(), &schema)
                    })
                    .boxed()
            }
            CdcFileSplit::LogFile {
                before_file_slice,
                log_file,
            } => {
                reader
                    .read_cdc_delta(&instant, before_file_slice, log_file)
                    .await?
            }
        };
        self.finish_changelog(changes, options)
    }

    async fn read_cdc_delta(
        &self,
        instant: &str,
        before: &FileSlicePaths,
        path: &str,
    ) -> Result<BoxStream<'static, Result<ChangelogBatch>>> {
        let previous = self.cdc_snapshot_reader(&previous_instant(instant)?);
        let delta = self.cdc_snapshot_reader(instant);
        let range = delta.create_instant_range_for_log_file_scan()?;
        let range = InstantRange::exact_match([instant], range.timezone());
        let mut blocks = delta
            .changelog_log_blocks(&[path.to_owned()], range)
            .await?;
        let mut context =
            resolve_reader_context(&delta.hudi_configs, true, before.base_file.as_deref())?;
        let partition = std::path::Path::new(path)
            .parent()
            .map(|parent| parent.to_string_lossy().into_owned())
            .unwrap_or_default();
        context.rebuild_record_context(partition);
        let merger =
            BufferedRecordMergerFactory::create_with(&context.merge_mode, &context.table_config)?;
        let mut record_context = context.record_context;
        let spill = SpillConfig::from_config(&context.hoodie_reader_config)?;
        let mut images = SpillableRecordMap::with_config(spill.clone());
        let mut schema = if before.base_file.is_some() || !before.log_files.is_empty() {
            let mut batches = previous
                .read_file_slice_from_paths_stream(
                    before.base_path(),
                    &before.log_files,
                    &ReadOptions::new(),
                )
                .await?;
            while let Some(batch) = batches.try_next().await? {
                let batch = Arc::new(batch);
                let orderings = record_context.ordering_accessor(&batch)?;
                for (index, key) in record_context
                    .get_record_keys(&batch)?
                    .into_iter()
                    .enumerate()
                {
                    let record = BufferedRecord::new_batch_ref(
                        key.clone(),
                        batch.clone(),
                        index,
                        orderings.value_at(index),
                    );
                    images.insert(key, record)?;
                }
            }
            Some(
                previous
                    .resolved_data_schema(before.base_path(), &before.log_files)
                    .await?,
            )
        } else {
            delta.data_schema_override.clone()
        };
        if schema.is_none()
            && !record_context.ordering_field_names.is_empty()
            && blocks.iter().any(|block| block.is_delete_block())
        {
            // A new log-only group can start with a delete. Use the first
            // data batch's actual Arrow units even for that first delete.
            // The decoder reuses the loaded block in its original position.
            let decoder = delta.changelog_decoder();
            for block in blocks.iter_mut().filter(|b| is_data_block(&b.block_type)) {
                block.load_content(&decoder).await?;
                if let Some(batch) = block
                    .content
                    .as_records()
                    .and_then(|r| r.data_batches.first())
                {
                    schema = Some(batch.schema());
                    break;
                }
            }
        }
        if let Some(schema) = &schema {
            record_context.bind_ordering_units(schema);
        }
        let mut batches = delta.decode_changelog_blocks(blocks.into_iter().filter(|block| {
            is_data_block(&block.block_type) || block.block_type == BlockType::Delete
        }));
        // Flink's CDC iterator consumes a merged log-only split. Precombine
        // changes within the delta before comparing against the historical image.
        // Keep a separate key order because spill-map iteration is unordered.
        let mut records = SpillableRecordMap::with_config(spill);
        let mut ordered_keys = Vec::new();
        while let Some((block_type, batch)) = batches.try_next().await? {
            if block_type == BlockType::Delete {
                for (key, ordering_value) in
                    record_context.delete_batch_to_keys_with_ordering(&batch)?
                {
                    let prior = records.get(&key)?;
                    let delete = DeleteRecord {
                        record_key: key.clone(),
                        ordering_value,
                    };
                    if let Some(delete) = merger.delta_merge_delete(&delete, prior.as_ref())? {
                        if prior.is_none() {
                            ordered_keys.push(key.clone());
                        }
                        records.insert(
                            key,
                            BufferedRecord::new_delete(delete.record_key, delete.ordering_value),
                        )?;
                    }
                }
            } else {
                let table_schema = schema.get_or_insert_with(|| batch.schema());
                let deletes = DeleteContext::new(&context.table_config, table_schema)?
                    .with_reader_schema(batch.schema());
                for (key, incoming) in
                    record_context.batch_to_buffered_records(&Arc::new(batch), Some(&deletes))?
                {
                    let prior = records.get(&key)?;
                    if let Some(mut merged) = merger.delta_merge(&incoming, prior.as_ref())? {
                        if let Some(prior) = prior {
                            if !same_image(&prior, &merged) {
                                merged = overlay_cdc_record(merged, &prior, table_schema)?;
                            }
                        } else {
                            ordered_keys.push(key.clone());
                        }
                        records.insert(key, merged)?;
                    }
                }
            }
        }
        let Some(schema) = schema else {
            // A log-only split with no data schema or data rows cannot have a
            // before image to emit for its deletes.
            return Ok(stream::empty().boxed());
        };
        let batch_size = delta
            .hudi_configs
            .get_or_default(HudiReadConfig::StreamBatchSize)
            .into();
        Ok(stream::iter(ordered_keys)
            .chunks(batch_size)
            .map(move |keys| {
                let mut rows = Vec::new();
                let mut operations = Vec::new();
                for key in keys {
                    let row = records.remove(&key)?.ok_or_else(|| {
                        CoreError::ReadFileSliceError(format!(
                            "missing buffered CDC delta record for key '{key}'"
                        ))
                    })?;
                    let before = images.remove(&key)?;
                    match (row.is_delete(), before) {
                        (true, Some(before)) => {
                            // A delta tombstone removes the old image regardless
                            // of its ordering value relative to that image.
                            rows.push(before);
                            operations.push(Operation::Delete as u8);
                        }
                        (true, None) => {}
                        (false, Some(before)) => {
                            let merged = merger.final_merge(&before, &row)?;
                            if !same_image(&before, &merged) {
                                let merged = overlay_cdc_record(merged, &before, &schema)?;
                                rows.extend([before, merged]);
                                operations.extend([
                                    Operation::UpdateBefore as u8,
                                    Operation::UpdateAfter as u8,
                                ]);
                            }
                        }
                        (false, None) => {
                            let row = if let Some(record) = row.get_record()
                                && schema_is_partial(record.schema_ref(), &schema)
                            {
                                let image = pad_partial_to_target(&record, &schema)?;
                                BufferedRecord::new_data(key, image, row.ordering_value)
                            } else {
                                row
                            };
                            rows.push(row);
                            operations.push(Operation::Insert as u8);
                        }
                    }
                }
                Ok(ChangelogBatch {
                    rows: records_to_batch(rows, schema.clone())?,
                    operations: UInt8Array::from(operations),
                })
            })
            .boxed())
    }

    fn cdc_snapshot_reader(&self, instant: &str) -> Self {
        let mut options = self.hudi_configs.as_options();
        options.remove(HudiReadConfig::StartTimestamp.as_ref());
        options.remove(HudiReadConfig::UseReadOptimizedMode.as_ref());
        options.remove(CONFIG_MERGE_TYPE);
        options.remove(HudiInternalConfig::IncrementalInstantTimes.as_ref());
        options.remove(HudiInternalConfig::IncrementalWindowEnd.as_ref());
        options.insert(HudiReadConfig::EndTimestamp.as_ref().into(), instant.into());
        let mut reader = self.clone();
        reader.hudi_configs = Arc::new(HudiConfigs::new(options));
        // With concurrent writers, a commit after `instant` can have written the
        // slice's base file. Its rows still belong to the image.
        reader.whole_base_file = true;
        reader
    }

    async fn read_cdc_snapshot(&self, slice: &FileSlicePaths) -> Result<RecordBatch> {
        if slice.base_file.is_none() && slice.log_files.is_empty() {
            return Ok(RecordBatch::new_empty(MetaField::schema()));
        }
        self.read_file_slice_from_paths(slice.base_path(), &slice.log_files, &ReadOptions::new())
            .await
    }

    async fn load_cdc_images(
        &self,
        instant: &str,
        slice: Option<&FileSlicePaths>,
    ) -> Result<Option<KeyedImage>> {
        let Some(slice) = slice else {
            return Ok(None);
        };
        let rows = self
            .cdc_snapshot_reader(instant)
            .read_cdc_snapshot(slice)
            .await?;
        Ok(Some(KeyedImage::new(rows)?))
    }

    async fn read_supplemental_file(
        &self,
        path: &str,
        instant: &str,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        if path.ends_with(".cdc.parquet") {
            return self.changelog_base_stream(path, &ReadOptions::new()).await;
        }
        if !path.ends_with(".cdc") {
            return Err(CoreError::Unsupported(format!(
                "unsupported supplemental CDC file '{path}'"
            )));
        }
        let blocks = self.changelog_log_headers(&[path.to_owned()]).await?;
        let mut selected = Vec::new();
        for block in blocks {
            if block.block_type != BlockType::Command && block.instant_time()? == instant {
                if block.block_type != BlockType::CdcData {
                    return Err(CoreError::LogBlockError(format!(
                        "unexpected block {:?} in CDC file '{path}'",
                        block.block_type
                    )));
                }
                selected.push(block);
            }
        }
        Ok(self
            .decode_changelog_blocks(selected.into_iter())
            .map_ok(|(_, batch)| batch)
            .boxed())
    }
}

// V6 logs can be appended in place, so a before slice can name a file
// that now also holds the CDC instant's blocks.
fn previous_instant(instant: &str) -> Result<String> {
    previous_instant_time(&instant_time_sort_key(instant))
        .ok_or_else(|| CoreError::TimestampParsingError(format!("invalid CDC instant '{instant}'")))
}

fn with_kind(
    batches: BoxStream<'static, Result<RecordBatch>>,
    schema: Option<SchemaRef>,
    kind: Operation,
) -> BoxStream<'static, Result<ChangelogBatch>> {
    batches
        .try_filter(|batch| futures::future::ready(batch.num_rows() != 0))
        .map(move |batch| {
            let mut rows = batch?;
            if let Some(schema) = &schema {
                rows = project_batch_to_schema(&rows, schema)?;
            }
            let operations = UInt8Array::from(vec![kind as u8; rows.num_rows()]);
            Ok(ChangelogBatch { rows, operations })
        })
        .boxed()
}

struct KeyedImage {
    rows: RecordBatch,
    indices: HashMap<String, usize>,
}

impl KeyedImage {
    fn new(rows: RecordBatch) -> Result<Self> {
        let mut indices = HashMap::with_capacity(rows.num_rows());
        if rows.num_rows() > 0 {
            let keys = required_strings(&rows, MetaField::RecordKey.as_ref())?;
            for (index, key) in keys.iter().enumerate() {
                let key =
                    key.ok_or_else(|| CoreError::Schema("CDC image has null record key".into()))?;
                // Flink's image map overwrites earlier copies of a key.
                indices.insert(key.to_owned(), index);
            }
        }
        Ok(Self { rows, indices })
    }
}

fn required_strings<'a>(batch: &'a RecordBatch, column: &str) -> Result<&'a StringArray> {
    string_column(batch, column)?
        .ok_or_else(|| CoreError::Schema(format!("missing changelog column '{column}'")))
}

#[derive(Clone, Copy)]
struct Change {
    side: usize,
    row: usize,
    kind: Operation,
}

fn interleave_changes(images: &[RecordBatch; 2], changes: &[Change]) -> Result<ChangelogBatch> {
    let indices: Vec<_> = changes
        .iter()
        .map(|change| (change.side, change.row))
        .collect();
    let rows = interleave_record_batch(&[&images[0], &images[1]], &indices)?;
    let operations = UInt8Array::from_iter_values(changes.iter().map(|change| change.kind as u8));
    Ok(ChangelogBatch { rows, operations })
}

fn supplemental_changes(
    input: &RecordBatch,
    before: Option<&KeyedImage>,
    after: Option<&KeyedImage>,
    output_schema: &SchemaRef,
) -> Result<ChangelogBatch> {
    use Operation::{Delete, Insert, UpdateAfter, UpdateBefore};

    let ops = required_strings(input, "op")?;
    let mut indices = [Vec::new(), Vec::new()];
    let mut changes = Vec::with_capacity(input.num_rows());
    for (row, op) in ops.iter().enumerate() {
        let mut add = |side, kind| {
            let selected: &mut Vec<usize> = &mut indices[side];
            changes.push(Change {
                side,
                row: selected.len(),
                kind,
            });
            selected.push(row);
        };
        match op {
            Some("i") => add(1, Insert),
            Some("u") => {
                add(0, UpdateBefore);
                add(1, UpdateAfter);
            }
            Some("d") => add(0, Delete),
            _ => {
                return Err(CoreError::InvalidValue(format!(
                    "unknown Hudi CDC operation {op:?}"
                )));
            }
        }
    }
    let images = [
        supplemental_image(input, "before", before, &indices[0], output_schema)?,
        supplemental_image(input, "after", after, &indices[1], output_schema)?,
    ];
    interleave_changes(&images, &changes)
}

fn supplemental_image(
    input: &RecordBatch,
    name: &str,
    snapshot: Option<&KeyedImage>,
    selected: &[usize],
    output_schema: &SchemaRef,
) -> Result<RecordBatch> {
    if selected.is_empty() {
        return Ok(RecordBatch::new_empty(output_schema.clone()));
    }
    if let Some(array) = input.column_by_name(name) {
        let embedded = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| CoreError::Schema(format!("CDC '{name}' column must be a struct")))?;
        if selected.iter().any(|&row| embedded.is_null(row)) {
            return Err(CoreError::Schema(format!("missing CDC '{name}' image")));
        }
        let indices = indices_array(selected.iter().copied())?;
        let values = arrow_select::take::take(embedded, &indices, None)?;
        let values = arrow_array::cast::as_struct_array(&values);
        let rows = RecordBatch::try_new(
            Arc::new(Schema::new(values.fields().clone())),
            values.columns().to_vec(),
        )?;
        return project_batch_to_schema(&rows, output_schema);
    }

    let snapshot = snapshot
        .ok_or_else(|| CoreError::Schema(format!("CDC split requires a '{name}' file slice")))?;
    let keys = required_strings(input, "record_key")?;
    let indices = selected
        .iter()
        .map(|&row| {
            let key = (!keys.is_null(row)).then(|| keys.value(row));
            key.and_then(|key| snapshot.indices.get(key).copied())
                .ok_or_else(|| {
                    CoreError::Schema(format!("CDC '{name}' slice has no image for key {key:?}"))
                })
        })
        .collect::<Result<Vec<_>>>()?;
    let rows = take_record_batch(&snapshot.rows, &indices_array(indices)?)?;
    project_batch_to_schema(&rows, output_schema)
}

fn indices_array(indices: impl IntoIterator<Item = usize>) -> Result<UInt32Array> {
    let indices = indices
        .into_iter()
        .map(u32::try_from)
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|err| {
            CoreError::InvalidValue(format!(
                "CDC split has too many rows for Arrow selection: {err}"
            ))
        })?;
    Ok(UInt32Array::from(indices))
}

fn embedded_image_schema(batch: &RecordBatch) -> Option<SchemaRef> {
    ["after", "before"].into_iter().find_map(|name| {
        let values = batch
            .column_by_name(name)?
            .as_any()
            .downcast_ref::<StructArray>()?;
        Some(Arc::new(Schema::new(values.fields().clone())))
    })
}

fn overlay_cdc_record(
    record: BufferedRecord,
    prior: &BufferedRecord,
    schema: &SchemaRef,
) -> Result<BufferedRecord> {
    if let (Some(row), Some(prior)) = (record.get_record(), prior.get_record())
        && schema_is_partial(row.schema_ref(), schema)
    {
        let image = overlay_partial_over_prior(&row, &prior, schema)?;
        return Ok(BufferedRecord::new_data(
            record.record_key,
            image,
            record.ordering_value,
        ));
    }
    Ok(record)
}

fn same_image(left: &BufferedRecord, right: &BufferedRecord) -> bool {
    match (&left.payload, &right.payload) {
        (
            RecordPayload::BatchRef {
                batch: a,
                row_idx: x,
            },
            RecordPayload::BatchRef {
                batch: b,
                row_idx: y,
            },
        ) => Arc::ptr_eq(a, b) && x == y,
        (RecordPayload::Owned(a), RecordPayload::Owned(b)) => a
            .columns()
            .iter()
            .zip(b.columns())
            .all(|(a, b)| Arc::ptr_eq(a, b)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_previous_instant_of_14_digits_has_17_digits() {
        assert_eq!(
            previous_instant("20250101000000").unwrap(),
            "20241231235959999"
        );
    }

    #[test]
    fn test_previous_instant_rejects_a_time_that_is_not_a_date() {
        assert!(matches!(
            previous_instant("00000000000001"),
            Err(CoreError::TimestampParsingError(_))
        ));
    }
}
