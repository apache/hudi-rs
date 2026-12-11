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
    ChangelogBatch, ChangelogFileSlice, ChangelogKind, CoreError, FileGroupReader, HudiReadConfig,
    MetaField, Result, string_column, validate_output,
};
use crate::config::HudiConfigs;
use crate::config::internal::HudiInternalConfig;
use crate::file_group::log_file::BlockType;
use crate::file_group::reader_v2::reader_context::CONFIG_MERGE_TYPE;
use crate::schema::batch_evolution::project_batch_to_schema;
use crate::table::ReadOptions;
use crate::timeline::util::parse_timeline_format;

/// A CDC split for one completed instant, as selected from Hudi commit metadata.
#[derive(Clone, Debug)]
pub enum CdcFileSplit {
    /// A base file consisting entirely of inserts.
    BaseFileInsert(String),
    /// A slice removed by a delete or replace commit.
    FileSliceDelete(ChangelogFileSlice),
    /// Supplemental CDC files. The caller supplies snapshots for omitted images.
    Supplemental {
        /// Inline `.cdc` logs or standalone `.cdc.parquet` files in scan order.
        files: Vec<String>,
        /// Image source for `OP_KEY_ONLY`.
        before: Option<ChangelogFileSlice>,
        /// Image source for `OP_KEY_ONLY` or `DATA_BEFORE`.
        after: Option<ChangelogFileSlice>,
    },
    /// A MOR change inferred from a delta and its preceding slice.
    LogChanges {
        /// Slice immediately before the delta. Empty for a new log-only group.
        before: ChangelogFileSlice,
        /// The delta log for the selected instant, relative to the table.
        log_file: String,
    },
}

impl FileGroupReader {
    /// Read a caller-planned full CDC split for one completed requested instant.
    ///
    /// Supplemental files may contain both images, only the before image, or
    /// only the key. The reader loads missing images from the supplied slices.
    /// A MOR inference split reuses the ordinary merger on both sides of the
    /// delta. Inferred and missing images are held for one file group at a time.
    /// Supply the physical table schema via [`Self::with_data_schema`] when a
    /// referenced slice is log-only.
    /// An engine can consume this stream for each split in a bounded window or
    /// repeat it as new committed splits arrive.
    ///
    /// # Example
    ///
    /// ```
    /// use arrow_schema::SchemaRef;
    /// use futures::TryStreamExt;
    /// use hudi_core::file_group::reader::{CdcFileSplit, FileGroupReader};
    ///
    /// # async fn read_split(
    /// #     reader: &FileGroupReader,
    /// #     instant: &str,
    /// #     files: Vec<String>,
    /// #     schema: SchemaRef,
    /// # ) -> Result<(), Box<dyn std::error::Error>> {
    /// let split = CdcFileSplit::Supplemental {
    ///     files,    // DATA_BEFORE_AFTER files already contain both images.
    ///     before: None,
    ///     after: None,
    /// };
    /// let mut changes = reader.read_cdc_file_split(instant, split, schema).await?;
    /// while let Some(batch) = changes.try_next().await? {
    ///     assert_eq!(batch.rows.num_rows(), batch.kinds.len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Invalid instants, unsupported CDC files, missing images, or incompatible
    /// schemas produce errors.
    pub async fn read_cdc_file_split(
        &self,
        instant: &str,
        split: CdcFileSplit,
        output_schema: SchemaRef,
    ) -> Result<BoxStream<'static, Result<ChangelogBatch>>> {
        validate_output(&output_schema)?;
        let instant = parse_timeline_format(instant)?;
        match split {
            CdcFileSplit::BaseFileInsert(path) => Ok(with_kind(
                self.changelog_base_stream(&path).await?,
                output_schema,
                ChangelogKind::Insert,
            )),
            CdcFileSplit::FileSliceDelete(slice) => {
                let batches = self
                    .cdc_snapshot_reader(&previous_instant(&instant)?)
                    .read_file_slice_from_paths_stream(
                        slice.base_path(),
                        &slice.log_files,
                        &ReadOptions::new(),
                    )
                    .await?;
                Ok(with_kind(batches, output_schema, ChangelogKind::Delete))
            }
            CdcFileSplit::Supplemental {
                files,
                before,
                after,
            } => {
                let before = self
                    .load_cdc_images(
                        &previous_instant(&instant)?,
                        before.as_ref(),
                        &output_schema,
                    )
                    .await?;
                let after = self
                    .load_cdc_images(&instant, after.as_ref(), &output_schema)
                    .await?;
                let reader = self.clone();
                let input = stream::iter(files)
                    .then(move |path| {
                        let reader = reader.clone();
                        let instant = instant.clone();
                        async move { reader.read_supplemental_file(&path, &instant).await }
                    })
                    .try_flatten();
                Ok(input
                    .map(move |batch| {
                        supplemental_changes(
                            &batch?,
                            before.as_ref(),
                            after.as_ref(),
                            &output_schema,
                        )
                    })
                    .boxed())
            }
            CdcFileSplit::LogChanges { before, log_file } => {
                let mut after = before.clone();
                if !after.log_files.contains(&log_file) {
                    after.log_files.push(log_file);
                }
                let before = self
                    .cdc_snapshot_reader(&previous_instant(&instant)?)
                    .read_cdc_snapshot(&before)
                    .await?;
                let after = self
                    .cdc_snapshot_reader(&instant)
                    .read_cdc_snapshot(&after)
                    .await?;
                let batch_size: usize = self
                    .hudi_configs
                    .get_or_default(HudiReadConfig::StreamBatchSize)
                    .into();
                let (images, changes) = inferred_changes(before, after, &output_schema)?;
                let batches =
                    stream::iter((0..changes.len()).step_by(batch_size)).map(move |start| {
                        let end = changes.len().min(start + batch_size);
                        interleave_changes(&images, &changes[start..end])
                    });
                Ok(batches.boxed())
            }
        }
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
        reader
    }

    async fn read_cdc_snapshot(&self, slice: &ChangelogFileSlice) -> Result<RecordBatch> {
        if slice.base_file.is_none() && slice.log_files.is_empty() {
            return Ok(RecordBatch::new_empty(MetaField::schema()));
        }
        self.read_file_slice_from_paths(slice.base_path(), &slice.log_files, &ReadOptions::new())
            .await
    }

    async fn load_cdc_images(
        &self,
        instant: &str,
        slice: Option<&ChangelogFileSlice>,
        output_schema: &SchemaRef,
    ) -> Result<Option<KeyedImage>> {
        let Some(slice) = slice else {
            return Ok(None);
        };
        let rows = self
            .cdc_snapshot_reader(instant)
            .read_cdc_snapshot(slice)
            .await?;
        Ok(Some(KeyedImage::new(rows, output_schema)?))
    }

    async fn read_supplemental_file(
        &self,
        path: &str,
        instant: &str,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        if path.ends_with(".cdc.parquet") {
            return self.changelog_base_stream(path).await;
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
        Ok(self.decode_changelog_blocks(selected.into_iter(), true))
    }
}

// V6 logs can be appended in place, so a before slice can name a file
// that now also holds the CDC instant's blocks.
fn previous_instant(instant: &str) -> Result<String> {
    let format = if instant.len() == 14 {
        "%Y%m%d%H%M%S"
    } else {
        "%Y%m%d%H%M%S%3f"
    };
    let time = chrono::NaiveDateTime::parse_from_str(instant, format).map_err(|err| {
        CoreError::TimestampParsingError(format!("invalid CDC instant '{instant}': {err}"))
    })?;
    let previous = time
        .checked_sub_signed(chrono::TimeDelta::milliseconds(1))
        .ok_or_else(|| {
            CoreError::TimestampParsingError(format!("no instant precedes '{instant}'"))
        })?;
    Ok(previous.format("%Y%m%d%H%M%S%3f").to_string())
}

fn with_kind(
    batches: BoxStream<'static, Result<RecordBatch>>,
    schema: SchemaRef,
    kind: ChangelogKind,
) -> BoxStream<'static, Result<ChangelogBatch>> {
    batches
        .try_filter(|batch| futures::future::ready(batch.num_rows() != 0))
        .map(move |batch| {
            let rows = project_batch_to_schema(&batch?, &schema)?;
            let kinds = UInt8Array::from(vec![kind as u8; rows.num_rows()]);
            Ok(ChangelogBatch { rows, kinds })
        })
        .boxed()
}

struct KeyedImage {
    rows: RecordBatch,
    indices: HashMap<String, usize>,
}

impl KeyedImage {
    fn new(rows: RecordBatch, output_schema: &SchemaRef) -> Result<Self> {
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
        let rows = if rows.num_rows() == 0 {
            RecordBatch::new_empty(output_schema.clone())
        } else {
            project_batch_to_schema(&rows, output_schema)?
        };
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
    kind: ChangelogKind,
}

fn interleave_changes(images: &[RecordBatch; 2], changes: &[Change]) -> Result<ChangelogBatch> {
    let indices: Vec<_> = changes
        .iter()
        .map(|change| (change.side, change.row))
        .collect();
    let rows = interleave_record_batch(&[&images[0], &images[1]], &indices)?;
    let kinds = UInt8Array::from_iter_values(changes.iter().map(|change| change.kind as u8));
    Ok(ChangelogBatch { rows, kinds })
}

fn supplemental_changes(
    input: &RecordBatch,
    before: Option<&KeyedImage>,
    after: Option<&KeyedImage>,
    output_schema: &SchemaRef,
) -> Result<ChangelogBatch> {
    use ChangelogKind::{Delete, Insert, UpdateAfter, UpdateBefore};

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
    Ok(take_record_batch(&snapshot.rows, &indices_array(indices)?)?)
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

fn inferred_changes(
    before: RecordBatch,
    after: RecordBatch,
    output_schema: &SchemaRef,
) -> Result<([RecordBatch; 2], Vec<Change>)> {
    let before_image = KeyedImage::new(before.clone(), output_schema)?;
    let after_image = KeyedImage::new(after.clone(), output_schema)?;
    let mut changes = Vec::new();
    if after.num_rows() > 0 {
        let keys = required_strings(&after, MetaField::RecordKey.as_ref())?;
        let commit = MetaField::CommitTime.as_ref();
        let seqno = MetaField::CommitSeqno.as_ref();
        let lineage = [
            (before.column_by_name(commit), after.column_by_name(commit)),
            (before.column_by_name(seqno), after.column_by_name(seqno)),
        ];
        for (row, key) in keys.iter().flatten().enumerate() {
            if after_image.indices.get(key) != Some(&row) {
                continue;
            }
            if let Some(&old) = before_image.indices.get(key) {
                if before_image.rows.slice(old, 1) == after_image.rows.slice(row, 1)
                    && lineage.iter().all(|(old_col, new_col)| {
                        old_col
                            .zip(*new_col)
                            .is_none_or(|(a, b)| a.slice(old, 1) == b.slice(row, 1))
                    })
                {
                    continue;
                }
                changes.push(Change {
                    side: 0,
                    row: old,
                    kind: ChangelogKind::UpdateBefore,
                });
                changes.push(Change {
                    side: 1,
                    row,
                    kind: ChangelogKind::UpdateAfter,
                });
            } else {
                changes.push(Change {
                    side: 1,
                    row,
                    kind: ChangelogKind::Insert,
                });
            }
        }
    }
    if before.num_rows() > 0 {
        let keys = required_strings(&before, MetaField::RecordKey.as_ref())?;
        for (row, key) in keys.iter().flatten().enumerate() {
            if before_image.indices.get(key) == Some(&row) && !after_image.indices.contains_key(key)
            {
                changes.push(Change {
                    side: 0,
                    row,
                    kind: ChangelogKind::Delete,
                });
            }
        }
    }
    Ok(([before_image.rows, after_image.rows], changes))
}
