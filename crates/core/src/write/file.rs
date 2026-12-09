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
//! File encoders for engines that own output paths and commit publication.

use std::collections::HashMap;

use arrow_array::RecordBatch;
use parquet::file::properties::WriterProperties;

use crate::Result;
use crate::bloom::BloomFilterConfig;
use crate::error::CoreError;
use crate::file_group::log_file::writer::LogFileWriter;
use crate::file_group::log_file::{BlockMetadataKey, BlockType};
use crate::metadata::table::column_stats::ColumnRangeStats;
use crate::write::append::write_parquet_bytes_with_props;

/// One encoded Parquet base file or Parquet data log block.
#[non_exhaustive]
#[derive(Debug)]
pub struct EncodedFile {
    /// Bytes to write to a base file or append to a log file.
    pub bytes: Vec<u8>,
    /// Number of rows encoded.
    pub num_records: usize,
    /// Footer column ranges, when requested.
    pub column_ranges: Option<Vec<ColumnRangeStats>>,
}

/// Encodes one Parquet base file from Arrow batches with a common physical schema.
///
/// Supply any Hudi metadata columns required by the table in the input batches.
/// The caller writes the returned bytes and records the file in the commit.
///
/// # Errors
///
/// Returns an error for an empty batch list or if Parquet encoding fails.
pub async fn encode_parquet_base_file(
    batches: Vec<RecordBatch>,
    properties: WriterProperties,
    collect_column_ranges: bool,
) -> Result<EncodedFile> {
    encode_parquet(properties, None, batches, collect_column_ranges).await
}

/// Encodes one Hudi Parquet data log block for an already assigned instant.
///
/// Supply the physical Arrow batches, including any required Hudi metadata columns,
/// and the corresponding Avro schema as JSON. The caller chooses the log file,
/// appends the block, and publishes the instant.
///
/// # Errors
///
/// Returns an error for an empty batch list or if encoding fails.
pub async fn encode_parquet_log_block(
    batches: Vec<RecordBatch>,
    properties: WriterProperties,
    instant: String,
    schema_json: String,
    collect_column_ranges: bool,
) -> Result<EncodedFile> {
    let mut encoded = encode_parquet(properties, None, batches, collect_column_ranges).await?;
    encoded.bytes = tokio::task::spawn_blocking(move || {
        LogFileWriter::write_log_block(
            BlockType::ParquetData,
            HashMap::from([
                (BlockMetadataKey::InstantTime, instant),
                (BlockMetadataKey::Schema, schema_json),
            ]),
            &encoded.bytes,
        )
    })
    .await
    .map_err(|e| CoreError::Write(format!("log block encoding task failed: {e}")))?;
    Ok(encoded)
}

pub(crate) async fn encode_parquet(
    properties: WriterProperties,
    bloom: Option<BloomFilterConfig>,
    batches: Vec<RecordBatch>,
    collect_column_ranges: bool,
) -> Result<EncodedFile> {
    let num_records = batches.iter().map(RecordBatch::num_rows).sum();
    let (bytes, column_ranges) =
        write_parquet_bytes_with_props(properties, bloom, batches, collect_column_ranges).await?;
    Ok(EncodedFile {
        bytes,
        num_records,
        column_ranges,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int32Array};
    use bytes::Bytes;
    use object_store::memory::InMemory;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use url::Url;

    use super::*;
    use crate::config::HudiConfigs;
    use crate::config::util::empty_options;
    use crate::file_group::log_file::log_block::LogBlockContent;
    use crate::file_group::log_file::reader::LogFileReader;
    use crate::storage::Storage;
    use crate::timeline::selector::InstantRange;

    fn batch() -> RecordBatch {
        RecordBatch::try_from_iter([(
            "value",
            Arc::new(Int32Array::from(vec![Some(2), None, Some(5)])) as ArrayRef,
        )])
        .unwrap()
    }

    #[tokio::test]
    async fn test_encode_parquet_base_file_returns_rows_and_footer_statistics() -> Result<()> {
        let batch = batch();
        let encoded =
            encode_parquet_base_file(vec![batch.clone()], WriterProperties::default(), true)
                .await?;
        assert_eq!(encoded.num_records, 3);
        let ranges = encoded.column_ranges.unwrap();
        assert_eq!(ranges[0].column_name, "value");
        assert_eq!(ranges[0].null_count, 1);
        let mut reader =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(encoded.bytes))?.build()?;
        assert_eq!(reader.next().unwrap()?, batch);
        assert!(reader.next().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_encode_parquet_log_block_uses_caller_instant() -> Result<()> {
        let instant = "20260807223530452";
        let batch = batch();
        let encoded = encode_parquet_log_block(
            vec![batch.clone()],
            WriterProperties::default(),
            instant.to_owned(),
            r#"{"type":"record","name":"Test","fields":[{"name":"value","type":["null","int"]}]}"#
                .to_owned(),
            false,
        )
        .await?;
        assert_eq!(encoded.num_records, 3);
        assert!(encoded.column_ranges.is_none());

        let hudi_configs = Arc::new(HudiConfigs::new(empty_options()));
        let storage = Storage::new_with_object_store(
            Url::parse("engine://bucket/warehouse").unwrap(),
            Arc::new(InMemory::new()),
            hudi_configs.clone(),
        );
        let path = ".group_20260807223530452.log.1_0-1-1";
        storage.put_file(path, encoded.bytes).await?;
        let mut reader = LogFileReader::new(hudi_configs, storage, path).await?;
        let blocks = reader
            .read_all_blocks(&InstantRange::up_to(instant, "UTC"))
            .await?;
        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].block_type, BlockType::ParquetData);
        assert_eq!(blocks[0].header[&BlockMetadataKey::InstantTime], instant);
        let LogBlockContent::Records(records) = &blocks[0].content else {
            panic!("expected a Parquet data block");
        };
        assert_eq!(records.concat_data_batches(batch.schema())?, batch);
        Ok(())
    }

    #[tokio::test]
    async fn test_encode_parquet_base_file_rejects_missing_batches() {
        assert!(
            encode_parquet_base_file(Vec::new(), WriterProperties::default(), false)
                .await
                .is_err()
        );
    }
}
