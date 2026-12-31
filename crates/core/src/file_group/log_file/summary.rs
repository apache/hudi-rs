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
//! Describes the blocks of a log file without decoding its data records.

use crate::Result;
use crate::error::CoreError;
use crate::file_group::log_file::content::{Decoder, parquet_row_count};
use crate::file_group::log_file::log_block::{
    BlockMetadataKey, BlockType, DeferredContent, LogBlock, LogBlockVersion,
};
use crate::hfile::trailer::{HFileTrailer, TRAILER_SIZE};
use arrow_array::Array;
use bytes::Bytes;
use parquet::errors::ParquetError;
use parquet::file::metadata::ParquetMetaDataReader;
use std::collections::HashMap;

/// How much of a Parquet block's tail to read first when looking for its footer.
const PARQUET_FOOTER_PREFETCH_SIZE: u64 = 64 * 1024;

/// Size of the length field that precedes a block's content.
const CONTENT_LENGTH_FIELD_SIZE: u64 = 8;

/// What one block of a log file holds, as returned by
/// [`FileGroupReader::read_log_blocks`](crate::file_group::reader::FileGroupReader::read_log_blocks).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogBlockSummary {
    /// The kind of block. A span that is not a well-formed block is reported as
    /// [`BlockType::Corrupted`].
    pub block_type: BlockType,
    /// Byte offset in the log file where the block starts.
    pub offset: u64,
    /// Bytes from the start of the block to the start of the next one, or to the
    /// end of the file. A file that ends partway through a block's magic marker
    /// ends with the block before it, which leaves those few bytes out, as Java
    /// reads such a file too.
    pub size: u64,
    /// How many records the block declares: rows of a data block, deleted keys
    /// of a delete block, and zero for a command block. Records are not decoded
    /// to count them, except for a delete block.
    ///
    /// `None` for a corrupt block, and for a block whose content is in a version
    /// this crate cannot count, such as the delete blocks of Hudi 0.13 and earlier.
    pub record_count: Option<u64>,
    /// The block's header. Empty for a corrupt block.
    pub header: HashMap<BlockMetadataKey, String>,
    /// The block's footer.
    pub footer: HashMap<BlockMetadataKey, String>,
}

impl LogBlockSummary {
    /// The instant that wrote the block, if its header says.
    #[must_use]
    pub fn instant_time(&self) -> Option<&str> {
        self.header
            .get(&BlockMetadataKey::InstantTime)
            .map(String::as_str)
    }

    /// The instant a rollback block rolls back, if its header says.
    #[must_use]
    pub fn target_instant_time(&self) -> Option<&str> {
        self.header
            .get(&BlockMetadataKey::TargetInstantTime)
            .map(String::as_str)
    }
}

/// Count the records of a block that was read headers-only.
///
/// Data blocks say how many records they hold at a fixed place in their content,
/// so only that part is read. A delete block does not, so it is decoded.
pub(crate) async fn count_records(block: &LogBlock) -> Result<Option<u64>> {
    match block.block_type {
        BlockType::Corrupted => Ok(None),
        BlockType::Command => {
            check_command_block_is_empty(block)?;
            Ok(Some(0))
        }
        BlockType::AvroData | BlockType::CdcData => {
            match read_content_version(block).await? {
                Some(LogBlockVersion::V1 | LogBlockVersion::V2 | LogBlockVersion::V3) => {}
                _ => return Ok(None),
            }
            let bytes = read_payload(block, 4, 4).await?;
            let declared = u64::from(be_u32(&bytes)?);
            // After the version and the count, each record takes a four-byte
            // length at least.
            let most = payload_length(block)?.saturating_sub(8) / 4;
            if declared > most {
                return Err(CoreError::LogBlockError(format!(
                    "{:?} block declares {declared} records but its content holds at most {most}",
                    block.block_type
                )));
            }
            Ok(Some(declared))
        }
        BlockType::HfileData => {
            let len = payload_length(block)?;
            if len == 0 {
                return Ok(Some(0));
            }
            let trailer_size = (TRAILER_SIZE as u64).min(len);
            let tail = read_payload(block, len - trailer_size, trailer_size).await?;
            let trailer = HFileTrailer::read(&tail).map_err(|e| CoreError::HFile(e.to_string()))?;
            Ok(Some(trailer.entry_count))
        }
        BlockType::ParquetData => count_parquet_rows(block).await.map(Some),
        BlockType::Delete => {
            if read_content_version(block).await? != Some(LogBlockVersion::V3) {
                return Ok(None);
            }
            let payload = read_payload(block, 0, payload_length(block)?).await?;
            let records = Decoder::decode_delete_list(payload.as_ref())?;
            Ok(Some(records.len() as u64))
        }
    }
}

/// A command block is all header. One with content is a data block whose type is
/// damaged, so reading past it would hide its records.
pub(crate) fn check_command_block_is_empty(block: &LogBlock) -> Result<()> {
    match payload_length(block)? {
        0 => Ok(()),
        length => Err(CoreError::LogBlockError(format!(
            "Command block has {length} bytes of content"
        ))),
    }
}

async fn count_parquet_rows(block: &LogBlock) -> Result<u64> {
    let len = payload_length(block)?;
    let mut tail_len = PARQUET_FOOTER_PREFETCH_SIZE.min(len);
    let mut reader = ParquetMetaDataReader::new();
    loop {
        let tail = read_payload(block, len - tail_len, tail_len).await?;
        match reader.try_parse_sized(&tail, len) {
            Ok(()) => break,
            // `try_parse_sized` asks for more only while the tail is shorter than
            // the content, and never for more than the content, so this ends.
            Err(ParquetError::NeedMoreData(needed)) if needed as u64 > tail_len => {
                tail_len = needed as u64;
            }
            Err(e) => return Err(e.into()),
        }
    }
    parquet_row_count(&reader.finish()?)
}

/// The version an Avro, CDC or delete block's content starts with, or `None` for
/// one this crate does not know.
async fn read_content_version(block: &LogBlock) -> Result<Option<LogBlockVersion>> {
    let bytes = read_payload(block, 0, 4).await?;
    Ok(LogBlockVersion::try_from(be_u32(&bytes)?).ok())
}

fn be_u32(bytes: &[u8]) -> Result<u32> {
    let bytes: [u8; 4] = bytes.try_into().map_err(|_| {
        CoreError::LogBlockError(format!("expected 4 bytes, found {}", bytes.len()))
    })?;
    Ok(u32::from_be_bytes(bytes))
}

/// Where the block's payload starts in the block's content range, which leads
/// with the content length in every format version that has one.
fn payload_start(block: &LogBlock) -> u64 {
    if block.format_version.has_content_length() {
        CONTENT_LENGTH_FIELD_SIZE
    } else {
        0
    }
}

fn payload_length(block: &LogBlock) -> Result<u64> {
    let location = &deferred(block)?.location;
    location
        .content_length
        .checked_sub(payload_start(block))
        .ok_or_else(|| {
            CoreError::LogBlockError(format!(
                "content at offset {} is {} bytes, shorter than its length field",
                location.content_position, location.content_length
            ))
        })
}

fn deferred(block: &LogBlock) -> Result<&DeferredContent> {
    block.deferred_content.as_ref().ok_or_else(|| {
        CoreError::LogBlockError(
            "Cannot count the records of a block that was not read headers-only".to_string(),
        )
    })
}

/// Read `len` bytes of the block's payload from `start`, from the bytes the
/// header walk kept when they cover the range and from storage otherwise.
async fn read_payload(block: &LogBlock, start: u64, len: u64) -> Result<Bytes> {
    let payload_len = payload_length(block)?;
    if start.checked_add(len).is_none_or(|end| end > payload_len) {
        return Err(CoreError::LogBlockError(format!(
            "{:?} block content is {payload_len} bytes, too short to read {len} at {start}",
            block.block_type
        )));
    }
    deferred(block)?
        .read_range(
            block.resident_content.as_ref(),
            payload_start(block) + start,
            len,
        )
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HudiConfigs;
    use crate::config::table::HudiTableConfig;
    use crate::file_group::log_file::log_block::LogBlockContent;
    use crate::file_group::log_file::log_format::{LogFormatVersion, MAGIC};
    use crate::file_group::log_file::reader::LogFileReader;
    use crate::storage::Storage;
    use crate::storage::counting::{CountingObjectStore, RequestCounts};
    use crate::storage::reader::CONFIG_DFS_BUFFER_MAX_SIZE;
    use crate::storage::util::parse_uri;
    use crate::timeline::selector::InstantRange;
    use object_store::local::LocalFileSystem;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    const AVRO: &str = "valid_log_avro_data/.ff32ab89-5ad0-4968-83b4-89a34c95d32f-0_20250316025816068.log.1_0-54-122";
    const PARQUET: &str = "valid_log_parquet_data/.ee2ace10-7667-40f5-9848-0a144b5ea064-0_20250113230302428.log.1_0-188-387";
    const DELETE: &str =
        "valid_log_delete/.6d3d1d6e-2298-4080-a0c1-494877d6f40a-0_20250618054711154.log.1_0-26-85";
    const ROLLBACK: &str =
        "valid_log_rollback/.0712b9f9-d2d5-4cae-bcf4-8fd7146af503-0_20250126040823628.log.2_1-0-1";
    const HFILE: &str =
        "metadata_bloom_filters_slice/.bloom-filters-0000-0_20260830093352285.log.1_0-109-277";

    fn fixture(path: &str) -> PathBuf {
        let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let root = if path == HFILE {
            crate_dir.join("../test/data")
        } else {
            crate_dir.join("tests/data/log_files")
        };
        root.join(path).canonicalize().unwrap()
    }

    fn open_storage(file: &Path, window: &str) -> (Arc<Storage>, Arc<RequestCounts>) {
        let base_url = parse_uri(file.parent().unwrap().to_str().unwrap()).unwrap();
        let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
        let configs = Arc::new(HudiConfigs::new([
            (HudiTableConfig::BasePath.as_ref(), base_url.as_str()),
            (CONFIG_DFS_BUFFER_MAX_SIZE, window),
        ]));
        (
            Storage::new_with_object_store(base_url, store, configs),
            counts,
        )
    }

    async fn summarize(file: &Path, window: &str) -> Result<(Vec<LogBlockSummary>, usize)> {
        let (storage, counts) = open_storage(file, window);
        let name = file.file_name().unwrap().to_str().unwrap();
        let summaries = LogFileReader::new_streaming(Arc::new(HudiConfigs::empty()), storage, name)
            .await?
            .read_block_summaries()
            .await?;
        Ok((summaries, counts.bytes_read()))
    }

    fn write_temp(bytes: &[u8]) -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(".f1-0_20250101000000000.log.1_0-1-1");
        std::fs::write(&file, bytes).unwrap();
        (dir, file)
    }

    /// A headers-only block over `payload`, held in memory.
    fn block_of(block_type: BlockType, payload: &[u8]) -> LogBlock {
        use crate::file_group::log_file::log_block::LogBlockContentLocation;
        use crate::storage::reader::LogBlockFetcher;

        let mut content = (payload.len() as u64).to_be_bytes().to_vec();
        content.extend_from_slice(payload);
        let mut block = LogBlock::new(
            LogFormatVersion::V1,
            block_type,
            HashMap::new(),
            LogBlockContent::Empty,
            HashMap::new(),
        );
        block.deferred_content = Some(DeferredContent {
            location: LogBlockContentLocation {
                content_position: 0,
                content_length: content.len() as u64,
            },
            fetcher: LogBlockFetcher::new(
                Arc::new(object_store::memory::InMemory::new()),
                object_store::path::Path::from("unread"),
            ),
        });
        block.resident_content = Some(Bytes::from(content));
        block
    }

    /// The count read from each block's content is the number of records the
    /// block decodes to, whether the content is in the fetch window or not.
    #[tokio::test]
    async fn test_record_count_matches_decoded_records_for_every_block_type() -> Result<()> {
        for (path, block_type) in [
            (AVRO, BlockType::AvroData),
            (PARQUET, BlockType::ParquetData),
            (HFILE, BlockType::HfileData),
            (DELETE, BlockType::Delete),
            (ROLLBACK, BlockType::Command),
        ] {
            let file = fixture(path);
            let (storage, _) = open_storage(&file, "16777216");
            let name = file.file_name().unwrap().to_str().unwrap();
            let decoded = LogFileReader::new(Arc::new(HudiConfigs::empty()), storage, name)
                .await?
                .read_all_blocks(&InstantRange::up_to("99991231235959999", "utc"))
                .await?;
            let expected: Vec<_> = decoded
                .iter()
                .map(|block| {
                    let rows = match &block.content {
                        LogBlockContent::Records(b) => b.num_data_rows() + b.num_delete_rows(),
                        LogBlockContent::HFileRecords(records) => records.len(),
                        LogBlockContent::Empty => 0,
                    };
                    (block.block_type.clone(), Some(rows as u64), &block.header)
                })
                .collect();
            assert!(
                expected.iter().all(|(found, rows, _)| *found == block_type
                    && (*rows > Some(0) || block_type == BlockType::Command)),
                "{path} must hold {block_type:?} blocks with records"
            );

            for window in ["16777216", "64"] {
                let (summaries, _) = summarize(&file, window).await?;
                let actual: Vec<_> = summaries
                    .iter()
                    .map(|s| (s.block_type.clone(), s.record_count, &s.header))
                    .collect();
                assert_eq!(actual, expected, "{path}, window {window}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_blocks_cover_the_file_and_name_their_instants() -> Result<()> {
        let mut bytes = std::fs::read(fixture(AVRO)).unwrap();
        let avro_size = bytes.len() as u64;
        bytes.extend(std::fs::read(fixture(ROLLBACK)).unwrap());
        let (_dir, file) = write_temp(&bytes);

        let (blocks, _) = summarize(&file, "16777216").await?;

        let mut next = 0;
        for block in &blocks {
            assert_eq!(block.offset, next);
            next += block.size;
        }
        assert_eq!(next, bytes.len() as u64);

        assert_eq!(blocks[0].instant_time(), Some("20250316025828811"));
        assert_eq!(blocks[0].target_instant_time(), None);
        let rollback = blocks.last().unwrap();
        assert!(rollback.offset >= avro_size);
        assert_eq!(rollback.block_type, BlockType::Command);
        assert_eq!(rollback.record_count, Some(0));
        assert!(rollback.target_instant_time().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn test_corrupt_block_is_reported_with_its_span() -> Result<()> {
        let good = std::fs::read(fixture(AVRO)).unwrap();
        let mut bytes = MAGIC.to_vec();
        // A length no file can hold.
        bytes.extend_from_slice(&u64::MAX.to_be_bytes());
        bytes.resize(100, 0);
        bytes.extend_from_slice(&good);
        let (_dir, file) = write_temp(&bytes);

        let (blocks, _) = summarize(&file, "16777216").await?;

        assert_eq!(
            blocks[0],
            LogBlockSummary {
                block_type: BlockType::Corrupted,
                offset: 0,
                size: 100,
                record_count: None,
                header: HashMap::new(),
                footer: HashMap::new(),
            }
        );
        assert_eq!(blocks[1].block_type, BlockType::AvroData);
        assert_eq!(blocks[1].offset, 100);
        assert!(blocks[1].record_count > Some(0));
        Ok(())
    }

    /// The point of the listing: a large data block costs its header and its
    /// record count, not its records.
    #[tokio::test]
    async fn test_data_of_a_large_block_is_not_read() -> Result<()> {
        let payload_len: usize = 4 << 20;
        let mut payload = vec![0; payload_len];
        payload[..4].copy_from_slice(&3u32.to_be_bytes());
        payload[4..8].copy_from_slice(&7u32.to_be_bytes());

        let mut body = 1u32.to_be_bytes().to_vec();
        body.extend_from_slice(&3u32.to_be_bytes());
        body.extend_from_slice(&0u32.to_be_bytes());
        body.extend_from_slice(&(payload_len as u64).to_be_bytes());
        body.extend_from_slice(&payload);
        body.extend_from_slice(&0u32.to_be_bytes());
        let block_length = body.len() as u64 + 8;
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&block_length.to_be_bytes());
        bytes.extend_from_slice(&body);
        bytes.extend_from_slice(&(block_length + MAGIC.len() as u64).to_be_bytes());
        let (_dir, file) = write_temp(&bytes);

        let (blocks, bytes_read) = summarize(&file, "65536").await?;

        assert_eq!(blocks.len(), 1);
        assert_eq!(blocks[0].block_type, BlockType::AvroData);
        assert_eq!(blocks[0].record_count, Some(7));
        assert!(
            bytes_read < payload_len / 4,
            "read {bytes_read} bytes of a {payload_len}-byte payload"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_record_count_is_unknown_for_an_unsupported_content_version() -> Result<()> {
        for (block_type, version) in [(BlockType::AvroData, 99u32), (BlockType::Delete, 2)] {
            let mut payload = version.to_be_bytes().to_vec();
            payload.extend_from_slice(&5u32.to_be_bytes());
            let block = block_of(block_type.clone(), &payload);
            assert_eq!(
                count_records(&block).await?,
                None,
                "{block_type:?} version {version}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_record_count_of_avro_content_in_every_version() -> Result<()> {
        for block_type in [BlockType::AvroData, BlockType::CdcData] {
            for version in [1u32, 2, 3] {
                let mut payload = version.to_be_bytes().to_vec();
                payload.extend_from_slice(&5u32.to_be_bytes());
                // Five records of no bytes, each a length of zero.
                payload.extend_from_slice(&[0; 20]);
                let block = block_of(block_type.clone(), &payload);
                assert_eq!(
                    count_records(&block).await?,
                    Some(5),
                    "{block_type:?} version {version}"
                );
            }
        }
        Ok(())
    }

    /// A declared count larger than the content can hold, at four bytes a record,
    /// is an error rather than a count.
    #[tokio::test]
    async fn test_avro_or_cdc_count_larger_than_the_content_is_an_error() -> Result<()> {
        let payload = |count: u32| {
            let mut payload = 3u32.to_be_bytes().to_vec();
            payload.extend_from_slice(&count.to_be_bytes());
            payload.extend_from_slice(&[0; 20]);
            payload
        };
        for block_type in [BlockType::AvroData, BlockType::CdcData] {
            let block = block_of(block_type.clone(), &payload(5));
            assert_eq!(count_records(&block).await?, Some(5), "{block_type:?}");
            for count in [6, u32::MAX] {
                let block = block_of(block_type.clone(), &payload(count));
                let err = count_records(&block).await.unwrap_err();
                assert!(
                    err.to_string().contains("holds at most 5"),
                    "{block_type:?} {count}: {err}"
                );
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_content_too_short_to_hold_a_count_is_an_error() {
        for block_type in [
            BlockType::AvroData,
            BlockType::Delete,
            BlockType::ParquetData,
            BlockType::HfileData,
        ] {
            let block = block_of(block_type.clone(), &[0, 0]);
            assert!(count_records(&block).await.is_err(), "{block_type:?}");
        }
    }

    /// A footer larger than the first read of the tail is read in full.
    #[tokio::test]
    async fn test_parquet_row_count_with_a_footer_larger_than_the_prefetch() -> Result<()> {
        use arrow_array::{Int32Array, RecordBatch};
        use parquet::arrow::ArrowWriter;
        use parquet::file::metadata::KeyValue;

        let column = Arc::new(Int32Array::from(vec![1, 2, 3])) as _;
        let batch = RecordBatch::try_from_iter([("id", column)]).unwrap();
        let mut file = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.append_key_value_metadata(KeyValue::new(
            "padding".to_string(),
            "x".repeat(2 * PARQUET_FOOTER_PREFETCH_SIZE as usize),
        ));
        writer.close().unwrap();

        let block = block_of(BlockType::ParquetData, &file);
        assert_eq!(count_records(&block).await?, Some(3));
        Ok(())
    }
}
