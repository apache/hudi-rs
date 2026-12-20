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
//! HFile v3 writer used by metadata table writes.

use std::borrow::Cow;
use std::collections::BTreeMap;

use prost::Message;

use crate::hfile::block::BLOCK_HEADER_SIZE;
use crate::hfile::block_type::HFileBlockType;
use crate::hfile::compression::CompressionCodec;
use crate::hfile::error::{HFileError, Result};
use crate::hfile::proto::{BytesBytesPair, InfoProto, TrailerProto};
use crate::hfile::trailer::TRAILER_SIZE;

const CHECKSUM_TYPE_CRC32: u8 = 2;
const BYTES_PER_CHECKSUM: usize = 16 * 1024;

/// Writes the subset of HFile v3 required for Hudi metadata table base and log blocks.
pub struct HFileWriter;

impl HFileWriter {
    /// Write sorted key/value records into a single uncompressed HFile data block.
    pub fn write(
        entries: &[(String, Vec<u8>)],
        file_info: BTreeMap<String, Vec<u8>>,
    ) -> Result<Vec<u8>> {
        Self::write_with_compression(entries, file_info, CompressionCodec::None)
    }

    /// Write sorted key/value records using NONE or GZIP compression.
    ///
    /// Returns an error for codecs whose writer is not implemented.
    pub fn write_with_compression(
        entries: &[(String, Vec<u8>)],
        file_info: BTreeMap<String, Vec<u8>>,
        codec: CompressionCodec,
    ) -> Result<Vec<u8>> {
        let mut entries: Vec<&(String, Vec<u8>)> = entries.iter().collect();
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        Self::write_sorted(
            entries
                .into_iter()
                .map(|(key, value)| (key.as_bytes(), value.as_slice())),
            file_info,
            codec,
        )
    }

    /// Write cells already in ascending key order into a single data block.
    pub(crate) fn write_sorted<'a>(
        cells: impl IntoIterator<Item = (&'a [u8], &'a [u8])>,
        file_info: BTreeMap<String, Vec<u8>>,
        codec: CompressionCodec,
    ) -> Result<Vec<u8>> {
        let mut builder = HFileBuilder::new(usize::MAX).with_compression(codec)?;
        for (key, value) in cells {
            builder.append(key, value)?;
        }
        builder.finish(file_info)
    }
}

/// Builds an HFile v3 from cells appended in key order, cutting a
/// new data block once the current one reaches the block size and the key
/// changes.
///
/// Cells are taken as key content and value slices, so a caller holding a cell
/// read from another HFile writes it without decoding the value.
pub struct HFileBuilder {
    codec: CompressionCodec,
    block_size: usize,
    output: Vec<u8>,
    /// The data block being filled.
    data: Vec<u8>,
    /// Root index entries: block offset, on-disk size and first key.
    index: Vec<(u64, u32, Vec<u8>)>,
    first_key_of_block: Option<Vec<u8>>,
    last_key_content: Vec<u8>,
    last_data_block_offset: i64,
    total_uncompressed_bytes: u64,
    entry_count: u64,
    /// Lets a full block be cut between cells of one key, to build files with
    /// a key spanning blocks for reader tests.
    split_keys: bool,
    /// Threads that compress the data blocks when the file is finished; with
    /// one, each block is compressed as it fills.
    compression_threads: usize,
    /// Filled data blocks and their first keys, waiting to be compressed.
    pending: Vec<(Vec<u8>, Vec<u8>)>,
}

impl HFileBuilder {
    /// A builder cutting data blocks at `block_size` bytes of cell data,
    /// keeping every cell of one key in the same block.
    pub fn new(block_size: usize) -> Self {
        Self {
            codec: CompressionCodec::None,
            block_size: block_size.max(1),
            output: Vec::new(),
            data: Vec::new(),
            index: Vec::new(),
            first_key_of_block: None,
            last_key_content: Vec::new(),
            last_data_block_offset: -1,
            total_uncompressed_bytes: 0,
            entry_count: 0,
            split_keys: false,
            compression_threads: 1,
            pending: Vec::new(),
        }
    }

    /// Cut a full block even between cells of one key, as other writers may.
    #[cfg(test)]
    pub(crate) fn splitting_keys(mut self) -> Self {
        self.split_keys = true;
        self
    }

    /// Compress the data blocks on up to `threads` threads when the file is
    /// finished rather than one by one as they fill. The bytes written are
    /// the same either way.
    ///
    /// Set before appending cells, so every block takes the same path and the
    /// blocks are written in key order.
    pub fn with_compression_threads(mut self, threads: usize) -> Result<Self> {
        if self.entry_count != 0 {
            return Err(HFileError::InvalidFormat(
                "HFile compression threads must be set before appending cells".to_string(),
            ));
        }
        self.compression_threads = threads.max(1);
        Ok(self)
    }

    /// Select NONE or GZIP before appending cells.
    ///
    /// A file has one codec in its trailer, so it cannot change after writing starts.
    pub fn with_compression(mut self, codec: CompressionCodec) -> Result<Self> {
        if self.entry_count != 0 {
            return Err(HFileError::InvalidFormat(
                "HFile compression must be selected before appending cells".to_string(),
            ));
        }
        if !matches!(codec, CompressionCodec::None | CompressionCodec::Gzip) {
            return Err(HFileError::UnsupportedCompression(codec as u32));
        }
        self.codec = codec;
        Ok(self)
    }

    /// Append one cell. Keys must arrive in ascending byte order, which is the
    /// order HFile readers seek by.
    pub fn append(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        if self.entry_count > 0 && key < self.last_key_content.as_slice() {
            return Err(HFileError::InvalidFormat(format!(
                "HFile keys must be appended in ascending order: '{}' after '{}'",
                String::from_utf8_lossy(key),
                String::from_utf8_lossy(&self.last_key_content)
            )));
        }
        // A full block is cut only when the key changes, so every cell of a key
        // sits in one block, as Java's writer keeps them.
        if self.data.len() >= self.block_size
            && (self.split_keys || key != self.last_key_content.as_slice())
        {
            self.flush_data_block()?;
        }
        if self.first_key_of_block.is_none() {
            self.first_key_of_block = Some(structured_key(key)?);
        }
        let key_len = i32::try_from(key.len() + STRUCTURED_KEY_OVERHEAD)
            .map_err(|_| HFileError::InvalidFormat("HFile key is too large".to_string()))?;
        let value_len = i32::try_from(value.len())
            .map_err(|_| HFileError::InvalidFormat("HFile value is too large".to_string()))?;
        self.data.reserve(key.len() + value.len() + 21);
        self.data.extend_from_slice(&key_len.to_be_bytes());
        self.data.extend_from_slice(&value_len.to_be_bytes());
        push_structured_key(&mut self.data, key)?;
        self.data.extend_from_slice(value);
        self.data.push(0);
        self.last_key_content.clear();
        self.last_key_content.extend_from_slice(key);
        self.entry_count += 1;
        Ok(())
    }

    /// Number of cells appended so far.
    pub fn entry_count(&self) -> u64 {
        self.entry_count
    }

    fn flush_data_block(&mut self) -> Result<()> {
        let Some(first_key) = self.first_key_of_block.take() else {
            return Ok(());
        };
        if self.compression_threads > 1 && self.codec != CompressionCodec::None {
            self.total_uncompressed_bytes += self.data.len() as u64;
            self.pending
                .push((std::mem::take(&mut self.data), first_key));
            return Ok(());
        }
        let offset = self.output.len() as u64;
        let block = write_block(
            HFileBlockType::Data,
            &self.data,
            self.last_data_block_offset,
            self.codec,
        )?;
        let on_disk_size = u32::try_from(block.len())
            .map_err(|_| HFileError::InvalidFormat("HFile block is too large".to_string()))?;
        self.output.extend_from_slice(&block);
        self.total_uncompressed_bytes += self.data.len() as u64;
        self.index.push((offset, on_disk_size, first_key));
        self.last_data_block_offset = offset as i64;
        self.data.clear();
        Ok(())
    }

    /// Write the index, file info and trailer, returning the file's bytes.
    pub fn finish(mut self, mut file_info: BTreeMap<String, Vec<u8>>) -> Result<Vec<u8>> {
        self.flush_data_block()?;
        self.write_pending_blocks()?;
        let mut output = std::mem::take(&mut self.output);
        // An empty file still carries a single empty data block, as readers
        // expect a data block before the load-on-open section.
        if self.index.is_empty() {
            output = write_block(HFileBlockType::Data, &[], -1, self.codec)?;
        }
        let last_key = if self.entry_count > 0 {
            structured_key(&self.last_key_content)?
        } else {
            Vec::new()
        };

        let mut root_index = Vec::new();
        if self.index.is_empty() {
            root_index.extend_from_slice(&0i64.to_be_bytes());
            root_index.extend_from_slice(
                &u32::try_from(output.len())
                    .map_err(|_| HFileError::InvalidFormat("HFile block is too large".to_string()))?
                    .to_be_bytes(),
            );
            write_hadoop_vlong(&mut root_index, 0);
        }
        for (offset, size, first_key) in &self.index {
            root_index.extend_from_slice(&(*offset as i64).to_be_bytes());
            root_index.extend_from_slice(&size.to_be_bytes());
            write_hadoop_vlong(&mut root_index, first_key.len() as u64);
            root_index.extend_from_slice(first_key);
        }
        let root_index_offset = output.len() as u64;
        output.extend_from_slice(&write_block(
            HFileBlockType::RootIndex,
            &root_index,
            self.last_data_block_offset.max(0),
            self.codec,
        )?);

        let meta_index_offset = output.len() as u64;
        output.extend_from_slice(&write_block(
            HFileBlockType::RootIndex,
            &[],
            root_index_offset as i64,
            self.codec,
        )?);

        file_info.insert("hfile.LASTKEY".to_string(), last_key);
        file_info.insert("KEY_VALUE_VERSION".to_string(), 1i32.to_be_bytes().to_vec());
        file_info.insert(
            "MAX_MEMSTORE_TS_KEY".to_string(),
            0i64.to_be_bytes().to_vec(),
        );
        let info = InfoProto {
            map_entry: file_info
                .into_iter()
                .map(|(first, second)| BytesBytesPair {
                    first: first.into_bytes(),
                    second,
                })
                .collect(),
        };
        let mut info_bytes = b"PBUF".to_vec();
        let encoded_info = info.encode_to_vec();
        write_protobuf_varint(&mut info_bytes, encoded_info.len() as u64);
        info_bytes.extend_from_slice(&encoded_info);
        let file_info_offset = output.len() as u64;
        output.extend_from_slice(&write_block(
            HFileBlockType::FileInfo,
            &info_bytes,
            meta_index_offset as i64,
            self.codec,
        )?);

        let trailer = TrailerProto {
            file_info_offset: Some(file_info_offset),
            load_on_open_data_offset: Some(root_index_offset),
            uncompressed_data_index_size: Some(root_index.len() as u64),
            total_uncompressed_bytes: Some(self.total_uncompressed_bytes),
            data_index_count: Some(self.index.len() as u32),
            meta_index_count: Some(0),
            entry_count: Some(self.entry_count),
            num_data_index_levels: Some(1),
            first_data_block_offset: Some(0),
            last_data_block_offset: Some(self.last_data_block_offset.max(0) as u64),
            // Java's native HFile writer; an HBase-backed reader instantiates it.
            comparator_class_name: Some(
                "org.apache.hudi.io.storage.HoodieHBaseKVComparator".to_string(),
            ),
            compression_codec: Some(self.codec as u32),
            encryption_key: None,
        };
        let encoded_trailer = trailer.encode_to_vec();
        let mut trailer_bytes = vec![0; TRAILER_SIZE];
        trailer_bytes[..8].copy_from_slice(HFileBlockType::Trailer.magic());
        let mut length_delimited = Vec::new();
        write_protobuf_varint(&mut length_delimited, encoded_trailer.len() as u64);
        length_delimited.extend_from_slice(&encoded_trailer);
        let trailer_end = 8 + length_delimited.len();
        trailer_bytes[8..trailer_end].copy_from_slice(&length_delimited);
        trailer_bytes[TRAILER_SIZE - 4..].copy_from_slice(&[0, 0, 0, 3]);
        output.extend_from_slice(&trailer_bytes);
        Ok(output)
    }
}

/// Bytes a structured key adds around its content: the u16 length, the
/// family terminator, the i64 timestamp and the type byte.
const STRUCTURED_KEY_OVERHEAD: usize = 2 + 1 + 8 + 1;

fn structured_key(content: &[u8]) -> crate::hfile::error::Result<Vec<u8>> {
    let mut key = Vec::with_capacity(content.len() + STRUCTURED_KEY_OVERHEAD);
    push_structured_key(&mut key, content)?;
    Ok(key)
}

/// Appends the structured key for `content` to `out`, so a data block is built
/// without a buffer per entry.
fn push_structured_key(out: &mut Vec<u8>, content: &[u8]) -> crate::hfile::error::Result<()> {
    // The KeyValue row-length field is u16; truncating would corrupt framing.
    let len = u16::try_from(content.len()).map_err(|_| {
        crate::hfile::error::HFileError::InvalidFormat(format!(
            "HFile row key exceeds 64KiB: {} bytes",
            content.len()
        ))
    })?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(content);
    out.push(0);
    out.extend_from_slice(&i64::MAX.to_be_bytes());
    out.push(4);
    Ok(())
}

impl HFileBuilder {
    /// Compress the pending data blocks side by side, then write them in
    /// order, each pointing back at the one before.
    fn write_pending_blocks(&mut self) -> Result<()> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let pending = std::mem::take(&mut self.pending);
        let codec = self.codec;
        let per_thread = pending.len().div_ceil(self.compression_threads).max(1);
        let compressed = std::thread::scope(|scope| {
            let workers: Vec<_> = pending
                .chunks(per_thread)
                .map(|blocks| {
                    scope.spawn(move || {
                        blocks
                            .iter()
                            .map(|(data, _)| codec.compress(data).map(Cow::into_owned))
                            .collect::<Result<Vec<_>>>()
                    })
                })
                .collect();
            let mut compressed = Vec::with_capacity(pending.len());
            for worker in workers {
                compressed.extend(worker.join().map_err(|_| {
                    HFileError::InvalidFormat("HFile block compression panicked".to_string())
                })??);
            }
            Ok::<_, HFileError>(compressed)
        })?;
        for ((data, first_key), compressed) in pending.into_iter().zip(compressed) {
            let offset = self.output.len() as u64;
            let block = frame_block(
                HFileBlockType::Data,
                data.len(),
                &compressed,
                self.last_data_block_offset,
            )?;
            let on_disk_size = u32::try_from(block.len())
                .map_err(|_| HFileError::InvalidFormat("HFile block is too large".to_string()))?;
            self.output.extend_from_slice(&block);
            self.index.push((offset, on_disk_size, first_key));
            self.last_data_block_offset = offset as i64;
        }
        Ok(())
    }
}

fn write_block(
    block_type: HFileBlockType,
    data: &[u8],
    previous_offset: i64,
    codec: CompressionCodec,
) -> Result<Vec<u8>> {
    let compressed = codec.compress(data)?;
    frame_block(block_type, data.len(), &compressed, previous_offset)
}

/// A block's header, `compressed` payload and checksum space, for a payload
/// of `uncompressed_len` bytes before compression.
fn frame_block(
    block_type: HFileBlockType,
    uncompressed_len: usize,
    compressed: &[u8],
    previous_offset: i64,
) -> Result<Vec<u8>> {
    let checksum_bytes = (BLOCK_HEADER_SIZE + compressed.len()).div_ceil(BYTES_PER_CHECKSUM) * 4;
    let on_disk_size = compressed
        .len()
        .checked_add(checksum_bytes)
        .ok_or_else(|| HFileError::InvalidFormat("HFile block size overflow".to_string()))?;
    let mut block = Vec::with_capacity(BLOCK_HEADER_SIZE + on_disk_size);
    block.extend_from_slice(block_type.magic());
    block.extend_from_slice(
        &i32::try_from(on_disk_size)
            .map_err(|_| HFileError::InvalidFormat("HFile block is too large".to_string()))?
            .to_be_bytes(),
    );
    block.extend_from_slice(
        &i32::try_from(uncompressed_len)
            .map_err(|_| HFileError::InvalidFormat("HFile block is too large".to_string()))?
            .to_be_bytes(),
    );
    block.extend_from_slice(&previous_offset.to_be_bytes());
    block.push(CHECKSUM_TYPE_CRC32);
    block.extend_from_slice(&(BYTES_PER_CHECKSUM as i32).to_be_bytes());
    block.extend_from_slice(
        &i32::try_from(BLOCK_HEADER_SIZE + compressed.len())
            .map_err(|_| HFileError::InvalidFormat("HFile block is too large".to_string()))?
            .to_be_bytes(),
    );
    block.extend_from_slice(compressed);
    block.resize(BLOCK_HEADER_SIZE + on_disk_size, 0);
    Ok(block)
}

fn write_hadoop_vlong(output: &mut Vec<u8>, value: u64) {
    if value <= 127 {
        output.push(value as u8);
        return;
    }
    let bytes = value.to_be_bytes();
    let first = bytes.iter().position(|byte| *byte != 0).unwrap_or(7);
    let significant = &bytes[first..];
    output.push((-(112 + significant.len() as i8)) as u8);
    output.extend_from_slice(significant);
}

fn write_protobuf_varint(output: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        output.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hfile::HFileReader;

    /// Cells spread over several data blocks read back in order, and a point
    /// lookup lands in the right block.
    #[test]
    fn test_builder_writes_multiple_data_blocks() {
        let mut builder = HFileBuilder::new(64);
        let keys: Vec<String> = (0..50).map(|i| format!("key{i:03}")).collect();
        for key in &keys {
            builder
                .append(key.as_bytes(), format!("value-{key}").as_bytes())
                .unwrap();
        }
        let bytes = builder
            .finish(BTreeMap::from([("schema".to_string(), b"s".to_vec())]))
            .unwrap();
        let trailer = crate::hfile::trailer::HFileTrailer::read(&bytes).unwrap();
        assert!(trailer.data_index_count > 1, "{}", trailer.data_index_count);
        assert_eq!(trailer.entry_count, 50);
        let mut reader = HFileReader::new(bytes).unwrap();
        let records = reader.collect_records().unwrap();
        assert_eq!(
            records
                .iter()
                .map(|r| r.key_as_str().unwrap().to_string())
                .collect::<Vec<_>>(),
            keys
        );
        let found = reader.lookup_records(&["key037"]).unwrap();
        assert_eq!(found[0].1.as_ref().unwrap().value(), b"value-key037");
    }

    /// Copies of a key that run past the block size stay in one block, and
    /// the block is cut at the next key.
    #[test]
    fn test_builder_keeps_a_repeated_key_in_one_block() {
        let mut builder = HFileBuilder::new(64);
        builder.append(b"key-a", b"value-a").unwrap();
        for copy in 0..10 {
            builder
                .append(b"key-k", format!("value-k{copy}").as_bytes())
                .unwrap();
        }
        builder.append(b"key-m", b"value-m").unwrap();
        let reader = HFileReader::new(builder.finish(BTreeMap::new()).unwrap()).unwrap();
        let blocks = reader.data_block_entries();
        // key-a and the first copy of key-k fill the first block; every other
        // copy of key-k stays with it past the size, and key-m starts the next.
        assert_eq!(blocks.len(), 2, "{blocks:?}");
        let found = reader.blocks_for_keys(&["key-k"]);
        assert_eq!(found.len(), 1, "{found:?}");
        let copies = reader
            .records_in_block(&found[0], |key| key == "key-k")
            .unwrap();
        assert_eq!(copies.len(), 10);
        let last = reader.records_in_block(&blocks[1], |_| true).unwrap();
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].key_as_str(), Some("key-m"));
    }

    /// Compressing the blocks on several threads at the end writes the bytes
    /// compressing each block as it fills writes, for any thread count, with
    /// or without compression, including where runs of one key carry a block
    /// past its size to the next key; the file reads back and seeks by block.
    #[test]
    fn test_compression_threads_write_the_bytes_of_one_block_at_a_time() {
        // Every fiftieth key repeats forty times, about three blocks' worth.
        let mut cells: Vec<(String, Vec<u8>)> = Vec::new();
        for i in 0..400 {
            let key = format!("key{i:04}");
            let copies = if i % 50 == 7 { 40 } else { 1 };
            for copy in 0..copies {
                cells.push((key.clone(), format!("value-{key}-{copy}").into_bytes()));
            }
        }
        let info = || BTreeMap::from([("schema".to_string(), b"s".to_vec())]);
        let write = |codec: CompressionCodec, threads: usize| {
            let mut builder = HFileBuilder::new(512)
                .with_compression(codec)
                .unwrap()
                .with_compression_threads(threads)
                .unwrap();
            for (key, value) in &cells {
                builder.append(key.as_bytes(), value).unwrap();
            }
            builder.finish(info()).unwrap()
        };
        for codec in [CompressionCodec::Gzip, CompressionCodec::None] {
            let expected = write(codec, 1);
            for threads in [2, 3, 64] {
                assert_eq!(
                    write(codec, threads),
                    expected,
                    "{codec:?} on {threads} threads"
                );
            }
            let trailer = crate::hfile::trailer::HFileTrailer::read(&expected).unwrap();
            assert!(
                trailer.data_index_count > 10,
                "{}",
                trailer.data_index_count
            );
            let mut reader = HFileReader::new(expected).unwrap();
            for repeated in ["key0007", "key0207"] {
                let blocks = reader.blocks_for_keys(&[repeated]);
                assert_eq!(blocks.len(), 1, "{repeated}: {blocks:?}");
                let copies = reader
                    .records_in_block(&blocks[0], |key| key == repeated)
                    .unwrap();
                assert_eq!(copies.len(), 40, "{repeated}");
            }
            assert_eq!(reader.collect_records().unwrap().len(), cells.len());
            let found = reader.lookup_records(&["key0123", "key0399"]).unwrap();
            assert_eq!(found[0].1.as_ref().unwrap().value(), b"value-key0123-0");
            assert_eq!(found[1].1.as_ref().unwrap().value(), b"value-key0399-0");
        }
        let empty = HFileBuilder::new(512)
            .with_compression(CompressionCodec::Gzip)
            .unwrap()
            .with_compression_threads(4)
            .unwrap()
            .finish(info())
            .unwrap();
        let mut reader = HFileReader::new(empty).unwrap();
        assert!(reader.collect_records().unwrap().is_empty());
    }

    /// With one cell per block, blocks held for parallel compression are
    /// written in key order whether `finish` or a later append flushes the
    /// last block, and the thread count cannot change once cells are
    /// appended, which would send later blocks past the held ones.
    #[test]
    fn test_compression_threads_cannot_change_after_cells_are_appended() {
        let cells = [(b"a", b"1"), (b"b", b"2"), (b"c", b"3")];
        let write = |threads: usize, count: usize| {
            let mut builder = HFileBuilder::new(1)
                .with_compression(CompressionCodec::Gzip)
                .unwrap()
                .with_compression_threads(threads)
                .unwrap();
            for (key, value) in &cells[..count] {
                builder.append(*key, *value).unwrap();
            }
            builder.finish(BTreeMap::new()).unwrap()
        };
        for count in [2, 3] {
            let bytes = write(2, count);
            assert_eq!(bytes, write(1, count), "{count} cells");
            let mut reader = HFileReader::new(bytes).unwrap();
            let keys = ["a", "b", "c"];
            let found = reader.lookup_records(&keys[..count]).unwrap();
            for ((key, value), (found_key, record)) in cells.iter().zip(&found) {
                assert_eq!(found_key.as_bytes(), *key);
                assert_eq!(record.as_ref().unwrap().value(), *value);
            }
        }

        let mut builder = HFileBuilder::new(1)
            .with_compression(CompressionCodec::Gzip)
            .unwrap()
            .with_compression_threads(2)
            .unwrap();
        builder.append(b"a", b"1").unwrap();
        builder.append(b"b", b"2").unwrap();
        assert!(matches!(
            builder.with_compression_threads(1),
            Err(HFileError::InvalidFormat(_))
        ));
    }

    #[test]
    fn test_builder_rejects_descending_keys() {
        let mut builder = HFileBuilder::new(1024);
        builder.append(b"b", b"1").unwrap();
        assert!(builder.append(b"a", b"2").is_err());
    }

    #[test]
    fn test_write_roundtrip_records() {
        let bytes = HFileWriter::write(
            &[
                ("charlie".to_string(), b"3".to_vec()),
                ("alpha".to_string(), b"1".to_vec()),
                ("bravo".to_string(), b"2".to_vec()),
            ],
            BTreeMap::new(),
        )
        .expect("write hfile");
        let mut reader = HFileReader::new(bytes.clone()).expect("read hfile");
        let records = reader.collect_records().expect("collect records");
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].key_as_str(), Some("alpha"));
        assert_eq!(records[2].key_as_str(), Some("charlie"));
        assert_eq!(
            crate::hfile::trailer::HFileTrailer::read(&bytes)
                .expect("read trailer")
                .comparator_class_name,
            "org.apache.hudi.io.storage.HoodieHBaseKVComparator"
        );
    }

    #[test]
    fn test_gzip_multiblock_scan_and_lookup() {
        for count in [0, 1, 257] {
            for block_size in [1, 64, 16384] {
                let mut builder = HFileBuilder::new(block_size)
                    .with_compression(CompressionCodec::Gzip)
                    .unwrap();
                let entries: Vec<_> = (0..count)
                    .map(|n| (format!("key{n:05}"), vec![(n % 251) as u8; 500]))
                    .collect();
                for (key, value) in &entries {
                    builder.append(key.as_bytes(), value).unwrap();
                }
                let bytes = builder
                    .finish(BTreeMap::from([(
                        "custom".to_string(),
                        b"file-info".to_vec(),
                    )]))
                    .unwrap();
                let trailer = crate::hfile::trailer::HFileTrailer::read(&bytes).unwrap();
                assert_eq!(trailer.compression_codec, CompressionCodec::Gzip);
                assert_eq!(trailer.entry_count, count as u64);
                let mut reader = HFileReader::new(bytes).unwrap();
                assert_eq!(
                    reader.get_file_info("custom"),
                    Some(b"file-info".as_slice())
                );
                let records = reader.collect_records().unwrap();
                assert_eq!(records.len(), entries.len());
                for (record, (key, value)) in records.iter().zip(&entries) {
                    assert_eq!(record.key_as_str(), Some(key.as_str()));
                    assert_eq!(record.value(), value);
                }
                let keys: Vec<_> = entries.iter().map(|(key, _)| key.as_str()).collect();
                let located = reader.lookup_records(&keys).unwrap();
                for ((_, record), (_, value)) in located.iter().zip(&entries) {
                    assert_eq!(record.as_ref().unwrap().value(), value);
                }
                assert!(reader.lookup_records(&["missing"]).unwrap()[0].1.is_none());
            }
        }
    }

    #[test]
    fn test_gzip_block_sizes_and_corruption() {
        use crate::hfile::block::HFileBlock;
        // Incompressible input exercises compressed sizes larger than the input
        // and both sides of checksum chunk boundaries.
        let mut seed = 42u64;
        for size in [0, 1, 16300, 16350, 16384, 32768, 100000] {
            let input: Vec<u8> = (0..size)
                .map(|_| {
                    seed ^= seed << 13;
                    seed ^= seed >> 7;
                    seed ^= seed << 17;
                    seed as u8
                })
                .collect();
            let mut bytes =
                write_block(HFileBlockType::Data, &input, -1, CompressionCodec::Gzip).unwrap();
            let block = HFileBlock::parse(&bytes, CompressionCodec::Gzip).unwrap();
            assert_eq!(block.data, input);
            assert_eq!(block.header.on_disk_size_with_header(), bytes.len());
            assert_eq!(block.header.uncompressed_size_without_header, size);
            let end = block.header.on_disk_data_size_with_header;
            assert_eq!(bytes.len() - end, end.div_ceil(BYTES_PER_CHECKSUM) * 4);
            bytes[end - 8] ^= 1; // Damage the gzip CRC, keeping HFile framing valid.
            assert!(HFileBlock::parse(&bytes, CompressionCodec::Gzip).is_err());
        }
    }

    /// Checksums cover the header and data only, so a block whose header and
    /// data fill one checksum chunk exactly takes a single checksum.
    #[test]
    fn test_block_ending_on_checksum_chunk_boundary() {
        use crate::hfile::block::HFileBlock;
        let input = vec![7u8; BYTES_PER_CHECKSUM - BLOCK_HEADER_SIZE];
        let bytes = write_block(HFileBlockType::Data, &input, -1, CompressionCodec::None).unwrap();
        assert_eq!(bytes.len(), BYTES_PER_CHECKSUM + 4);
        let block = HFileBlock::parse(&bytes, CompressionCodec::None).unwrap();
        assert_eq!(
            block.header.on_disk_data_size_with_header,
            BYTES_PER_CHECKSUM
        );
        assert_eq!(block.data, input);
    }

    #[test]
    fn test_compression_selection_preserves_default_and_rejects_invalid_changes() {
        let entries = vec![("a".to_string(), vec![b'x'; 10000])];
        let default = HFileWriter::write(&entries, BTreeMap::new()).unwrap();
        let none =
            HFileWriter::write_with_compression(&entries, BTreeMap::new(), CompressionCodec::None)
                .unwrap();
        assert_eq!(default, none);
        let gzip =
            HFileWriter::write_with_compression(&entries, BTreeMap::new(), CompressionCodec::Gzip)
                .unwrap();
        assert!(gzip.len() < none.len());
        for codec in [
            CompressionCodec::Lzo,
            CompressionCodec::Snappy,
            CompressionCodec::Lz4,
            CompressionCodec::Bzip2,
            CompressionCodec::Zstd,
        ] {
            assert!(matches!(
                HFileWriter::write_with_compression(&[], BTreeMap::new(), codec),
                Err(HFileError::UnsupportedCompression(_))
            ));
        }
        for block_size in [1, 10000] {
            let mut builder = HFileBuilder::new(block_size);
            builder.append(b"key", b"value").unwrap();
            assert!(builder.with_compression(CompressionCodec::Gzip).is_err());
        }
    }
}
