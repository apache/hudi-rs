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
use crate::Result;
use crate::config::HudiConfigs;
use crate::file_group::base_file::reader::KeyPredicate;
use crate::file_group::log_file::log_block::{BlockType, LogBlock, LogBlockContent};
use crate::file_group::log_file::reader::LogFileReader;
use crate::file_group::log_file::{BlockMetadataKey, LogFile};
use crate::file_group::record_batches::RecordBatches;
use crate::hfile::HFileRecord;
use crate::storage::Storage;
use crate::timeline::selector::InstantRange;
use apache_avro::Schema as AvroSchema;
use arrow_array::Array;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;

/// Metadata-table records of one log block.
#[derive(Debug)]
pub struct HFileRecordGroup {
    /// The block's writer schema, from its `SCHEMA` header; `None` for
    /// delete-block tombstones and blocks without one.
    pub schema: Option<Arc<AvroSchema>>,
    pub records: Vec<HFileRecord>,
}

/// Result of scanning log files.
///
/// The scanner auto-detects the block type and returns the appropriate variant:
/// - `RecordBatches`: Arrow record batches from Avro/Parquet data blocks (regular table reads)
/// - `HFileRecords`: HFile key-value records from HFile data blocks (metadata table reads)
/// - `Empty`: No data blocks found (only command blocks or empty files)
#[derive(Debug)]
pub enum ScanResult {
    /// Arrow RecordBatches from Avro/Parquet data blocks.
    /// Used for regular table reads.
    RecordBatches(RecordBatches),
    /// HFile key-value records from HFile data blocks.
    /// Used for metadata table reads.
    /// Note: Records are NOT merged by key - caller is responsible for merging.
    HFileRecords(Vec<HFileRecord>),
    /// No data blocks found.
    Empty,
}

impl ScanResult {
    /// Returns true if the result contains Arrow record batches.
    #[must_use]
    pub fn is_record_batches(&self) -> bool {
        matches!(self, ScanResult::RecordBatches(_))
    }

    /// Returns true if the result contains HFile records.
    #[must_use]
    pub fn is_hfile_records(&self) -> bool {
        matches!(self, ScanResult::HFileRecords(_))
    }

    /// Returns true if the result is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        matches!(self, ScanResult::Empty)
    }

    /// Unwrap as RecordBatches, panicking if not that variant.
    #[must_use]
    pub fn unwrap_record_batches(self) -> RecordBatches {
        match self {
            ScanResult::RecordBatches(batches) => batches,
            _ => panic!("called unwrap_record_batches on non-RecordBatches variant"),
        }
    }

    /// Unwrap as HFileRecords, panicking if not that variant.
    #[must_use]
    pub fn unwrap_hfile_records(self) -> Vec<HFileRecord> {
        match self {
            ScanResult::HFileRecords(records) => records,
            _ => panic!("called unwrap_hfile_records on non-HFileRecords variant"),
        }
    }
}

/// Internal content type for detection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ContentType {
    /// Avro/Parquet/Delete blocks -> RecordBatches
    Records,
    /// HFile blocks -> HFileRecords
    HFile,
    /// No data blocks
    Empty,
}

/// Result of collecting blocks from multiple log files.
struct CollectedBlocks {
    /// All blocks organized by log file, or by file group once
    /// [`Self::apply_log_compactions`] has run.
    all_blocks: Vec<Vec<LogBlock>>,
    /// Instant times that have been rolled back.
    rollback_targets: HashSet<String>,
}

impl CollectedBlocks {
    /// Put each log-compacted block in the place of the newest block it replaces,
    /// and drop the blocks it replaces. One that replaces none of the blocks is
    /// dropped too.
    ///
    /// `relative_paths` are the files of `all_blocks`. They can be of several file
    /// groups, which Java log-compacts one by one, so each is handled on its own.
    fn apply_log_compactions(&mut self, relative_paths: &[String]) -> Result<()> {
        if !self.all_blocks.iter().flatten().any(is_log_compacted) {
            return Ok(());
        }
        let mut file_groups: Vec<(String, Vec<LogBlock>)> = Vec::new();
        for (path, blocks) in relative_paths.iter().zip(self.all_blocks.drain(..)) {
            let name = path.rsplit('/').next().unwrap_or(path);
            let file_id = LogFile::from_str(name)?.file_id;
            match file_groups.iter_mut().find(|(id, _)| *id == file_id) {
                Some((_, group)) => group.extend(blocks),
                None => file_groups.push((file_id, blocks)),
            }
        }
        for (_, blocks) in file_groups {
            let blocks = apply_file_group_log_compactions(blocks, &self.rollback_targets)?;
            self.all_blocks.push(blocks);
        }
        Ok(())
    }

    /// Drop the blocks outside the instant range.
    fn drop_skipped(&mut self) {
        for blocks in &mut self.all_blocks {
            blocks.retain(|block| !block.skipped);
        }
    }

    /// Iterate over all blocks, filtering out rollback blocks and rolled-back data.
    fn iter_valid_blocks(self) -> impl Iterator<Item = LogBlock> {
        let rollback_targets = self.rollback_targets;
        self.all_blocks.into_iter().flatten().filter(move |block| {
            // Skip rollback command blocks (they have no content)
            if block.is_rollback_block() {
                return false;
            }
            // Skip blocks whose instant time was rolled back
            match block.instant_time() {
                Ok(instant) => !rollback_targets.contains(instant),
                // If we can't get the instant time, include the block
                // and let downstream handle the error
                Err(_) => true,
            }
        })
    }
}

fn is_log_compacted(block: &LogBlock) -> bool {
    block
        .header
        .contains_key(&BlockMetadataKey::CompactedBlockTimes)
}

/// [`CollectedBlocks::apply_log_compactions`] for the blocks of one file group.
///
/// Follows Java's `BaseHoodieLogRecordReader`, except that blocks outside the
/// instant range, as archived ones are, still count for what replaces what and
/// where. Java drops a compacted block when all the blocks it replaces are.
fn apply_file_group_log_compactions(
    blocks: Vec<LogBlock>,
    rollback_targets: &HashSet<String>,
) -> Result<Vec<LogBlock>> {
    // Replaced instant to the instant of the block that replaces it. Newest first,
    // so that a compacted block that was compacted again passes on its replacement.
    let mut replaced_by: HashMap<String, String> = HashMap::new();
    for block in blocks.iter().rev() {
        let Some(replaced) = block.header.get(&BlockMetadataKey::CompactedBlockTimes) else {
            continue;
        };
        let instant = block.instant_time()?;
        let last = match replaced_by.get(instant) {
            Some(last) => last.clone(),
            None if block.skipped || rollback_targets.contains(instant) => continue,
            None => instant.to_string(),
        };
        for original in replaced.split(',') {
            replaced_by.insert(original.trim().to_string(), last.clone());
        }
    }

    // Corrupt blocks have no instant time.
    let instant_of = |block: &LogBlock| block.header.get(&BlockMetadataKey::InstantTime).cloned();
    let mut positions: HashMap<String, usize> = HashMap::new();
    for (position, block) in blocks.iter().enumerate() {
        if !is_log_compacted(block)
            && let Some(last) = instant_of(block).and_then(|instant| replaced_by.get(&instant))
        {
            positions.insert(last.clone(), position);
        }
    }

    let mut kept = Vec::with_capacity(blocks.len());
    for (own, block) in blocks.into_iter().enumerate() {
        let instant = instant_of(&block);
        if instant
            .as_ref()
            .is_some_and(|i| replaced_by.contains_key(i))
        {
            continue;
        }
        let position = if is_log_compacted(&block) {
            // Without a block it replaces, its records are in the base file, as in Java.
            match instant.and_then(|i| positions.get(&i).copied()) {
                Some(position) => position,
                None => continue,
            }
        } else {
            own
        };
        kept.push((position, block));
    }
    kept.sort_by_key(|(position, _)| *position);
    Ok(kept.into_iter().map(|(_, block)| block).collect())
}

#[derive(Debug)]
pub struct LogFileScanner {
    hudi_configs: Arc<HudiConfigs>,
    storage: Arc<Storage>,
    /// Keys to narrow HFile log blocks to; see [`LogFileReader::with_key_predicate`].
    key_predicate: Option<KeyPredicate>,
    /// How many log files to read at once. One by default.
    read_concurrency: usize,
    /// Permits shared with other scanners, one held per log file read.
    read_permits: Option<Arc<tokio::sync::Semaphore>>,
}

impl LogFileScanner {
    pub fn new(hudi_configs: Arc<HudiConfigs>, storage: Arc<Storage>) -> Self {
        Self {
            hudi_configs,
            storage,
            key_predicate: None,
            read_concurrency: 1,
            read_permits: None,
        }
    }

    /// Narrow HFile log blocks to `key_predicate` on every file this scanner reads.
    pub(crate) fn with_key_predicate(mut self, key_predicate: Option<KeyPredicate>) -> Self {
        self.key_predicate = key_predicate;
        self
    }

    /// Read up to `read_concurrency` log files at once. Each file is still read
    /// whole, and blocks come back in path order whatever the read order.
    pub(crate) fn with_read_concurrency(mut self, read_concurrency: usize) -> Self {
        self.read_concurrency = read_concurrency;
        self
    }

    /// Hold one of `read_permits` for each log file read, so that scanners
    /// sharing them read no more files at once than it has permits.
    pub(crate) fn with_read_permits(mut self, read_permits: Arc<tokio::sync::Semaphore>) -> Self {
        self.read_permits = Some(read_permits);
        self
    }

    /// Read all blocks from multiple log files and collect rollback targets.
    /// `keep_skipped` also returns the blocks outside `instant_range`, without
    /// their content.
    async fn collect_blocks(
        &self,
        relative_paths: &[String],
        instant_range: &InstantRange,
        keep_skipped: bool,
    ) -> Result<CollectedBlocks> {
        let all_blocks: Vec<Vec<LogBlock>> = crate::util::concurrency::bounded_in_order(
            relative_paths,
            self.read_concurrency,
            |path| async move {
                let _permit = match &self.read_permits {
                    Some(permits) => Some(permits.acquire().await.map_err(|e| {
                        crate::error::CoreError::ReadFileSliceError(format!(
                            "log file read permits closed: {e}"
                        ))
                    })?),
                    None => None,
                };
                let mut reader =
                    LogFileReader::new(self.hudi_configs.clone(), self.storage.clone(), path)
                        .await?
                        .with_key_predicate(self.key_predicate.clone());
                if keep_skipped {
                    reader.read_all_blocks_with_skipped(instant_range).await
                } else {
                    reader.read_all_blocks(instant_range).await
                }
            },
        )
        .await?;

        // Collect rollback targets from command blocks
        let mut rollback_targets: HashSet<String> = HashSet::new();
        for block in all_blocks.iter().flatten() {
            if !block.skipped && block.is_rollback_block() {
                rollback_targets.insert(block.target_instant_time()?.to_string());
            }
        }

        Ok(CollectedBlocks {
            all_blocks,
            rollback_targets,
        })
    }

    /// Detect the content type from collected blocks.
    ///
    /// Returns an error if the log files contain mixed block types (both Arrow-based
    /// and HFile blocks), which is invalid.
    fn detect_content_type(&self, collected: &CollectedBlocks) -> Result<ContentType> {
        let mut has_record_blocks = false;
        let mut has_hfile_blocks = false;
        let mut has_delete_blocks = false;

        for blocks in &collected.all_blocks {
            for block in blocks {
                match block.block_type {
                    BlockType::AvroData | BlockType::ParquetData => {
                        has_record_blocks = true;
                    }
                    BlockType::HfileData => {
                        has_hfile_blocks = true;
                    }
                    BlockType::Delete => {
                        has_delete_blocks = true;
                    }
                    BlockType::Command | BlockType::Corrupted | BlockType::CdcData => {
                        // Supplemental CDC is consumed by the changelog reader.
                    }
                }

                // Only error on actual data format conflict (Arrow vs HFile data blocks).
                // Delete blocks are compatible with both formats.
                if has_record_blocks && has_hfile_blocks {
                    return Err(crate::error::CoreError::LogBlockError(
                        "Log files contain mixed block types (both Arrow-based and HFile blocks), which is invalid".into(),
                    ));
                }
            }
        }

        if has_hfile_blocks {
            Ok(ContentType::HFile)
        } else if has_record_blocks || has_delete_blocks {
            Ok(ContentType::Records)
        } else {
            Ok(ContentType::Empty)
        }
    }

    /// Collect Arrow record batches from blocks.
    fn collect_record_batches(&self, collected: CollectedBlocks) -> Result<ScanResult> {
        // Pre-count batches for capacity
        let mut num_data_batches = 0;
        let mut num_delete_batches = 0;
        for blocks in &collected.all_blocks {
            for block in blocks {
                match block.block_type {
                    BlockType::AvroData | BlockType::ParquetData => {
                        if let Some(records) = block.content.as_records() {
                            num_data_batches += records.num_data_batches();
                        }
                    }
                    BlockType::Delete => {
                        if let Some(records) = block.content.as_records() {
                            num_delete_batches += records.num_delete_batches();
                        }
                    }
                    _ => {}
                }
            }
        }

        // Collect valid record batches
        let mut batches = RecordBatches::new_with_capacity(num_data_batches, num_delete_batches);
        for block in collected.iter_valid_blocks() {
            if block.block_type != BlockType::CdcData
                && let LogBlockContent::Records(records) = block.content
            {
                batches.extend(records);
            }
        }

        Ok(ScanResult::RecordBatches(batches))
    }

    /// Collect HFile records from blocks.
    ///
    /// Delete blocks may appear alongside HFile data (MDT RLI tombstones). Apply them
    /// as empty-value records so callers treat the key as deleted.
    fn collect_hfile_records(&self, collected: CollectedBlocks) -> Result<Vec<HFileRecordGroup>> {
        let mut schemas: HashMap<String, Arc<AvroSchema>> = HashMap::new();
        // HFile records keep their block's schema; delete-block keys become
        // tombstones, which need none.
        let mut groups = Vec::new();
        for block in collected.iter_valid_blocks() {
            match block.content {
                LogBlockContent::HFileRecords(hfile_records) => {
                    let schema = match block.header.get(&BlockMetadataKey::Schema) {
                        Some(json) => Some(match schemas.get(json) {
                            Some(schema) => schema.clone(),
                            None => {
                                let schema =
                                    Arc::new(AvroSchema::parse_str(json).map_err(|e| {
                                        crate::error::CoreError::LogBlockError(format!(
                                            "invalid HFile log block schema: {e}"
                                        ))
                                    })?);
                                schemas.insert(json.clone(), schema.clone());
                                schema
                            }
                        }),
                        None => None,
                    };
                    groups.push(HFileRecordGroup {
                        schema,
                        records: hfile_records,
                    });
                }
                LogBlockContent::Records(batches) if block.block_type == BlockType::Delete => {
                    let mut records = Vec::new();
                    for (batch, _) in &batches.delete_batches {
                        if let Some(keys) = batch
                            .column_by_name("recordKey")
                            .and_then(|c| c.as_any().downcast_ref::<arrow_array::StringArray>())
                        {
                            for i in 0..keys.len() {
                                if !keys.is_null(i) {
                                    records.push(crate::hfile::HFileRecord::from_str_key(
                                        keys.value(i),
                                        Vec::new(),
                                    ));
                                }
                            }
                        }
                    }
                    groups.push(HFileRecordGroup {
                        schema: None,
                        records,
                    });
                }
                _ => {}
            }
        }

        Ok(groups)
    }

    /// Scan metadata-table log files, whose data blocks are HFile blocks.
    ///
    /// Records come grouped in block order with the writer schema of the block
    /// they were read from (its `SCHEMA` header), since blocks written by
    /// another writer may use a different schema than the base file.
    ///
    /// A log-compacted block stands in for the blocks it replaces, which stay in
    /// storage.
    ///
    /// Delete blocks become tombstones even when no HFile block is in range: after an
    /// MDT compaction, a write that only deletes leaves delete-only logs, which the
    /// content detection of [`Self::scan`] would classify as Arrow records.
    pub async fn scan_hfile_records(
        &self,
        relative_paths: Vec<String>,
        instant_range: &InstantRange,
    ) -> Result<Vec<HFileRecordGroup>> {
        let mut collected = self
            .collect_blocks(&relative_paths, instant_range, true)
            .await?;
        collected.apply_log_compactions(&relative_paths)?;
        collected.drop_skipped();
        if collected.all_blocks.iter().flatten().any(|block| {
            matches!(
                block.block_type,
                BlockType::AvroData | BlockType::ParquetData | BlockType::CdcData
            )
        }) {
            return Err(crate::error::CoreError::LogBlockError(
                "metadata table log files must not contain Avro, Parquet, or CDC data blocks"
                    .into(),
            ));
        }
        self.collect_hfile_records(collected)
    }

    /// Scan log files and return the appropriate content type.
    ///
    /// The scanner auto-detects the block type and returns:
    /// - `ScanResult::RecordBatches` for Avro/Parquet/Delete data blocks (regular table reads)
    /// - `ScanResult::HFileRecords` for HFile data blocks (metadata table reads)
    /// - `ScanResult::Empty` if no data blocks found
    ///
    /// # Errors
    ///
    /// Returns an error if the log files contain mixed block types (both Arrow-based
    /// and HFile blocks), which indicates data corruption or misconfiguration.
    pub async fn scan(
        &self,
        relative_paths: Vec<String>,
        instant_range: &InstantRange,
    ) -> Result<ScanResult> {
        let collected = self
            .collect_blocks(&relative_paths, instant_range, false)
            .await?;

        // Detect content type from blocks
        let content_type = self.detect_content_type(&collected)?;

        match content_type {
            ContentType::Records => self.collect_record_batches(collected),
            ContentType::HFile => self.collect_hfile_records(collected).map(|groups| {
                ScanResult::HFileRecords(groups.into_iter().flat_map(|g| g.records).collect())
            }),
            ContentType::Empty => Ok(ScanResult::Empty),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HudiConfigs;
    use crate::file_group::log_file::log_format::LogFormatVersion;
    use crate::file_group::record_batches::RecordBatches;
    use crate::hfile::HFileReader;
    use crate::metadata::table_record::{
        FilesPartitionRecord, decode_files_partition_record_with_schema,
    };
    use crate::storage::util::parse_uri;
    use apache_avro::Schema as AvroSchema;
    use hudi_test::QuickstartTripsTable;
    use std::path::PathBuf;

    // ============================================================================
    // ScanResult unit tests
    // ============================================================================

    #[test]
    fn test_scan_result_is_record_batches() {
        let batches = ScanResult::RecordBatches(RecordBatches::new());
        assert!(batches.is_record_batches());
        assert!(!batches.is_hfile_records());
        assert!(!batches.is_empty());
    }

    #[test]
    fn test_scan_result_is_hfile_records() {
        let records = ScanResult::HFileRecords(vec![]);
        assert!(!records.is_record_batches());
        assert!(records.is_hfile_records());
        assert!(!records.is_empty());
    }

    #[test]
    fn test_scan_result_is_empty() {
        let empty = ScanResult::Empty;
        assert!(!empty.is_record_batches());
        assert!(!empty.is_hfile_records());
        assert!(empty.is_empty());
    }

    #[test]
    fn test_scan_result_unwrap_record_batches_success() {
        let batches = ScanResult::RecordBatches(RecordBatches::new());
        let unwrapped = batches.unwrap_record_batches();
        assert_eq!(unwrapped.num_data_batches(), 0);
    }

    #[test]
    #[should_panic(expected = "called unwrap_record_batches on non-RecordBatches variant")]
    fn test_scan_result_unwrap_record_batches_panic_on_hfile() {
        let records = ScanResult::HFileRecords(vec![]);
        let _ = records.unwrap_record_batches();
    }

    #[test]
    #[should_panic(expected = "called unwrap_record_batches on non-RecordBatches variant")]
    fn test_scan_result_unwrap_record_batches_panic_on_empty() {
        let empty = ScanResult::Empty;
        let _ = empty.unwrap_record_batches();
    }

    #[test]
    fn test_scan_result_unwrap_hfile_records_success() {
        let records = ScanResult::HFileRecords(vec![]);
        let unwrapped = records.unwrap_hfile_records();
        assert!(unwrapped.is_empty());
    }

    #[test]
    #[should_panic(expected = "called unwrap_hfile_records on non-HFileRecords variant")]
    fn test_scan_result_unwrap_hfile_records_panic_on_record_batches() {
        let batches = ScanResult::RecordBatches(RecordBatches::new());
        let _ = batches.unwrap_hfile_records();
    }

    #[test]
    #[should_panic(expected = "called unwrap_hfile_records on non-HFileRecords variant")]
    fn test_scan_result_unwrap_hfile_records_panic_on_empty() {
        let empty = ScanResult::Empty;
        let _ = empty.unwrap_hfile_records();
    }

    // ============================================================================
    // Integration tests
    // ============================================================================

    /// Get the metadata table directory (base path for storage).
    fn metadata_table_dir() -> PathBuf {
        let table_path = QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro();
        PathBuf::from(table_path).join(".hoodie").join("metadata")
    }

    /// Get the files partition directory.
    fn files_partition_dir() -> PathBuf {
        metadata_table_dir().join("files")
    }

    /// Find the latest HFile in the files partition to get the Avro schema.
    fn get_avro_schema_from_hfile() -> AvroSchema {
        let dir = files_partition_dir();
        let mut hfiles: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| {
                e.path()
                    .extension()
                    .map(|ext| ext == "hfile")
                    .unwrap_or(false)
            })
            .collect();
        hfiles.sort_by_key(|e| e.file_name());

        let hfile_path = hfiles.last().expect("No HFile found").path();
        let bytes = std::fs::read(&hfile_path).expect("Failed to read HFile");
        let reader = HFileReader::new(bytes).expect("Failed to create HFileReader");
        reader
            .get_avro_schema()
            .expect("Failed to get schema")
            .expect("No schema in HFile")
            .clone()
    }

    /// Log files for the V8Trips8I3U1D test table's files partition.
    /// These are relative paths from the metadata table directory.
    /// Note: The epoch log file (with timestamp 00000000000000000) is excluded
    /// as it contains no data and has an unparseable timestamp.
    const FILES_PARTITION_LOG_FILES: &[&str] = &[
        "files/.files-0000-0_20251220210108078.log.1_10-999-2838",
        "files/.files-0000-0_20251220210123755.log.1_3-1032-2950",
        "files/.files-0000-0_20251220210125441.log.1_5-1057-3024",
        "files/.files-0000-0_20251220210127080.log.1_3-1082-3100",
        "files/.files-0000-0_20251220210128625.log.1_5-1107-3174",
        "files/.files-0000-0_20251220210129235.log.1_3-1118-3220",
        "files/.files-0000-0_20251220210130911.log.1_3-1149-3338",
    ];

    // Expected record counts per log file (index matches FILES_PARTITION_LOG_FILES)
    const EXPECTED_RECORDS_PER_FILE: &[usize] = &[4, 2, 2, 2, 2, 4, 2];

    // UUIDs for each partition's files
    const CHENNAI_UUID: &str = "6e1d5cc4-c487-487d-abbe-fe9b30b1c0cc";
    const SAN_FRANCISCO_UUID: &str = "036ded81-9ed4-479f-bcea-7145dfa0079b";
    const SAO_PAULO_UUID: &str = "8aa68f7e-afd6-4c94-b86c-8a886552e08d";

    /// The key predicate narrows HFile data blocks and must keep tombstones
    /// for requested keys, including keys that appear only in the delete block.
    /// Tombstones for unrequested keys may or may not be returned.
    #[tokio::test]
    async fn test_scan_hfile_records_key_predicate_keeps_requested_tombstones() -> crate::Result<()>
    {
        use crate::file_group::base_file::reader::KeyPredicate;
        use crate::file_group::log_file::writer::write_log_block;
        use crate::file_group::log_file::{BlockMetadataKey, BlockType};
        use std::collections::{BTreeMap, HashMap};

        let dir = tempfile::tempdir()?;
        let instant = "20260101000000000";
        let entries: Vec<(String, Vec<u8>)> = ["a", "b", "c"]
            .iter()
            .map(|k| (k.to_string(), k.as_bytes().to_vec()))
            .collect();
        let hfile = crate::hfile::HFileWriter::write(&entries, BTreeMap::new())
            .map_err(|e| crate::error::CoreError::HFile(e.to_string()))?;
        let header = HashMap::from([(BlockMetadataKey::InstantTime, instant.to_string())]);
        let mut bytes = write_log_block(BlockType::HfileData, header, &hfile);
        bytes.extend(crate::write::build_delete_log_block(
            instant,
            &[
                ("b".to_string(), String::new()),
                ("d".to_string(), String::new()),
                ("e".to_string(), String::new()),
            ],
            0,
        )?);
        let log = ".f-0_20260101000000000.log.1_0-0-0";
        std::fs::write(dir.path().join(log), bytes)?;

        let storage = Storage::new_with_base_url(parse_uri(dir.path().to_str().unwrap())?)?;
        let scanner =
            LogFileScanner::new(Arc::new(HudiConfigs::empty()), storage).with_key_predicate(Some(
                KeyPredicate::Keys(vec!["b".to_string(), "d".to_string()]),
            ));
        let records = scanner
            .scan_hfile_records(
                vec![log.to_string()],
                &InstantRange::up_to("99991231235959999", "utc"),
            )
            .await?;
        let entries: Vec<(&str, bool)> = records
            .iter()
            .flat_map(|group| &group.records)
            .map(|r| (r.key_as_str().unwrap(), r.value().is_empty()))
            .collect();
        let records_for = |key: &str| -> Vec<bool> {
            entries
                .iter()
                .filter(|(k, _)| *k == key)
                .map(|(_, is_tombstone)| *is_tombstone)
                .collect()
        };
        // `b`'s data record is followed by its tombstone, and `d`'s tombstone
        // survives even though `d` appears only in the delete block.
        assert_eq!(records_for("b"), vec![false, true]);
        assert_eq!(records_for("d"), vec![true]);
        // `a` and `c` were narrowed out of the HFile data block; tombstones for
        // unrequested delete-block keys like `e` may or may not be returned.
        assert!(
            entries
                .iter()
                .all(|(k, is_tombstone)| matches!(*k, "b" | "d") || (*is_tombstone && *k == "e")),
            "unexpected records: {entries:?}"
        );
        Ok(())
    }

    /// Writes one log file per `(file id, instant, replaced instants)`, scans them
    /// with the instants of `valid`, and returns the instants of the blocks read.
    async fn scan_log_compacted(files: &[(&str, &str, &str)], valid: &[&str]) -> Vec<String> {
        use crate::file_group::log_file::writer::write_log_block;
        use std::collections::BTreeMap;

        let dir = tempfile::tempdir().unwrap();
        let mut paths = Vec::new();
        for (file_id, instant, replaced) in files {
            let mut header = HashMap::from([(BlockMetadataKey::InstantTime, instant.to_string())]);
            if !replaced.is_empty() {
                header.insert(BlockMetadataKey::CompactedBlockTimes, replaced.to_string());
            }
            let entries = [(instant.to_string(), b"v".to_vec())];
            let hfile = crate::hfile::HFileWriter::write(&entries, BTreeMap::new()).unwrap();
            let path = format!(".{file_id}_{instant}.log.1_0-0-0");
            let block = write_log_block(BlockType::HfileData, header, &hfile);
            std::fs::write(dir.path().join(&path), block).unwrap();
            paths.push(path);
        }
        let base_url = parse_uri(dir.path().to_str().unwrap()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        LogFileScanner::new(Arc::new(HudiConfigs::empty()), storage)
            .scan_hfile_records(
                paths,
                &InstantRange::exact_match(valid.iter().map(|i| i.to_string()), "utc"),
            )
            .await
            .unwrap()
            .iter()
            .flat_map(|group| &group.records)
            .map(|record| record.key_as_str().unwrap().to_string())
            .collect()
    }

    const I1: &str = "20260101000000001";
    const I2: &str = "20260101000000002";
    const I3: &str = "20260101000000003";
    const I4: &str = "20260101000000004";
    const I5: &str = "20260101000000005";

    #[tokio::test]
    async fn test_a_log_compacted_block_takes_the_place_of_the_newest_block_it_replaces() {
        // `I3` started before the log compaction and completed after it.
        let replaced = format!("{I2},{I1}");
        let files = [
            ("f-0", I1, ""),
            ("f-0", I2, ""),
            ("f-0", I3, ""),
            ("f-0", I4, replaced.as_str()),
        ];
        assert_eq!(
            scan_log_compacted(&files, &[I1, I2, I3, I4]).await,
            [I4, I3]
        );
        // The replaced instants are archived.
        assert_eq!(scan_log_compacted(&files, &[I3, I4]).await, [I4, I3]);
        // The log compaction is not committed.
        assert_eq!(
            scan_log_compacted(&files, &[I1, I2, I3]).await,
            [I1, I2, I3]
        );
    }

    #[tokio::test]
    async fn test_a_log_compacted_block_can_be_compacted_again() {
        let again = format!("{I2},{I3}");
        let files = [
            ("f-0", I1, ""),
            ("f-0", I2, ""),
            ("f-0", I3, I1),
            ("f-0", I4, ""),
            ("f-0", I5, again.as_str()),
        ];
        assert_eq!(
            scan_log_compacted(&files, &[I1, I2, I3, I4, I5]).await,
            [I5, I4]
        );
        // The first log compaction is archived.
        assert_eq!(
            scan_log_compacted(&files, &[I1, I2, I4, I5]).await,
            [I5, I4]
        );
    }

    #[test]
    fn test_a_rolled_back_log_compaction_replaces_nothing() {
        let block = |instant: &str, replaced: Option<&str>| {
            let mut header = HashMap::from([(BlockMetadataKey::InstantTime, instant.to_string())]);
            if let Some(replaced) = replaced {
                header.insert(BlockMetadataKey::CompactedBlockTimes, replaced.to_string());
            }
            LogBlock::new(
                LogFormatVersion::V1,
                BlockType::HfileData,
                header,
                LogBlockContent::Empty,
                HashMap::new(),
            )
        };
        let mut collected = CollectedBlocks {
            all_blocks: vec![vec![block(I1, None)], vec![block(I2, Some(I1))]],
            rollback_targets: HashSet::from([I2.to_string()]),
        };
        let paths = [I1, I2].map(|instant| format!(".f-0_{instant}.log.1_0-0-0"));
        collected.apply_log_compactions(&paths).unwrap();
        let kept: Vec<LogBlock> = collected.iter_valid_blocks().collect();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].instant_time().unwrap(), I1);
    }

    /// The blocks it replaces are in an earlier file slice, merged into the base file.
    #[tokio::test]
    async fn test_a_log_compacted_block_without_a_block_it_replaces_is_dropped() {
        let files = [("f-0", I3, ""), ("f-0", I4, I1)];
        assert_eq!(scan_log_compacted(&files, &[I1, I3, I4]).await, [I3]);
    }

    /// One scan can read several file groups, and one instant writes to them all.
    #[tokio::test]
    async fn test_a_log_compacted_block_replaces_only_blocks_of_its_file_group() {
        let files = [("f-0", I1, ""), ("f-0", I2, I1), ("g-0", I1, "")];
        assert_eq!(scan_log_compacted(&files, &[I1, I2]).await, [I2, I1]);
    }

    #[tokio::test]
    async fn test_scan_metadata_table_log_files() -> crate::Result<()> {
        use crate::metadata::table_record::MetadataRecordType;
        use std::collections::HashMap;

        let metadata_dir = metadata_table_dir();
        let schema = get_avro_schema_from_hfile();

        let dir_url = parse_uri(metadata_dir.to_str().unwrap())?;
        let storage = Storage::new_with_base_url(dir_url)?;
        let hudi_configs = Arc::new(HudiConfigs::empty());
        let scanner = LogFileScanner::new(hudi_configs, Arc::clone(&storage));
        let instant_range = InstantRange::up_to("99991231235959999", "utc");

        // Scan each log file individually and validate record counts
        let mut total_records = 0;
        for (file_idx, log_file) in FILES_PARTITION_LOG_FILES.iter().enumerate() {
            let result = scanner
                .scan(vec![log_file.to_string()], &instant_range)
                .await?;

            match result {
                ScanResult::HFileRecords(records) => {
                    assert_eq!(
                        records.len(),
                        EXPECTED_RECORDS_PER_FILE[file_idx],
                        "Log file {} should have {} records",
                        log_file,
                        EXPECTED_RECORDS_PER_FILE[file_idx]
                    );
                    total_records += records.len();
                }
                ScanResult::RecordBatches(_) => {
                    panic!("Expected HFileRecords, got RecordBatches");
                }
                ScanResult::Empty => {
                    panic!("Expected HFileRecords, got Empty for {log_file}");
                }
            }
        }

        assert_eq!(total_records, 18, "Total records should be 18");

        // Scan all log files together and decode records
        let all_paths: Vec<String> = FILES_PARTITION_LOG_FILES
            .iter()
            .map(|s| s.to_string())
            .collect();
        let result = scanner.scan(all_paths, &instant_range).await?;

        let records = match result {
            ScanResult::HFileRecords(r) => r,
            _ => panic!("Expected HFileRecords from combined scan"),
        };

        assert_eq!(records.len(), 18, "Combined scan should return 18 records");

        // Decode all records and group by key
        let mut records_by_key: HashMap<String, Vec<_>> = HashMap::new();
        for record in &records {
            let decoded = decode_files_partition_record_with_schema(record, &schema)?;
            records_by_key
                .entry(decoded.key.clone())
                .or_default()
                .push(decoded);
        }

        // Validate __all_partitions__ records
        let all_partitions = records_by_key
            .get(FilesPartitionRecord::ALL_PARTITIONS_KEY)
            .expect("Should have __all_partitions__ records");
        assert_eq!(
            all_partitions.len(),
            7,
            "Should have 7 __all_partitions__ records (one per log file)"
        );
        for record in all_partitions {
            assert_eq!(record.record_type, MetadataRecordType::AllPartitions);
        }

        // Validate chennai partition records
        let chennai = records_by_key
            .get("city=chennai")
            .expect("Should have city=chennai records");
        assert_eq!(chennai.len(), 4, "Chennai should have 4 records");
        for record in chennai {
            assert_eq!(record.record_type, MetadataRecordType::Files);
            for (name, info) in &record.files {
                assert!(
                    name.contains(CHENNAI_UUID),
                    "Chennai file should contain UUID: {name}"
                );
                assert!(!info.is_deleted, "Files should not be deleted");
                assert!(info.size > 0, "File size should be > 0");
            }
        }

        // Validate san_francisco partition records
        let sf = records_by_key
            .get("city=san_francisco")
            .expect("Should have city=san_francisco records");
        assert_eq!(sf.len(), 3, "San Francisco should have 3 records");
        for record in sf {
            assert_eq!(record.record_type, MetadataRecordType::Files);
            for (name, info) in &record.files {
                assert!(
                    name.contains(SAN_FRANCISCO_UUID),
                    "San Francisco file should contain UUID: {name}"
                );
                assert!(!info.is_deleted);
            }
        }

        // Validate sao_paulo partition records
        let sp = records_by_key
            .get("city=sao_paulo")
            .expect("Should have city=sao_paulo records");
        assert_eq!(sp.len(), 4, "Sao Paulo should have 4 records");
        for record in sp {
            assert_eq!(record.record_type, MetadataRecordType::Files);
            for (name, info) in &record.files {
                assert!(
                    name.contains(SAO_PAULO_UUID),
                    "Sao Paulo file should contain UUID: {name}"
                );
                assert!(!info.is_deleted);
            }
        }

        // Validate we have exactly 4 partition keys
        assert_eq!(
            records_by_key.len(),
            4,
            "Should have 4 unique keys: __all_partitions__, chennai, san_francisco, sao_paulo"
        );

        Ok(())
    }
}
