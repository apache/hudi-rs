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
//! Metadata table bootstrap and files / record_index / stats partition updates.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use crate::Result;
use crate::config::properties::escape_property;
use crate::file_group::log_file::scanner::{HFileRecordGroup, LogFileScanner};
use crate::file_group::log_file::writer::LogFileWriter;
use crate::file_group::log_file::{BlockMetadataKey, BlockType};
use crate::hfile::{CompressionCodec, HFileBuilder, HFileReader};
use crate::metadata::commit::{HoodieCommitMetadata, HoodieWriteStat};
use crate::metadata::table::column_stats::{
    COLUMN_STATS_COLUMN_LIST_KEY, COLUMN_STATS_MAX_COLUMNS_KEY, ColumnRangeStats,
    MAX_COLUMNS_TO_INDEX, aggregate_partition_stats, coerce_stat_value, column_stats_for_file,
    columns_to_index,
};
use crate::metadata::table::encode::{
    ColumnStatValue, ColumnStatsMetadata, FilesMetadataEntry, RecordIndexEntry, StatsIndexVersion,
    decode_column_stats_entry, encode_all_partitions, encode_column_stats, encode_files_record,
    encode_partition_stats, encode_record_index_location, files_metadata_avro_schema_json,
    hoodie_metadata_schema_json, record_index_metadata_avro_schema_json,
};
use crate::metadata::table::hash::{column_stats_index_key, partition_stats_index_key};
use crate::metadata::table::records::{
    FilesPartitionRecord, MetadataPartitionType, MetadataRecordType,
};
use crate::storage::Storage;
use crate::storage::error::StorageError;
use crate::table::{ReadOptions, Table};
use crate::timeline::instant::{Action, Instant, State};
use crate::timeline::selector::InstantRange;
use crate::util::concurrency::bounded_in_order;
use arrow_schema::Schema;

const METADATA_BASE: &str = ".hoodie/metadata";
const FILES_FILE_ID: &str = "files-0000-0";
/// Java `hoodie.metadata.record.index.min.filegroup.count` default.
pub(crate) const DEFAULT_RLI_NUM_FILE_GROUPS: usize = 10;
/// Java `hoodie.metadata.index.column.stats.file.group.count` default.
pub(crate) const DEFAULT_COLUMN_STATS_NUM_FILE_GROUPS: usize = 2;
/// Java `hoodie.metadata.index.partition.stats.file.group.count` default.
pub(crate) const DEFAULT_PARTITION_STATS_NUM_FILE_GROUPS: usize = 1;

/// Write option for the block compression of every metadata-table HFile: base
/// files, HFile log blocks and compacted bases, under Java's HFile compression
/// key, parsed as Java parses it: an absent or empty value means `GZ`, and a
/// name matches Java's codec names (`gz`, `none`, ...) ignoring case. Only `gz`
/// and `none` are accepted, because this crate's HFile reader and released
/// Java readers decode only those; a table without a metadata table writes no
/// HFile and does not check the value.
///
/// It is read per write and never stored in `hoodie.properties`: readers take
/// the codec from each file's trailer, so files of different codecs coexist.
pub(crate) const HFILE_COMPRESSION_ALGORITHM: &str = "hoodie.hfile.compression.algorithm";

/// Codec of metadata-table HFiles when [`HFILE_COMPRESSION_ALGORITHM`] is unset.
pub(crate) const DEFAULT_METADATA_HFILE_CODEC: CompressionCodec = CompressionCodec::Gzip;

/// Resolve the metadata-table HFile codec from the configured
/// [`HFILE_COMPRESSION_ALGORITHM`].
pub(crate) fn metadata_hfile_codec(value: Option<&str>) -> Result<CompressionCodec> {
    let Some(value) = value.filter(|value| !value.is_empty()) else {
        return Ok(DEFAULT_METADATA_HFILE_CODEC);
    };
    match value.to_ascii_lowercase().as_str() {
        "gz" => Ok(CompressionCodec::Gzip),
        "none" => Ok(CompressionCodec::None),
        _ => Err(crate::error::CoreError::Write(format!(
            "{HFILE_COMPRESSION_ALGORITHM}={value} is not supported: only NONE and GZ are \
             supported for metadata table HFiles for now"
        ))),
    }
}

/// The metadata-table HFile codec a write to `table` uses, or the default when
/// the table has no metadata table, which writes no HFile and so does not
/// check the value.
pub(crate) fn metadata_hfile_codec_for(table: &Table) -> Result<CompressionCodec> {
    if !table.is_metadata_table_enabled() {
        return Ok(DEFAULT_METADATA_HFILE_CODEC);
    }
    metadata_hfile_codec(table.hudi_configs.get_raw(HFILE_COMPRESSION_ALGORITHM))
}

/// Uncompressed size at which a metadata-table HFile cuts a data block, Java's
/// for an HFile log block (`HFileUtils`). A lookup inflates and walks only the
/// blocks its keys fall in, so one block per file would make every lookup that
/// touches a shard decode all of it, on one thread.
const METADATA_HFILE_BLOCK_SIZE: usize = 1024 * 1024;

/// Encode one metadata-table HFile, with the writer schema as file info.
fn encode_metadata_hfile(
    entries: &[(String, Vec<u8>)],
    schema_json: &str,
    codec: CompressionCodec,
) -> Result<Vec<u8>> {
    let mut entries: Vec<&(String, Vec<u8>)> = entries.iter().collect();
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    encode_sorted_metadata_hfile(
        entries
            .into_iter()
            .map(|(key, value)| (key.as_bytes(), value.as_slice())),
        schema_json,
        codec,
        1,
    )
}

/// [`encode_metadata_hfile`] for cells already in ascending key order, its
/// data blocks compressed on up to `compression_threads` threads.
fn encode_sorted_metadata_hfile<'a>(
    cells: impl IntoIterator<Item = (&'a [u8], &'a [u8])>,
    schema_json: &str,
    codec: CompressionCodec,
    compression_threads: usize,
) -> Result<Vec<u8>> {
    let hfile_error =
        |error: crate::hfile::HFileError| crate::error::CoreError::HFile(error.to_string());
    let mut builder = HFileBuilder::new(METADATA_HFILE_BLOCK_SIZE)
        .with_compression(codec)
        .map_err(hfile_error)?
        .with_compression_threads(compression_threads)
        .map_err(hfile_error)?;
    for (key, value) in cells {
        builder.append(key, value).map_err(hfile_error)?;
    }
    builder
        .finish(metadata_hfile_info(schema_json))
        .map_err(hfile_error)
}

fn metadata_hfile_info(schema_json: &str) -> BTreeMap<String, Vec<u8>> {
    BTreeMap::from([("schema".to_string(), schema_json.as_bytes().to_vec())])
}

async fn write_metadata_hfile(
    entries: Vec<(String, Vec<u8>)>,
    schema_json: &str,
    codec: CompressionCodec,
) -> Result<Vec<u8>> {
    let schema_json = schema_json.to_string();
    tokio::task::spawn_blocking(move || encode_metadata_hfile(&entries, &schema_json, codec))
        .await
        .map_err(|e| crate::error::CoreError::Write(format!("metadata HFile task failed: {e}")))?
}

fn column_stats_file_id(shard: usize) -> String {
    format!("col-stats-{shard:04}-0")
}

fn partition_stats_file_id(shard: usize) -> String {
    format!("partition-stats-{shard:04}-0")
}

/// A parquet (or deleted) data file whose column ranges should update MDT stats.
#[derive(Debug, Clone)]
pub struct StatsFileUpdate {
    pub partition_path: String,
    pub file_name: String,
    /// Footer-derived ranges of the written file.
    pub ranges: Vec<ColumnRangeStats>,
}

/// Prefix of a global record index file group id, `record-index-NNNN-0`.
pub(crate) const RECORD_INDEX_FILE_ID_PREFIX: &str = "record-index-";

pub(crate) fn record_index_file_id(shard: usize) -> String {
    format!("{RECORD_INDEX_FILE_ID_PREFIX}{shard:04}-0")
}

/// Java `HoodieTableMetadataUtil.mapRecordKeyToFileGroupIndex` (31-hash, signed i32).
pub(crate) fn map_record_key_to_file_group_index(
    record_key: &str,
    num_file_groups: usize,
) -> usize {
    if num_file_groups <= 1 {
        return 0;
    }
    let mut h: i32 = 0;
    // Java's String.hashCode iterates UTF-16 code units (charAt), not Unicode
    // scalars; supplementary-plane keys must hash to the same shard as Java.
    // An ASCII byte is its own UTF-16 code unit, so ASCII keys skip decoding.
    if record_key.is_ascii() {
        for &byte in record_key.as_bytes() {
            h = h.wrapping_mul(31).wrapping_add(i32::from(byte));
        }
    } else {
        for unit in record_key.encode_utf16() {
            h = h.wrapping_mul(31).wrapping_add(unit as i32);
        }
    }
    (h.unsigned_abs() as usize) % num_file_groups
}

/// Java `HoodieBackedTableMetadataWriter.generateUniqueInstantTime` on a fresh table:
/// `SOLO_COMMIT_TIMESTAMP` plus `offset` millis, zero-padded to 17 digits.
fn bootstrap_instant(offset: usize) -> String {
    format!("{offset:017}")
}

/// Create the metadata table properties and its initial partitions.
///
/// Each MDT partition is initialized in its own deltacommit with a unique
/// instant (`00000000000000000`, `...001`, ...) in Java's enum order:
/// files, column_stats, record_index, partition_stats.
#[allow(clippy::too_many_arguments)]
pub async fn bootstrap_metadata_table(
    data_table_storage: &Storage,
    table_name: &str,
    table_version: isize,
    record_index_enabled: bool,
    column_stats_enabled: bool,
    partition_stats_enabled: bool,
    codec: CompressionCodec,
    timezone: &str,
) -> Result<()> {
    let mdt_name = format!("{table_name}_metadata");
    let checksum = crate::write::create::table_checksum("", &mdt_name);
    // The MDT's table version follows the data table's (Java initializes the
    // MDT meta client with the data write config's version).
    let properties = format!(
        "# Generated by hudi-rs\n\
         hoodie.table.name={}\n\
         hoodie.table.type=MERGE_ON_READ\n\
         hoodie.table.base.file.format=HFILE\n\
         hoodie.table.recordkey.fields=key\n\
         hoodie.populate.meta.fields=false\n\
         hoodie.table.version={table_version}\n\
         hoodie.table.initial.version={table_version}\n\
         hoodie.timeline.layout.version=2\n\
         hoodie.timeline.path=timeline\n\
         hoodie.timeline.history.path=history\n\
         hoodie.archivelog.folder=history\n\
         hoodie.table.keygenerator.type=HOODIE_TABLE_METADATA\n\
         hoodie.compaction.payload.class=org.apache.hudi.metadata.HoodieMetadataPayload\n\
         hoodie.record.merge.mode=CUSTOM\n\
         hoodie.record.merge.strategy.id=00000000-0000-0000-0000-000000000000\n\
         hoodie.datasource.write.drop.partition.columns=false\n\
         hoodie.table.checksum={checksum}\n",
        escape_property(&mdt_name, false)
    );
    data_table_storage
        .put_file(
            &format!("{METADATA_BASE}/.hoodie/hoodie.properties"),
            properties.into_bytes(),
        )
        .await?;
    data_table_storage
        .put_file(
            &format!("{METADATA_BASE}/.hoodie/timeline/.keep"),
            b"".as_slice(),
        )
        .await?;

    // Java initializeFilesPartition on an empty table writes only the
    // __all_partitions__ record with an empty partition list — no "." entry.
    let files_instant = bootstrap_instant(0);
    let all_partitions = encode_all_partitions(Vec::new())?;
    let files_base_name = format!("{FILES_FILE_ID}_0-0-0_{files_instant}.hfile");
    let hfile = encode_metadata_hfile(
        &[(
            FilesPartitionRecord::ALL_PARTITIONS_KEY.to_string(),
            all_partitions,
        )],
        files_metadata_avro_schema_json()?,
        codec,
    )?;
    let files_base_size = hfile.len() as i64;
    crate::write::ensure_partition_metadata(
        data_table_storage,
        &format!("{METADATA_BASE}/files"),
        &files_instant,
    )
    .await?;
    data_table_storage
        .put_file(&format!("{METADATA_BASE}/files/{files_base_name}"), hfile)
        .await?;
    write_metadata_commit(
        data_table_storage,
        &files_instant,
        HashMap::from([(
            "files".to_string(),
            vec![HoodieWriteStat {
                file_id: Some(FILES_FILE_ID.to_string()),
                path: Some(format!("files/{files_base_name}")),
                base_file: Some(files_base_name),
                prev_commit: Some("null".to_string()),
                num_writes: Some(1),
                total_write_bytes: Some(files_base_size),
                file_size_in_bytes: Some(files_base_size),
                partition_path: Some("files".to_string()),
                ..Default::default()
            }],
        )]),
        timezone,
    )
    .await?;

    // Remaining partitions in Java MetadataPartitionType enum order, each with
    // the next unique bootstrap instant and its own deltacommit.
    let mut next_offset = 1usize;
    if column_stats_enabled {
        bootstrap_empty_hfile_partition(
            data_table_storage,
            &bootstrap_instant(next_offset),
            MetadataPartitionType::ColumnStats.partition_name(),
            DEFAULT_COLUMN_STATS_NUM_FILE_GROUPS,
            &column_stats_file_id,
            hoodie_metadata_schema_json()?,
            codec,
            timezone,
        )
        .await?;
        next_offset += 1;
    }
    if record_index_enabled {
        bootstrap_empty_hfile_partition(
            data_table_storage,
            &bootstrap_instant(next_offset),
            MetadataPartitionType::RecordIndex.partition_name(),
            DEFAULT_RLI_NUM_FILE_GROUPS,
            &record_index_file_id,
            record_index_metadata_avro_schema_json()?,
            codec,
            timezone,
        )
        .await?;
        next_offset += 1;
    }
    if partition_stats_enabled {
        bootstrap_empty_hfile_partition(
            data_table_storage,
            &bootstrap_instant(next_offset),
            MetadataPartitionType::PartitionStats.partition_name(),
            DEFAULT_PARTITION_STATS_NUM_FILE_GROUPS,
            &partition_stats_file_id,
            hoodie_metadata_schema_json()?,
            codec,
            timezone,
        )
        .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn bootstrap_empty_hfile_partition(
    storage: &Storage,
    instant: &str,
    partition_name: &str,
    num_file_groups: usize,
    file_id_fn: &(dyn Fn(usize) -> String + Sync),
    schema_json: &str,
    codec: CompressionCodec,
    timezone: &str,
) -> Result<()> {
    crate::write::ensure_partition_metadata(
        storage,
        &format!("{METADATA_BASE}/{partition_name}"),
        instant,
    )
    .await?;
    // Every shard's base file is the same empty HFile, so it is encoded once.
    let empty = bytes::Bytes::from(encode_metadata_hfile(&[], schema_json, codec)?);
    let size = empty.len() as i64;
    // Every put is awaited before a failure is reported, so none of them lands
    // after the caller has removed the partial metadata table.
    let stats = futures::future::join_all((0..num_file_groups).map(|shard| {
        let empty = empty.clone();
        async move {
            let file_id = file_id_fn(shard);
            let base_name = format!("{file_id}_0-0-0_{instant}.hfile");
            storage
                .put_file(
                    &format!("{METADATA_BASE}/{partition_name}/{base_name}"),
                    empty,
                )
                .await?;
            Ok(HoodieWriteStat {
                file_id: Some(file_id),
                path: Some(format!("{partition_name}/{base_name}")),
                base_file: Some(base_name),
                prev_commit: Some("null".to_string()),
                num_writes: Some(0),
                total_write_bytes: Some(size),
                file_size_in_bytes: Some(size),
                partition_path: Some(partition_name.to_string()),
                ..Default::default()
            })
        }
    }))
    .await
    .into_iter()
    .collect::<Result<Vec<_>>>()?;
    write_metadata_commit(
        storage,
        instant,
        HashMap::from([(partition_name.to_string(), stats)]),
        timezone,
    )
    .await
}

/// How a metadata table log file of a write is stored. Its name holds the
/// write's instant alone, so two runners of one table service instant name
/// their logs alike.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum LogPut<'a> {
    /// Store it whatever is there, as a data write does.
    #[default]
    Overwrite,
    /// Refuse it when the log exists: a table service runner another one
    /// overtook must not replace that runner's log. The logs stored are
    /// recorded, so a write refused for one log removes the others it stored,
    /// which the other runner's delta commit would otherwise take in.
    CreateOnly(&'a std::sync::Mutex<Vec<CreatedLog>>),
}

/// A log a [`LogPut::CreateOnly`] put stored, with a digest of its bytes.
/// A refused runner removes it only while no other runner holds the instant
/// (see `table_service::remove_refused_metadata_logs`), and only while it
/// still holds these bytes.
#[derive(Clone, Debug)]
pub(crate) struct CreatedLog {
    pub(crate) path: String,
    digest: u64,
}

fn log_digest(bytes: &[u8]) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}

/// Remove `logs`, each only while it still holds the bytes this runner
/// stored. The digest alone cannot tell this runner's log from another
/// runner's with the same bytes, as two runners' partition stats logs often
/// are, so the caller first makes sure no other runner holds the instant.
pub(crate) async fn remove_created_logs(storage: &Storage, logs: &[CreatedLog]) {
    for log in logs {
        let ours = match storage.get_file_data(&log.path).await {
            Ok(bytes) => log_digest(&bytes) == log.digest,
            Err(_) => false,
        };
        if ours {
            let _ = storage.delete_file(&log.path).await;
        }
    }
}

/// The paths, from the metadata table's base, that the write stats of
/// `instant`'s completed metadata delta commit name, or `None` while it has
/// none completed.
pub(crate) async fn committed_metadata_paths(
    storage: &Storage,
    instant: &str,
) -> Result<Option<std::collections::HashSet<String>>> {
    let timeline = format!("{METADATA_BASE}/.hoodie/timeline");
    let files = match storage.list_files(Some(&timeline)).await {
        Ok(files) => files,
        Err(StorageError::ObjectStoreError(object_store::Error::NotFound { .. })) => {
            return Ok(None);
        }
        Err(error) => return Err(error.into()),
    };
    let Some(completed) = files.into_iter().find(|file| {
        file.name.starts_with(&format!("{instant}_")) && file.name.ends_with(".deltacommit")
    }) else {
        return Ok(None);
    };
    let metadata = HoodieCommitMetadata::from_avro_bytes(
        &storage
            .get_file_data(&format!("{timeline}/{}", completed.name))
            .await?,
    )?;
    Ok(Some(
        metadata
            .partition_to_write_stats
            .unwrap_or_default()
            .into_values()
            .flatten()
            .filter_map(|stat| stat.path)
            .collect(),
    ))
}

/// Remove those of `logs` that `instant`'s completed metadata delta commit
/// does not name, each only while it still holds the bytes this runner
/// stored: a runner refused after another completed the instant may have
/// stored a log in a file group that runner never wrote, which the completed
/// instant would otherwise hand to readers. A log the commit names is the
/// completing runner's, whatever its bytes. Without a completed delta commit
/// nothing is removed: a runner holding the instant may still name any of
/// them, and removes at its completion what it does not
/// ([`crate::write::rollback::remove_unnamed_metadata_logs`]).
pub(crate) async fn remove_uncommitted_created_logs(
    storage: &Storage,
    instant: &str,
    logs: &[CreatedLog],
) -> Result<()> {
    let Some(named) = committed_metadata_paths(storage, instant).await? else {
        return Ok(());
    };
    let uncommitted: Vec<CreatedLog> = logs
        .iter()
        .filter(|log| {
            let relative = log
                .path
                .strip_prefix(&format!("{METADATA_BASE}/"))
                .unwrap_or(&log.path);
            !named.contains(relative)
        })
        .cloned()
        .collect();
    remove_created_logs(storage, &uncommitted).await;
    Ok(())
}

async fn put_log(storage: &Storage, path: &str, block: Vec<u8>, mode: LogPut<'_>) -> Result<()> {
    match mode {
        LogPut::Overwrite => Ok(storage.put_file(path, block).await?),
        LogPut::CreateOnly(created) => {
            let digest = log_digest(&block);
            match storage.put_file_if_absent(path, block).await {
                Ok(()) => {}
                // A log with these very bytes, which a refused runner of the
                // instant left, is the log this runner would store: it is
                // taken as stored rather than refusing the instant.
                Err(StorageError::AlreadyExists(..))
                    if storage
                        .get_file_data(path)
                        .await
                        .is_ok_and(|existing| log_digest(&existing) == digest) => {}
                Err(error) => return Err(crate::write::instant_conflict(error)),
            }
            created
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(CreatedLog {
                    path: path.to_string(),
                    digest,
                });
            Ok(())
        }
    }
}

/// Apply file additions and deletions to the metadata table files partition.
///
/// Returns the `files` partition write stats for the caller's single MDT
/// deltacommit (see [`write_metadata_commit`]).
///
/// `mode` is how its log is stored.
pub(crate) async fn update_files_partition_entries(
    data_storage: &Storage,
    instant: &str,
    files: &[(String, String, i64, bool)],
    codec: CompressionCodec,
    mode: LogPut<'_>,
) -> Result<Vec<HoodieWriteStat>> {
    let mut by_partition: BTreeMap<String, Vec<FilesMetadataEntry>> = BTreeMap::new();
    for (partition, file_name, size, is_deleted) in files {
        let partition = if partition.is_empty() {
            FilesPartitionRecord::NON_PARTITIONED_NAME.to_string()
        } else {
            partition.clone()
        };
        by_partition
            .entry(partition)
            .or_default()
            .push(FilesMetadataEntry {
                name: file_name.clone(),
                size: *size,
                is_deleted: *is_deleted,
            });
    }
    let partitions = by_partition.keys().cloned().collect::<Vec<_>>();
    let all_partition_entries: Vec<FilesMetadataEntry> = partitions
        .iter()
        .map(|name| FilesMetadataEntry {
            name: name.clone(),
            size: 0,
            is_deleted: false,
        })
        .collect();
    let mut entries = vec![(
        FilesPartitionRecord::ALL_PARTITIONS_KEY.to_string(),
        encode_files_record(
            FilesPartitionRecord::ALL_PARTITIONS_KEY,
            MetadataRecordType::AllPartitions,
            all_partition_entries,
        )?,
    )];
    for (partition, files) in by_partition {
        entries.push((
            partition.clone(),
            encode_files_record(&partition, MetadataRecordType::Files, files)?,
        ));
    }
    let schema_json = files_metadata_avro_schema_json()?.to_string();
    let num_writes = entries.len() as i64;
    let hfile = write_metadata_hfile(entries, &schema_json, codec).await?;
    // Java HFile data blocks embed SCHEMA (ordinal 2) alongside INSTANT_TIME.
    let block = LogFileWriter::write_log_block(
        BlockType::HfileData,
        HashMap::from([
            (BlockMetadataKey::InstantTime, instant.to_string()),
            (BlockMetadataKey::Schema, schema_json),
        ]),
        &hfile,
    );
    let log_name = format!(".{FILES_FILE_ID}_{instant}.log.1_0-0-0");
    let log_rel = format!("files/{log_name}");
    let log_size = block.len() as i64;
    put_log(
        data_storage,
        &format!("{METADATA_BASE}/{log_rel}"),
        block,
        mode,
    )
    .await?;
    Ok(vec![HoodieWriteStat {
        file_id: Some(FILES_FILE_ID.to_string()),
        path: Some(log_rel),
        log_files: Some(vec![log_name]),
        prev_commit: Some("null".to_string()),
        num_writes: Some(num_writes),
        total_write_bytes: Some(log_size),
        file_size_in_bytes: Some(log_size),
        partition_path: Some("files".to_string()),
        ..Default::default()
    }])
}

/// The `files` partition records of a clean (Java
/// `convertMetadataToFilesPartitionRecords(HoodieCleanMetadata)`): for each
/// partition in `partitions`, given as (partition path, deleted file names,
/// whether the partition was deleted), a record marking its files deleted, or
/// a delete of its record when the partition went; and when any went, a
/// partition list record marking them deleted. Unlike a write's, it lists no
/// partition as live.
///
/// Returns the `files` partition write stats for the clean's metadata delta
/// commit, none when there is nothing to record. `mode` is how its log is
/// stored.
pub(crate) async fn update_files_partition_for_clean(
    data_storage: &Storage,
    instant: &str,
    partitions: &[(String, Vec<String>, bool)],
    codec: CompressionCodec,
    mode: LogPut<'_>,
) -> Result<Vec<HoodieWriteStat>> {
    let key_of = |partition: &str| {
        if partition.is_empty() {
            FilesPartitionRecord::NON_PARTITIONED_NAME.to_string()
        } else {
            partition.to_string()
        }
    };
    let mut entries = Vec::new();
    let mut deleted_keys = Vec::new();
    for (partition, files, partition_deleted) in partitions {
        let key = key_of(partition);
        if *partition_deleted {
            deleted_keys.push(key);
            continue;
        }
        let deleted = files.iter().map(|name| FilesMetadataEntry {
            name: name.clone(),
            size: 0,
            is_deleted: true,
        });
        entries.push((
            key.clone(),
            encode_files_record(&key, MetadataRecordType::Files, deleted)?,
        ));
    }
    if !deleted_keys.is_empty() {
        let listed = deleted_keys.iter().map(|key| FilesMetadataEntry {
            name: key.clone(),
            size: 0,
            is_deleted: true,
        });
        entries.push((
            FilesPartitionRecord::ALL_PARTITIONS_KEY.to_string(),
            encode_files_record(
                FilesPartitionRecord::ALL_PARTITIONS_KEY,
                MetadataRecordType::AllPartitions,
                listed,
            )?,
        ));
    }
    if entries.is_empty() {
        return Ok(Vec::new());
    }
    let num_writes = (entries.len() + deleted_keys.len()) as i64;
    let schema_json = files_metadata_avro_schema_json()?.to_string();
    let hfile = write_metadata_hfile(entries, &schema_json, codec).await?;
    // Java appends the records with a payload as a data block, then the
    // deleted ones as a delete block keyed in the `files` partition.
    let mut block = LogFileWriter::write_log_block(
        BlockType::HfileData,
        HashMap::from([
            (BlockMetadataKey::InstantTime, instant.to_string()),
            (BlockMetadataKey::Schema, schema_json),
        ]),
        &hfile,
    );
    if !deleted_keys.is_empty() {
        let files = MetadataPartitionType::Files.partition_name();
        let keys: Vec<(&str, &str)> = deleted_keys
            .iter()
            .map(|key| (key.as_str(), files))
            .collect();
        block.extend(crate::write::build_delete_log_block(instant, &keys, 0)?);
    }
    let log_name = format!(".{FILES_FILE_ID}_{instant}.log.1_0-0-0");
    let log_rel = format!("files/{log_name}");
    let log_size = block.len() as i64;
    put_log(
        data_storage,
        &format!("{METADATA_BASE}/{log_rel}"),
        block,
        mode,
    )
    .await?;
    Ok(vec![HoodieWriteStat {
        file_id: Some(FILES_FILE_ID.to_string()),
        path: Some(log_rel),
        log_files: Some(vec![log_name]),
        prev_commit: Some("null".to_string()),
        num_writes: Some(num_writes),
        total_write_bytes: Some(log_size),
        file_size_in_bytes: Some(log_size),
        partition_path: Some("files".to_string()),
        ..Default::default()
    }])
}

/// Record keys one write placed in a single data file, so they share one
/// record index location.
pub(crate) struct RecordIndexInserts {
    pub partition_path: String,
    pub file_id: String,
    /// Instant time as epoch millis (Hudi RLI wire format).
    pub instant_time_millis: i64,
    pub record_keys: Vec<String>,
}

/// Append record-index put/delete entries and per-file `inserts`.
///
/// Puts are HFile data blocks. Deletes are v3 delete log blocks — never type-5
/// records with null `recordIndexMetadata`, which NPEs Java's RLI reader.
///
/// Returns the `record_index` partition write stats for the caller's single
/// MDT deltacommit (see [`write_metadata_commit`]). Keys are routed over
/// `num_groups` shards, the partition's shard modulus. At most
/// `max_parallelism` tasks route keys, and at most `max_parallelism` shards
/// are built at once.
#[cfg(test)]
pub async fn update_record_index(
    data_storage: &Storage,
    instant: &str,
    entries: Vec<RecordIndexEntry>,
    inserts: Vec<RecordIndexInserts>,
    num_groups: usize,
    max_parallelism: usize,
    codec: CompressionCodec,
) -> Result<Vec<HoodieWriteStat>> {
    update_record_index_behind(
        data_storage,
        instant,
        entries,
        inserts,
        num_groups,
        max_parallelism,
        codec,
        None,
    )
    .await
}

/// Opens once the files a record index update describes are stored: `true`
/// when all of them were, `false` when the write failed.
pub(crate) type RecordIndexGate =
    futures::future::Shared<futures::channel::oneshot::Receiver<bool>>;

/// [`update_record_index`], building the shards right away but putting none
/// of their logs before `gate`, if given, opens with `true`, so a write can
/// build its record index while it stores its data files and still store
/// metadata after data. A gate that opens with `false`, or is dropped, puts
/// nothing.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn update_record_index_behind(
    data_storage: &Storage,
    instant: &str,
    entries: Vec<RecordIndexEntry>,
    inserts: Vec<RecordIndexInserts>,
    num_groups: usize,
    max_parallelism: usize,
    codec: CompressionCodec,
    gate: Option<RecordIndexGate>,
) -> Result<Vec<HoodieWriteStat>> {
    put_record_index(
        data_storage,
        instant,
        entries,
        inserts,
        num_groups,
        max_parallelism,
        codec,
        gate,
        LogPut::Overwrite,
    )
    .await
}

/// [`update_record_index`] with its logs stored as `log_put` says, for a
/// table service whose logs another runner of the instant may have stored.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn update_record_index_with(
    data_storage: &Storage,
    instant: &str,
    entries: Vec<RecordIndexEntry>,
    inserts: Vec<RecordIndexInserts>,
    num_groups: usize,
    max_parallelism: usize,
    codec: CompressionCodec,
    log_put: LogPut<'_>,
) -> Result<Vec<HoodieWriteStat>> {
    put_record_index(
        data_storage,
        instant,
        entries,
        inserts,
        num_groups,
        max_parallelism,
        codec,
        None,
        log_put,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn put_record_index(
    data_storage: &Storage,
    instant: &str,
    entries: Vec<RecordIndexEntry>,
    inserts: Vec<RecordIndexInserts>,
    num_groups: usize,
    max_parallelism: usize,
    codec: CompressionCodec,
    gate: Option<RecordIndexGate>,
    log_put: LogPut<'_>,
) -> Result<Vec<HoodieWriteStat>> {
    if entries.is_empty() && inserts.is_empty() {
        return Ok(Vec::new());
    }
    // `inserts` are routed after the puts in `entries`, so a key in both would
    // resolve to its `inserts` location; no caller sends puts through both.
    debug_assert!(
        inserts.is_empty() || entries.iter().all(|entry| entry.is_deleted),
        "record index puts arrive through either `entries` or `inserts`, not both"
    );
    let schema_json = record_index_metadata_avro_schema_json()?.to_string();
    let mut deletes_by_shard: Vec<Vec<(String, String)>> = vec![Vec::new(); num_groups];
    // Consecutive puts at one location form one run, so its payload is
    // encoded once rather than per key.
    let mut runs: Vec<RecordIndexInserts> = Vec::new();
    for entry in entries {
        if entry.is_deleted {
            let shard = map_record_key_to_file_group_index(&entry.record_key, num_groups);
            // DeleteRecord.partitionPath is the MDT partition (Java HoodieKey for RLI deletes).
            deletes_by_shard[shard].push((
                entry.record_key,
                MetadataPartitionType::RecordIndex
                    .partition_name()
                    .to_string(),
            ));
            continue;
        }
        match runs.last_mut() {
            Some(run)
                if run.instant_time_millis == entry.instant_time_millis
                    && run.file_id == entry.file_id
                    && run.partition_path == entry.partition_path =>
            {
                run.record_keys.push(entry.record_key);
            }
            _ => runs.push(RecordIndexInserts {
                partition_path: entry.partition_path,
                file_id: entry.file_id,
                instant_time_millis: entry.instant_time_millis,
                record_keys: vec![entry.record_key],
            }),
        }
    }
    runs.extend(inserts);

    use futures::StreamExt;
    let parallelism = crate::util::concurrency::available_cores()
        .min(max_parallelism)
        .max(1);

    let RoutedPuts {
        payloads,
        mut puts_by_shard,
    } = route_record_index_puts(runs, num_groups, parallelism).await?;
    let payloads = std::sync::Arc::new(payloads);

    let shards: Vec<usize> = (0..num_groups)
        .filter(|&shard| !puts_by_shard[shard].is_empty() || !deletes_by_shard[shard].is_empty())
        .collect();
    // Building a shard's blocks (sorting its keys, encoding the HFile) is
    // CPU-only and runs on the blocking pool, and each shard's log is put as
    // soon as it is built, so the puts overlap: up to one shard per core (and
    // no more than `max_parallelism`) is being built or written at once. With
    // fewer shards than cores, each compresses its data blocks on its share of
    // the cores.
    let compression_threads = std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .div_ceil(shards.len().clamp(1, parallelism));
    let mut writes = futures::stream::iter(shards)
        .map(|shard| {
            let puts = std::mem::take(&mut puts_by_shard[shard]);
            let deletes = std::mem::take(&mut deletes_by_shard[shard]);
            let payloads = payloads.clone();
            let schema_json = schema_json.clone();
            let block_instant = instant.to_string();
            let gate = gate.clone();
            let build = tokio::task::spawn_blocking(move || -> Result<(Vec<u8>, i64)> {
                let instant = block_instant;
                let cells: Vec<&(usize, String)> = puts.iter().flatten().collect();
                let cells = sorted_by_key(&cells);
                let mut log_bytes = Vec::new();
                let mut num_writes = 0i64;
                if !cells.is_empty() {
                    num_writes += cells.len() as i64;
                    let hfile = encode_sorted_metadata_hfile(
                        cells
                            .iter()
                            .map(|(run, key)| (key.as_bytes(), payloads[*run].as_slice())),
                        &schema_json,
                        codec,
                        compression_threads,
                    )?;
                    log_bytes = LogFileWriter::write_log_block(
                        BlockType::HfileData,
                        HashMap::from([
                            (BlockMetadataKey::InstantTime, instant.clone()),
                            (BlockMetadataKey::Schema, schema_json),
                        ]),
                        &hfile,
                    );
                }
                if !deletes.is_empty() {
                    num_writes += deletes.len() as i64;
                    log_bytes.extend(crate::write::build_delete_log_block(&instant, &deletes, 0)?);
                }
                Ok((log_bytes, num_writes))
            });
            async move {
                let (log_bytes, num_writes) = build.await.map_err(|e| {
                    crate::error::CoreError::Write(format!("record index shard build failed: {e}"))
                })??;
                if log_bytes.is_empty() {
                    return Ok::<_, crate::error::CoreError>(None);
                }
                if let Some(gate) = gate
                    && gate.await != Ok(true)
                {
                    return Ok(None);
                }
                let file_id = record_index_file_id(shard);
                let log_name = format!(".{file_id}_{instant}.log.1_0-0-0");
                let log_rel = format!("record_index/{log_name}");
                let log_size = log_bytes.len() as i64;
                put_log(
                    data_storage,
                    &format!("{METADATA_BASE}/{log_rel}"),
                    log_bytes,
                    log_put,
                )
                .await?;
                Ok(Some(HoodieWriteStat {
                    file_id: Some(file_id),
                    path: Some(log_rel),
                    log_files: Some(vec![log_name]),
                    prev_commit: Some("null".to_string()),
                    num_writes: Some(num_writes),
                    total_write_bytes: Some(log_size),
                    file_size_in_bytes: Some(log_size),
                    partition_path: Some("record_index".to_string()),
                    ..Default::default()
                }))
            }
        })
        .buffered(parallelism);
    // In shard order, as the stream yields them. Every shard is awaited
    // before a failure is reported, so no put is dropped while in flight.
    let mut stats = Vec::new();
    let mut first_error = None;
    while let Some(stat) = writes.next().await {
        match stat {
            Ok(stat) => stats.extend(stat),
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(stats),
    }
}

/// `cells` in ascending key order. Equal keys keep their order in `cells`,
/// since readers take the last entry of a key.
///
/// Keys are compared by their first eight bytes held inline first, and only
/// on a tie by the bytes behind the pointer, so most comparisons of a large
/// shard stay in one array instead of loading two keys from the heap.
fn sorted_by_key<'a>(cells: &[&'a (usize, String)]) -> Vec<&'a (usize, String)> {
    fn prefix(key: &str) -> u64 {
        let mut bytes = [0u8; 8];
        let len = key.len().min(8);
        bytes[..len].copy_from_slice(&key.as_bytes()[..len]);
        u64::from_be_bytes(bytes)
    }
    let mut order: Vec<(u64, usize)> = cells
        .iter()
        .enumerate()
        .map(|(index, (_, key))| (prefix(key), index))
        .collect();
    order.sort_unstable_by(|left, right| {
        left.0
            .cmp(&right.0)
            .then_with(|| cells[left.1].1.as_bytes().cmp(cells[right.1].1.as_bytes()))
            .then(left.1.cmp(&right.1))
    });
    order.into_iter().map(|(_, index)| cells[index]).collect()
}

/// Record keys routed to one record index shard, each tagged with the index
/// of its run's payload.
type ShardKeys = Vec<(usize, String)>;

/// Record index puts routed to shards.
struct RoutedPuts {
    /// Each run's record index payload, by run index.
    payloads: Vec<Vec<u8>>,
    /// Per shard, its keys from each routing task in task order.
    puts_by_shard: Vec<Vec<ShardKeys>>,
}

/// Route `runs` to shards on the blocking pool, a contiguous slice of runs
/// per task and at most `tasks` tasks. Each shard sees its keys in input
/// order, which keeps the order of equal keys (a key written to two files)
/// through the stable sort of a shard's keys.
async fn route_record_index_puts(
    runs: Vec<RecordIndexInserts>,
    num_groups: usize,
    tasks: usize,
) -> Result<RoutedPuts> {
    let total_keys: usize = runs.iter().map(|run| run.record_keys.len()).sum();
    let keys_per_task = total_keys.div_ceil(tasks.max(1)).max(1);
    let mut routing = Vec::new();
    let mut task_runs = Vec::new();
    let mut task_keys = 0;
    let mut first_run = 0;
    for (index, run) in runs.into_iter().enumerate() {
        task_keys += run.record_keys.len();
        task_runs.push(run);
        if task_keys >= keys_per_task {
            let batch = std::mem::take(&mut task_runs);
            routing.push(tokio::task::spawn_blocking(move || {
                route_record_index_runs(first_run, batch, num_groups)
            }));
            first_run = index + 1;
            task_keys = 0;
        }
    }
    if !task_runs.is_empty() {
        routing.push(tokio::task::spawn_blocking(move || {
            route_record_index_runs(first_run, task_runs, num_groups)
        }));
    }
    let mut payloads = Vec::new();
    let mut puts_by_shard: Vec<Vec<ShardKeys>> = vec![Vec::new(); num_groups];
    for task in routing {
        let (task_payloads, buckets) = task.await.map_err(|e| {
            crate::error::CoreError::Write(format!("record index routing failed: {e}"))
        })?;
        payloads.extend(task_payloads);
        for (shard, bucket) in buckets.into_iter().enumerate() {
            if !bucket.is_empty() {
                puts_by_shard[shard].push(bucket);
            }
        }
    }
    Ok(RoutedPuts {
        payloads,
        puts_by_shard,
    })
}

/// Encode each run's record index payload and move its keys into per-shard
/// buckets, each key tagged with its run's index among all runs (`first_run`
/// is the index of `runs[0]`).
fn route_record_index_runs(
    first_run: usize,
    runs: Vec<RecordIndexInserts>,
    num_groups: usize,
) -> (Vec<Vec<u8>>, Vec<ShardKeys>) {
    let mut payloads = Vec::with_capacity(runs.len());
    let mut buckets: Vec<ShardKeys> = vec![Vec::new(); num_groups];
    for (offset, run) in runs.into_iter().enumerate() {
        payloads.push(encode_record_index_location(
            &run.partition_path,
            &run.file_id,
            run.instant_time_millis,
        ));
        for record_key in run.record_keys {
            let shard = map_record_key_to_file_group_index(&record_key, num_groups);
            buckets[shard].push((first_run + offset, record_key));
        }
    }
    (payloads, buckets)
}

/// The shard modulus implied by a partition's committed slices: the number of
/// distinct shard ids, or `default` when there are none.
///
/// Keys are routed by hashing modulo this count, so a gap in the shard ids is
/// an error rather than a smaller count: with shard 5 of 10 missing, a count of
/// 9 would send most keys to intact shards that do not hold them. A missing
/// highest shard cannot be told from a smaller partition, since nothing on
/// disk records the count; Java routes by the listed count as well.
pub(crate) fn shard_count_from_slices(
    slices: &[(String, Option<String>, Vec<String>)],
    file_id_prefix: &str,
    default: usize,
) -> Result<usize> {
    let mut shards = std::collections::BTreeSet::new();
    for (file_id, _, _) in slices {
        if let Some(rest) = file_id.strip_prefix(file_id_prefix)
            && let Some(shard_str) = rest.get(..4)
            && let Ok(shard) = shard_str.parse::<usize>()
        {
            shards.insert(shard);
        }
    }
    let Some(&highest) = shards.last() else {
        return Ok(default);
    };
    if highest + 1 != shards.len() {
        let missing: Vec<usize> = (0..highest).filter(|s| !shards.contains(s)).collect();
        return Err(crate::error::CoreError::MetadataTable(format!(
            "metadata table file groups {file_id_prefix}NNNN are missing shards {missing:?} \
             below the highest listed shard {highest}, so keys cannot be routed to them"
        )));
    }
    Ok(shards.len())
}

/// Refuse to write a table whose metadata table has a layout this writer does
/// not maintain: other index partitions would go stale, a partition an async
/// indexer is still building would miss the write, and a partitioned record
/// index hashes keys per data partition into file groups this writer cannot
/// address.
pub(crate) async fn ensure_supported_metadata_layout(table: &Table) -> Result<()> {
    use crate::config::table::HudiTableConfig::MetadataTablePartitions;
    use crate::error::CoreError;
    if !table.is_metadata_table_enabled() {
        return Ok(());
    }
    let supported = [
        MetadataPartitionType::Files,
        MetadataPartitionType::ColumnStats,
        MetadataPartitionType::PartitionStats,
        MetadataPartitionType::RecordIndex,
    ]
    .map(|partition| partition.partition_name());
    let partitions: Vec<String> = table
        .hudi_configs
        .get_or_default(MetadataTablePartitions)
        .into();
    if let Some(partition) = partitions.iter().find(|p| !supported.contains(&p.as_str())) {
        return Err(CoreError::Unsupported(format!(
            "writing a table whose metadata table has the '{partition}' partition \
             ({}) is not supported; supported partitions are {}",
            MetadataTablePartitions.as_ref(),
            supported.join(", ")
        )));
    }
    let inflight_key = "hoodie.table.metadata.partitions.inflight";
    if let Some(inflight) = table
        .hudi_configs
        .as_options()
        .get(inflight_key)
        .filter(|value| value.split(',').any(|p| !p.trim().is_empty()))
    {
        return Err(CoreError::Unsupported(format!(
            "writing a table whose metadata table partitions are still being built \
             ({inflight_key}={inflight}) is not supported"
        )));
    }
    if crate::index::is_record_index_enabled(table) {
        let partition = MetadataPartitionType::RecordIndex.partition_name();
        let (slices, _) = mdt_partition_latest_slices_for_write(table, partition).await?;
        for (file_id, _, _) in slices {
            if !is_global_record_index_file_id(&file_id) {
                return Err(CoreError::Unsupported(format!(
                    "writing a table with a partitioned record index \
                     (hoodie.metadata.record.level.index.enable, file group '{file_id}') \
                     is not supported"
                )));
            }
        }
    }
    Ok(())
}

/// Java names global record index file groups `record-index-NNNN-0` and
/// partitioned ones `record-index-<escapedPartition>-NNNN-0`.
fn is_global_record_index_file_id(file_id: &str) -> bool {
    file_id
        .strip_prefix(RECORD_INDEX_FILE_ID_PREFIX)
        .and_then(|rest| rest.split_once('-'))
        .is_some_and(|(index, suffix)| {
            [index, suffix]
                .iter()
                .all(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
        })
}

/// Whether `column_stats` is listed in `hoodie.table.metadata.partitions`.
pub fn is_column_stats_enabled(table: &Table) -> bool {
    mdt_partition_enabled(table, MetadataPartitionType::ColumnStats)
}

/// Whether `partition_stats` is listed in `hoodie.table.metadata.partitions`.
pub fn is_partition_stats_enabled(table: &Table) -> bool {
    mdt_partition_enabled(table, MetadataPartitionType::PartitionStats)
}

/// [`is_column_stats_enabled`] from a table's resolved options.
pub(crate) fn is_column_stats_listed(configs: &crate::config::HudiConfigs) -> bool {
    mdt_partition_listed(configs, MetadataPartitionType::ColumnStats)
}

fn mdt_partition_enabled(table: &Table, partition: MetadataPartitionType) -> bool {
    mdt_partition_listed(&table.hudi_configs, partition)
}

fn mdt_partition_listed(
    configs: &crate::config::HudiConfigs,
    partition: MetadataPartitionType,
) -> bool {
    use crate::config::table::HudiTableConfig::MetadataTablePartitions;
    let partitions: Vec<String> = configs.get_or_default(MetadataTablePartitions).into();
    partitions.iter().any(|p| p == partition.partition_name())
}

/// Java `HoodieTableMetadataUtil.existingIndexVersionOrDefault`: stats keep
/// the version the column_stats (else partition_stats) index definition
/// records, so a table upgraded from version 8 stays V1; Java requires both
/// definitions to agree (`HoodieIndexMetadata.validateIndexMetadata`). Without
/// either, stats are V2 from table version 9 (`HoodieIndexVersion.getCurrentVersion`).
fn stats_index_version(
    table: &Table,
    definitions: Option<&serde_json::Value>,
) -> Result<StatsIndexVersion> {
    for partition in [
        MetadataPartitionType::ColumnStats,
        MetadataPartitionType::PartitionStats,
    ] {
        let name = partition.partition_name();
        match definitions
            .and_then(|root| root.pointer(&format!("/indexDefinitions/{name}/version")))
        {
            None | Some(serde_json::Value::Null) => {}
            Some(version) => {
                return match version.as_str() {
                    Some("V1") => Ok(StatsIndexVersion::V1),
                    Some("V2") => Ok(StatsIndexVersion::V2),
                    _ => Err(crate::error::CoreError::MetadataTable(format!(
                        "unsupported {name} index version {version}"
                    ))),
                };
            }
        }
    }
    let table_version: isize = table
        .hudi_configs
        .get_or_default(crate::config::table::HudiTableConfig::TableVersion)
        .into();
    Ok(if table_version >= 9 {
        StatsIndexVersion::V2
    } else {
        StatsIndexVersion::V1
    })
}

/// The stats index version new column_stats and partition_stats records of
/// this table are encoded with.
pub(crate) async fn current_stats_index_version(table: &Table) -> Result<StatsIndexVersion> {
    let index_definitions = read_index_definitions(table).await?;
    let parsed: Option<serde_json::Value> = index_definitions
        .as_ref()
        .and_then(|(_, existing)| existing.as_deref())
        .filter(|bytes| !bytes.is_empty())
        .map(serde_json::from_slice)
        .transpose()
        .map_err(|e| {
            crate::error::CoreError::MetadataTable(format!("invalid index definitions: {e}"))
        })?;
    stats_index_version(table, parsed.as_ref())
}

/// Columns indexed by `column_stats` / `partition_stats` for this table,
/// honoring the column list and max-columns write configs.
fn table_columns_to_index(
    table: &Table,
    schema: &Schema,
    version: StatsIndexVersion,
) -> Vec<String> {
    let options = table.hudi_configs.as_options();
    let column_list: Vec<String> = options
        .get(COLUMN_STATS_COLUMN_LIST_KEY)
        .map(|list| {
            list.split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let max_columns = options
        .get(COLUMN_STATS_MAX_COLUMNS_KEY)
        .and_then(|max| max.trim().parse().ok())
        .unwrap_or(MAX_COLUMNS_TO_INDEX);
    columns_to_index(schema, version, &column_list, max_columns)
}

/// The top-level columns of `schema` the `column_stats` index definition lists in its
/// `sourceFields`, or `None` when the table records no such definition.
///
/// Writers keep the definition in step with the columns they index, so a lookup needs keys
/// for the listed columns alone. A table without a definition was written by a writer that
/// predates them and may have indexed any column.
pub(crate) async fn column_stats_lookup_columns(
    table: &Table,
    schema: &Schema,
) -> Result<Option<Vec<String>>> {
    let name = MetadataPartitionType::ColumnStats.partition_name();
    let definitions: Option<serde_json::Value> = read_index_definitions(table)
        .await?
        .as_ref()
        .and_then(|(_, existing)| existing.as_deref())
        .filter(|bytes| !bytes.is_empty())
        .map(serde_json::from_slice)
        .transpose()
        .map_err(|e| {
            crate::error::CoreError::MetadataTable(format!("invalid index definitions: {e}"))
        })?;
    Ok(definitions.as_ref().and_then(|root| {
        let fields = root
            .pointer(&format!("/indexDefinitions/{name}/sourceFields"))?
            .as_array()?;
        Some(
            fields
                .iter()
                .filter_map(|field| field.as_str())
                .filter(|field| schema.field_with_name(field).is_ok())
                .map(str::to_string)
                .collect(),
        )
    }))
}

/// Java `HoodieTableConfig.RELATIVE_INDEX_DEFINITION_PATH`.
pub(crate) const INDEX_DEFINITION_PATH_KEY: &str = "hoodie.table.index.defs.path";

/// Java's default index definition location, relative to the base path.
pub(crate) const DEFAULT_INDEX_DEFINITION_PATH: &str = ".hoodie/.index_defs/index.json";

/// The index definitions JSON with the `column_stats` definition set to
/// `columns` (Java `HoodieSparkIndexClient.createOrUpdateColumnStatsIndexDefinition`),
/// keeping every other definition. `None` when `existing` already matches.
pub(crate) fn column_stats_index_definition_json(
    existing: Option<&[u8]>,
    columns: &[String],
    version: StatsIndexVersion,
) -> Result<Option<Vec<u8>>> {
    use serde_json::{Value, json};
    let mut root: Value = match existing {
        Some(bytes) if !bytes.is_empty() => serde_json::from_slice(bytes).map_err(|e| {
            crate::error::CoreError::MetadataTable(format!("invalid index definitions: {e}"))
        })?,
        _ => json!({}),
    };
    let name = MetadataPartitionType::ColumnStats.partition_name();
    let current = root.pointer(&format!("/indexDefinitions/{name}"));
    if current
        .and_then(|def| def.get("sourceFields"))
        .is_some_and(|fields| *fields == json!(columns))
    {
        return Ok(None);
    }
    // An existing definition keeps its version (Java existingIndexVersionOrDefault).
    let version = current
        .and_then(|def| def.get("version").cloned())
        .unwrap_or_else(|| {
            json!(match version {
                StatsIndexVersion::V1 => "V1",
                StatsIndexVersion::V2 => "V2",
            })
        });
    let definition = json!({
        "indexName": name,
        "indexType": name,
        "indexFunction": name,
        "sourceFields": columns,
        "indexOptions": {},
        "version": version,
    });
    let Some(root_object) = root.as_object_mut() else {
        return Err(crate::error::CoreError::MetadataTable(
            "index definitions must be a JSON object".to_string(),
        ));
    };
    let definitions = root_object
        .entry("indexDefinitions")
        .or_insert_with(|| json!({}));
    let Some(definitions) = definitions.as_object_mut() else {
        return Err(crate::error::CoreError::MetadataTable(
            "indexDefinitions must be a JSON object".to_string(),
        ));
    };
    definitions.insert(name.to_string(), definition);
    serde_json::to_vec_pretty(&root)
        .map(Some)
        .map_err(|e| crate::error::CoreError::MetadataTable(e.to_string()))
}

/// The table's configured index definitions path and the file's contents, if
/// it exists.
pub(crate) async fn read_index_definitions(
    table: &Table,
) -> Result<Option<(String, Option<bytes::Bytes>)>> {
    let Some(path) = table
        .hudi_configs
        .as_options()
        .get(INDEX_DEFINITION_PATH_KEY)
        .filter(|path| !path.trim().is_empty())
        .cloned()
    else {
        return Ok(None);
    };
    let existing = match table.file_system_view.storage.get_file_data(&path).await {
        Ok(bytes) => Some(bytes),
        Err(crate::storage::error::StorageError::ObjectStoreError(
            object_store::Error::NotFound { .. },
        )) => None,
        Err(error) => return Err(error.into()),
    };
    Ok(Some((path, existing)))
}

/// A rewrite of the table's index definitions file. Every instant shares the
/// file and rollback does not restore it, so a write puts it only once its
/// markers and data files are stored.
pub(crate) struct IndexDefinitionsUpdate {
    path: String,
    json: Vec<u8>,
}

impl IndexDefinitionsUpdate {
    pub(crate) async fn put(self, storage: &Storage) -> Result<()> {
        storage.put_file(&self.path, self.json).await?;
        Ok(())
    }
}

/// Keep the table's `column_stats` index definition in step with the indexed
/// columns, as Java does on every commit. Spark only uses column_stats and
/// partition_stats for data skipping on the columns this definition lists.
fn column_stats_index_definition_update(
    definitions: Option<&(String, Option<bytes::Bytes>)>,
    columns: &[String],
    version: StatsIndexVersion,
) -> Result<Option<IndexDefinitionsUpdate>> {
    let Some((path, existing)) = definitions else {
        return Ok(None);
    };
    let json = column_stats_index_definition_json(existing.as_deref(), columns, version)?;
    Ok(json.map(|json| IndexDefinitionsUpdate {
        path: path.clone(),
        json,
    }))
}

/// The record keys of `slice`, read through its `_hoodie_record_key` column
/// alone, or `None` when its files carry no such column, as on a table that
/// does not populate meta fields. A slice without log files is read straight
/// from its base file, projected to that column and at the size the slice
/// knows, whichever file group reader version is configured.
pub(crate) async fn record_keys_of_slice(
    reader: &crate::file_group::reader::FileGroupReader,
    slice: &crate::file_group::file_slice::FileSlice,
    options: &ReadOptions,
) -> Result<Option<Vec<String>>> {
    use crate::file_group::base_file::reader::{BaseFileReadOptions, FooterSchemas};
    use futures::TryStreamExt;
    let key_field = crate::metadata::meta_field::MetaField::RecordKey.as_ref();
    let columns: Vec<arrow_array::ArrayRef> = match slice.base_file_relative_path()? {
        Some(path) if !slice.has_log_file() => {
            let mut open = BaseFileReadOptions::new();
            if let Some(metadata) = slice
                .base_file
                .as_ref()
                .and_then(|base| base.file_metadata.as_ref())
            {
                open = open.with_known_file_size(metadata.size);
            }
            let choose = Box::new(move |schemas: &FooterSchemas| {
                let present = schemas.file.field_with_name(key_field).is_ok();
                Ok(BaseFileReadOptions::new().with_projection(present.then_some(key_field)))
            });
            let stream = reader
                .reader_for_path(&path)?
                .read_stream_with_schema(&path, open, choose)
                .await?;
            if stream.schema().column_with_name(key_field).is_none() {
                return Ok(None);
            }
            let batches: Vec<arrow_array::RecordBatch> = stream.into_stream().try_collect().await?;
            batches
                .iter()
                .map(|batch| {
                    batch.column_by_name(key_field).cloned().ok_or_else(|| {
                        crate::error::CoreError::Write(format!(
                            "base file {path} has no '{key_field}' column"
                        ))
                    })
                })
                .collect::<Result<_>>()?
        }
        _ => {
            let batch = reader.read_file_slice(slice, options).await?;
            if batch.num_rows() == 0 {
                return Ok(Some(Vec::new()));
            }
            let Some(column) = batch.column_by_name(key_field) else {
                return Ok(None);
            };
            vec![column.clone()]
        }
    };
    let mut keys = Vec::with_capacity(columns.iter().map(|column| column.len()).sum());
    for column in columns {
        let column = arrow_cast::cast(&column, &arrow_schema::DataType::Utf8)?;
        let column = column
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .ok_or_else(|| {
                crate::error::CoreError::Write(format!("field '{key_field}' must be a string"))
            })?;
        if arrow_array::Array::null_count(column) > 0 {
            return Err(crate::error::CoreError::Write(format!(
                "field '{key_field}' cannot be null"
            )));
        }
        keys.extend(column.iter().flatten().map(str::to_string));
    }
    Ok(Some(keys))
}

/// Record index puts and deletes for the base files a commit's `stats` name,
/// read from those files and the base files they replaced: Java
/// `BaseRecordIndexer#convertMetadataToRecordIndexRecords`. A new file
/// group's keys are inserts; a merge's inserts and deletes are the keys only
/// its new or only its previous base file holds
/// (`BaseFileRecordParsingUtils#getRecordKeyStatuses`), so an updated key
/// writes no record. Then `HoodieTableMetadataUtil#reduceByKeys`: a key
/// deleted from one file group and inserted into another keeps the insert,
/// and a key inserted into two fails. A merge that reports no inserts and no
/// deletes kept its keys, so neither of its files is read.
pub(crate) async fn record_index_updates_from_base_files(
    table: &Table,
    instant: &str,
    stats: &[HoodieWriteStat],
) -> Result<(Vec<RecordIndexInserts>, Vec<RecordIndexEntry>)> {
    use futures::{StreamExt, TryStreamExt};
    if !table.is_metadata_table_enabled() || !crate::index::is_record_index_enabled(table) {
        return Ok((Vec::new(), Vec::new()));
    }
    let changed: Vec<&HoodieWriteStat> = stats
        .iter()
        .filter(|stat| {
            stat.prev_base_file.is_none()
                || stat.num_inserts != Some(0)
                || stat.num_deletes != Some(0)
        })
        .collect();
    if changed.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let storage = table.file_system_view.storage.clone();
    let parallelism = crate::write::write_task_parallelism(table);
    // One listing per partition with a merge gives the sizes of the base
    // files the merges replaced, so their reads need no size lookup each.
    let merged_partitions: std::collections::BTreeSet<&str> = changed
        .iter()
        .filter(|stat| stat.prev_base_file.is_some())
        .map(|stat| stat.partition_path.as_deref().unwrap_or_default())
        .collect();
    let listings: Vec<_> = merged_partitions
        .into_iter()
        .map(|partition| {
            let storage = storage.clone();
            async move {
                let files = storage.list_files(Some(partition)).await?;
                Ok::<_, crate::error::CoreError>((partition, files))
            }
        })
        .collect();
    let listed: Vec<_> = futures::stream::iter(listings)
        .buffer_unordered(parallelism)
        .try_collect()
        .await?;
    let previous_sizes: HashMap<(&str, String), u64> = listed
        .into_iter()
        .flat_map(|(partition, files)| {
            files
                .into_iter()
                .map(move |file| ((partition, file.name), file.size))
        })
        .collect();
    let key_field = crate::metadata::meta_field::MetaField::RecordKey.as_ref();
    let options = ReadOptions::new().with_projection([key_field]);
    let reader = crate::file_group::reader::FileGroupReader::from_storage(
        table.hudi_configs.clone(),
        storage,
    )?;
    let slice = |partition: &str, name: &str, size: Option<u64>| -> Result<_> {
        let mut base: crate::file_group::base_file::BaseFile = name.parse()?;
        base.file_metadata =
            size.map(|size| crate::storage::file_metadata::FileMetadata::new(name, size));
        Ok(crate::file_group::file_slice::FileSlice::new(
            base,
            partition.to_string(),
        ))
    };
    let (reader, options, previous_sizes) = (&reader, &options, &previous_sizes);
    let reads: Vec<_> = changed
        .iter()
        .enumerate()
        .map(|(group, stat)| async move {
            let partition = stat.partition_path.as_deref().unwrap_or_default();
            let path = stat.path.as_deref().unwrap_or_default();
            let name = path.rsplit_once('/').map_or(path, |(_, name)| name);
            let size = stat
                .file_size_in_bytes
                .and_then(|size| u64::try_from(size).ok());
            let keys = |name: &str, size: Option<u64>| {
                let slice = slice(partition, name, size);
                let name = name.to_string();
                async move {
                    record_keys_of_slice(reader, &slice?, options)
                        .await?
                        .ok_or_else(|| {
                            crate::error::CoreError::Write(format!(
                                "base file {name} in partition '{partition}' has no \
                                 '{key_field}' column to index"
                            ))
                        })
                }
            };
            let latest = keys(name, size).await?;
            let previous = match stat.prev_base_file.as_deref() {
                Some(prev) => {
                    let size = previous_sizes.get(&(partition, prev.to_string())).copied();
                    Some(keys(prev, size).await?)
                }
                None => None,
            };
            let (inserts, deletes) =
                tokio::task::spawn_blocking(move || diff_record_keys(latest, previous))
                    .await
                    .map_err(|e| {
                        crate::error::CoreError::Write(format!("record key diff task failed: {e}"))
                    })?;
            Ok::<_, crate::error::CoreError>((group, inserts, deletes))
        })
        .collect();
    let diffs: Vec<(usize, Vec<String>, Vec<String>)> = futures::stream::iter(reads)
        .buffer_unordered(parallelism)
        .try_collect()
        .await?;
    let millis = instant_millis(&table.hudi_configs, instant)?;
    let groups: Vec<(String, String)> = changed
        .iter()
        .map(|stat| {
            (
                stat.partition_path.clone().unwrap_or_default(),
                stat.file_id.clone().unwrap_or_default(),
            )
        })
        .collect();
    let instant = instant.to_string();
    tokio::task::spawn_blocking(move || reduce_record_keys(&instant, millis, &groups, diffs))
        .await
        .map_err(|e| {
            crate::error::CoreError::Write(format!("record key reduce task failed: {e}"))
        })?
}

/// The keys only `latest` holds and the keys only `previous` holds, each
/// once, as Java reads a base file's keys into a set; with no previous base
/// file, every key is an insert.
fn diff_record_keys(
    mut latest: Vec<String>,
    previous: Option<Vec<String>>,
) -> (Vec<String>, Vec<String>) {
    latest.sort_unstable();
    latest.dedup();
    let Some(mut previous) = previous else {
        return (latest, Vec::new());
    };
    previous.sort_unstable();
    previous.dedup();
    let (mut inserts, mut deletes) = (Vec::new(), Vec::new());
    let mut previous = previous.into_iter().peekable();
    for key in latest {
        while let Some(old) = previous.next_if(|old| *old < key) {
            deletes.push(old);
        }
        if previous.next_if(|old| *old == key).is_none() {
            inserts.push(key);
        }
    }
    deletes.extend(previous);
    (inserts, deletes)
}

/// [`record_index_updates_from_base_files`]'s reduce over each file group's
/// inserts and deletes, holding every key once.
fn reduce_record_keys(
    instant: &str,
    millis: i64,
    groups: &[(String, String)],
    diffs: Vec<(usize, Vec<String>, Vec<String>)>,
) -> Result<(Vec<RecordIndexInserts>, Vec<RecordIndexEntry>)> {
    let mut inserted: Vec<(String, usize)> = Vec::new();
    let mut deleted: Vec<(String, usize)> = Vec::new();
    for (group, inserts, deletes) in diffs {
        inserted.extend(inserts.into_iter().map(|key| (key, group)));
        deleted.extend(deletes.into_iter().map(|key| (key, group)));
    }
    inserted.sort_unstable();
    if let Some(pair) = inserted.windows(2).find(|pair| pair[0].0 == pair[1].0) {
        let (first, second) = (&groups[pair[0].1], &groups[pair[1].1]);
        return Err(crate::error::CoreError::Write(format!(
            "cannot commit {instant}: record key '{}' is inserted into two file groups, \
             '{}' in partition '{}' and '{}' in partition '{}'",
            pair[0].0, first.1, first.0, second.1, second.0
        )));
    }
    deleted.sort_unstable();
    deleted.dedup_by(|a, b| a.0 == b.0);
    let deletes = deleted
        .into_iter()
        .filter(|(key, _)| {
            inserted
                .binary_search_by(|(inserted, _)| inserted.as_str().cmp(key))
                .is_err()
        })
        .map(|(key, group)| RecordIndexEntry {
            record_key: key,
            partition_path: groups[group].0.clone(),
            file_id: String::new(),
            instant_time_millis: millis,
            is_deleted: true,
        })
        .collect();
    let mut by_group: Vec<Vec<String>> = vec![Vec::new(); groups.len()];
    for (key, group) in inserted {
        by_group[group].push(key);
    }
    let inserts = groups
        .iter()
        .zip(by_group)
        .filter(|(_, keys)| !keys.is_empty())
        .map(|((partition, file_id), record_keys)| RecordIndexInserts {
            partition_path: partition.clone(),
            file_id: file_id.clone(),
            instant_time_millis: millis,
            record_keys,
        })
        .collect();
    Ok((inserts, deletes))
}

/// Column stats updates for the base files `files` name, each with the
/// ranges its write status carries or else read from its footer: Java
/// `ColumnStatsIndexer#translateWriteStatToColumnStats`. Ranges that leave
/// out a column the table indexes in `schema` count as none.
pub(crate) async fn column_stats_updates_from_base_files<'a>(
    table: &Table,
    files: impl IntoIterator<Item = (&'a HoodieWriteStat, Option<&'a [ColumnRangeStats]>)>,
    schema: &Schema,
) -> Result<Vec<StatsFileUpdate>> {
    use futures::{StreamExt, TryStreamExt};
    if !table.is_metadata_table_enabled() || !is_column_stats_enabled(table) {
        return Ok(Vec::new());
    }
    let full_schema = crate::write::append::schema_with_meta_fields(schema);
    let definitions = table.index_definitions_for_write().await?;
    let (_, indexed) = indexed_columns_for_write(table, definitions.as_ref(), &full_schema)?;
    let indexed = &indexed;
    let reader = crate::file_group::base_file::parquet::ParquetBaseFileReader::new(
        table.file_system_view.storage.clone(),
    );
    let reader = &reader;
    let reads: Vec<_> = files
        .into_iter()
        .map(|(stat, ranges)| async move {
            let path = stat.path.as_deref().unwrap_or_default();
            // A known range of a column with values needs both bounds; one
            // without them would publish the file as all nulls.
            let ranges = ranges.filter(|ranges| {
                indexed.iter().all(|column| {
                    ranges.iter().any(|range| {
                        range.column_name == *column
                            && !(range.range_known
                                && range.value_count > range.null_count
                                && (range.min_value.is_none() || range.max_value.is_none()))
                    })
                })
            });
            let ranges = match ranges {
                Some(ranges) => ranges.to_vec(),
                None => {
                    let size = stat
                        .file_size_in_bytes
                        .and_then(|size| u64::try_from(size).ok());
                    let (footer, _) = reader.fetch_metadata(path, size).await?;
                    let file_metadata = footer.file_metadata();
                    let schema = parquet::arrow::parquet_to_arrow_schema(
                        file_metadata.schema_descr(),
                        file_metadata.key_value_metadata(),
                    )?;
                    crate::metadata::table::column_stats::column_ranges_from_parquet_metadata(
                        &footer, &schema,
                    )
                }
            };
            let file_name = path.rsplit_once('/').map_or(path, |(_, name)| name);
            Ok::<_, crate::error::CoreError>(StatsFileUpdate {
                partition_path: stat.partition_path.clone().unwrap_or_default(),
                file_name: file_name.to_string(),
                ranges,
            })
        })
        .collect();
    futures::stream::iter(reads)
        .buffered(crate::write::write_task_parallelism(table))
        .try_collect()
        .await
}

/// The stats index version and the columns `column_stats` and
/// `partition_stats` index in `full_schema`, a schema with the meta fields,
/// given the table's index `definitions`.
fn indexed_columns_for_write(
    table: &Table,
    definitions: Option<&(String, Option<bytes::Bytes>)>,
    full_schema: &Schema,
) -> Result<(StatsIndexVersion, Vec<String>)> {
    let parsed_definitions: Option<serde_json::Value> = definitions
        .and_then(|(_, existing)| existing.as_deref())
        .filter(|bytes| !bytes.is_empty())
        .map(serde_json::from_slice)
        .transpose()
        .map_err(|e| {
            crate::error::CoreError::MetadataTable(format!("invalid index definitions: {e}"))
        })?;
    let stats_version = stats_index_version(table, parsed_definitions.as_ref())?;
    Ok((
        stats_version,
        table_columns_to_index(table, full_schema, stats_version),
    ))
}

/// Update MDT `column_stats` and `partition_stats` for written files.
///
/// Partition stats follow Java `convertMetadataToPartitionStatRecords`: for each
/// touched partition, recompute a tight-bound aggregate over this commit's new
/// files plus the existing MDT `column_stats` of all files still in the latest
/// file slices. `replaced_files` lists relative paths superseded by this commit
/// (COW rewrites / replacecommits) to exclude from that scan.
///
/// Returns per-MDT-partition write stats for the caller's single MDT
/// deltacommit (see [`write_metadata_commit`]), and the index definitions
/// update the caller puts.
///
/// `mode` is how its logs are stored.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn update_column_stats_partitions(
    table: &Table,
    instant: &str,
    updates: &[StatsFileUpdate],
    schema: &Schema,
    replaced_files: &[String],
    tight_partition_stats: bool,
    codec: CompressionCodec,
    mode: LogPut<'_>,
) -> Result<(
    HashMap<String, Vec<HoodieWriteStat>>,
    Option<IndexDefinitionsUpdate>,
)> {
    let mut out: HashMap<String, Vec<HoodieWriteStat>> = HashMap::new();
    if updates.is_empty() {
        return Ok((out, None));
    }
    // Written files always carry the meta fields, so their footers contribute
    // meta-column ranges. If the caller passed the raw user schema, those
    // columns would be missing from the survivor fetch and the partition
    // aggregate would collapse onto this commit's files (Java indexes the
    // three meta columns unconditionally).
    let full_schema = crate::write::append::schema_with_meta_fields(schema);
    // The listing the column_stats write routes by is taken while the
    // definitions are read, when the write keeps it; a failed listing is
    // that write's to report.
    let (index_definitions, _) = futures::join!(table.index_definitions_for_write(), async {
        if table.write_in_progress() {
            let partition = MetadataPartitionType::ColumnStats.partition_name();
            let _ = table.metadata_partition_files_for_write(partition).await;
        }
    });
    let index_definitions = index_definitions?;
    let (stats_version, indexed_columns) =
        indexed_columns_for_write(table, index_definitions.as_ref(), &full_schema)?;
    let index_definitions_update = column_stats_index_definition_update(
        index_definitions.as_ref(),
        &indexed_columns,
        stats_version,
    )?;
    // Footers carry every supported column; only the indexed ones are written.
    let updates: Vec<StatsFileUpdate> = updates
        .iter()
        .map(|update| {
            let mut update = update.clone();
            update
                .ranges
                .retain(|r| indexed_columns.contains(&r.column_name));
            update
        })
        .collect();
    let updates = updates.as_slice();
    let mut column_records: Vec<(String, ColumnStatsMetadata)> = Vec::new();

    for update in updates {
        let payloads = column_stats_for_file(&update.file_name, &update.ranges, false);
        for payload in payloads {
            let key = column_stats_index_key(
                &update.partition_path,
                &update.file_name,
                &payload.column_name,
            );
            column_records.push((key, payload));
        }
    }

    // The partition_stats recompute reads the stats earlier commits stored,
    // not the records written here, so the two partitions update together.
    let write_column_stats = async {
        if column_records.is_empty() {
            return Ok(None);
        }
        write_stats_log_blocks(
            table,
            instant,
            MetadataPartitionType::ColumnStats,
            "col-stats-",
            DEFAULT_COLUMN_STATS_NUM_FILE_GROUPS,
            &column_stats_file_id,
            &column_records,
            true,
            stats_version,
            codec,
            mode,
        )
        .await
        .map(Some)
    };
    let write_partition_stats = async {
        if !is_partition_stats_enabled(table) {
            return Ok(None);
        }
        let partition_records = compute_partition_stats_records(
            table,
            updates,
            &full_schema,
            &indexed_columns,
            replaced_files,
            tight_partition_stats,
        )
        .await?;
        if partition_records.is_empty() {
            return Ok(None);
        }
        write_stats_log_blocks(
            table,
            instant,
            MetadataPartitionType::PartitionStats,
            "partition-stats-",
            DEFAULT_PARTITION_STATS_NUM_FILE_GROUPS,
            &partition_stats_file_id,
            &partition_records,
            false,
            stats_version,
            codec,
            mode,
        )
        .await
        .map(Some)
    };
    // Both are awaited before a failure is reported, so no put is dropped
    // while in flight.
    let (column_stats, partition_stats) = futures::join!(write_column_stats, write_partition_stats);
    let (column_stats, partition_stats) = (column_stats?, partition_stats?);
    if let Some(stats) = column_stats {
        out.insert(
            MetadataPartitionType::ColumnStats
                .partition_name()
                .to_string(),
            stats,
        );
    }
    if let Some(stats) = partition_stats {
        out.insert(
            MetadataPartitionType::PartitionStats
                .partition_name()
                .to_string(),
            stats,
        );
    }
    Ok((out, index_definitions_update))
}

/// The `column_stats` records of a clean (Java
/// `convertMetadataToColumnStatsRecords(HoodieCleanMetadata)`): for each
/// deleted file, given as (partition path, file name), a deleted stub record
/// per indexed column, with no range and counts of -1 as Java's
/// `HoodieColumnRangeMetadata.stub` has. A clean leaves `partition_stats` as
/// it is, as Java's does.
///
/// Returns the write stats for the clean's metadata delta commit, keyed by
/// metadata partition. `mode` is how its logs are stored.
pub(crate) async fn delete_column_stats(
    table: &Table,
    instant: &str,
    deleted: &[(String, String)],
    schema: &Schema,
    codec: CompressionCodec,
    mode: LogPut<'_>,
) -> Result<HashMap<String, Vec<HoodieWriteStat>>> {
    let mut out = HashMap::new();
    if deleted.is_empty() {
        return Ok(out);
    }
    let full_schema = crate::write::append::schema_with_meta_fields(schema);
    let index_definitions = table.index_definitions_for_write().await?;
    let (stats_version, indexed_columns) =
        indexed_columns_for_write(table, index_definitions.as_ref(), &full_schema)?;
    let records: Vec<(String, ColumnStatsMetadata)> = deleted
        .iter()
        .flat_map(|(partition, file_name)| {
            indexed_columns.iter().map(move |column| {
                (
                    column_stats_index_key(partition, file_name, column),
                    ColumnStatsMetadata {
                        file_name: file_name.clone(),
                        column_name: column.clone(),
                        min_value: None,
                        max_value: None,
                        value_count: -1,
                        null_count: -1,
                        total_size: -1,
                        total_uncompressed_size: -1,
                        is_deleted: true,
                        is_tight_bound: false,
                        decoded_value_type_ordinal: None,
                    },
                )
            })
        })
        .collect();
    if records.is_empty() {
        return Ok(out);
    }
    let stats = write_stats_log_blocks(
        table,
        instant,
        MetadataPartitionType::ColumnStats,
        "col-stats-",
        DEFAULT_COLUMN_STATS_NUM_FILE_GROUPS,
        &column_stats_file_id,
        &records,
        true,
        stats_version,
        codec,
        mode,
    )
    .await?;
    out.insert(
        MetadataPartitionType::ColumnStats
            .partition_name()
            .to_string(),
        stats,
    );
    Ok(out)
}

fn split_partition_and_name(relative_path: &str) -> (String, String) {
    match relative_path.rsplit_once('/') {
        Some((partition, name)) => (partition.to_string(), name.to_string()),
        None => (String::new(), relative_path.to_string()),
    }
}

/// Tight-bound partition_stats recompute (Java `convertMetadataToPartitionStatRecords`
/// with `isShouldScanColStatsForTightBound = true`, which holds whenever the
/// `column_stats` partition exists — a prerequisite of `partition_stats`).
async fn compute_partition_stats_records(
    table: &Table,
    updates: &[StatsFileUpdate],
    schema: &Schema,
    indexed_columns: &[String],
    replaced_files: &[String],
    tight: bool,
) -> Result<Vec<(String, ColumnStatsMetadata)>> {
    let touched: std::collections::BTreeSet<String> =
        updates.iter().map(|u| u.partition_path.clone()).collect();
    if touched.is_empty() {
        return Ok(Vec::new());
    }
    let excluded: std::collections::HashSet<(String, String)> = replaced_files
        .iter()
        .map(|path| split_partition_and_name(path))
        .chain(
            updates
                .iter()
                .map(|u| (u.partition_path.clone(), u.file_name.clone())),
        )
        .collect();

    // Files still live in the latest pre-commit file slices of touched partitions.
    let mut survivors: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for slice in table.plan_file_slices(&ReadOptions::new()).await? {
        let partition = slice.partition_path.clone();
        if !touched.contains(&partition) {
            continue;
        }
        // Log-only slices contribute no base file name.
        let mut names = Vec::new();
        if let Some(base_path) = slice.base_file_relative_path()? {
            let (_, base_name) = split_partition_and_name(&base_path);
            names.push(base_name);
        }
        for log_file in &slice.log_files {
            let (_, log_name) = split_partition_and_name(&slice.log_file_relative_path(log_file)?);
            names.push(log_name);
        }
        for name in names {
            if !excluded.contains(&(partition.clone(), name.clone())) {
                survivors.entry(partition.clone()).or_default().push(name);
            }
        }
    }

    // Fetch the survivors' column_stats from the MDT.
    let mut wanted: HashMap<String, (String, String)> = HashMap::new();
    for (partition, files) in &survivors {
        for file in files {
            for column in indexed_columns {
                wanted.insert(
                    column_stats_index_key(partition, file, column),
                    (partition.clone(), file.clone()),
                );
            }
        }
    }
    let existing = if wanted.is_empty() {
        HashMap::new()
    } else {
        // From the listing the column_stats update of this write routes by.
        let partition = MetadataPartitionType::ColumnStats.partition_name();
        let ((slices, _), valid_instants) = futures::try_join!(
            mdt_partition_latest_slices_for_write(table, partition),
            table.valid_metadata_instants_for_write()
        )?;
        let (base_paths, log_paths) = base_and_log_paths(slices);
        read_column_stats_records(
            table.file_system_view.storage.clone(),
            table.hudi_configs.clone(),
            &wanted,
            &valid_instants,
            1,
            base_paths,
            log_paths,
        )
        .await?
    };

    // Ranges per (partition, file): this commit's in-memory ranges + survivors.
    let mut ranges: BTreeMap<String, BTreeMap<String, Vec<ColumnRangeStats>>> = BTreeMap::new();
    for update in updates {
        if update.ranges.is_empty() {
            continue;
        }
        ranges
            .entry(update.partition_path.clone())
            .or_default()
            .entry(update.file_name.clone())
            .or_default()
            .extend(update.ranges.iter().cloned());
    }
    for (key, stats) in existing {
        if stats.is_deleted {
            continue;
        }
        let Some((partition, file)) = wanted.get(&key) else {
            continue;
        };
        ranges
            .entry(partition.clone())
            .or_default()
            .entry(file.clone())
            .or_default()
            .push(ColumnRangeStats {
                column_name: stats.column_name,
                range_known: true,
                min_value: stats.min_value,
                max_value: stats.max_value,
                value_count: stats.value_count,
                null_count: stats.null_count,
                total_size: stats.total_size,
                total_uncompressed_size: stats.total_uncompressed_size,
            });
    }

    // Survivors decoded from the MDT and this commit's footer ranges merge in
    // the column's own type (Java FileFormatUtils.getColumnRangeInPartition).
    let coerce =
        |value: Option<ColumnStatValue>, column: &str| -> Result<Option<ColumnStatValue>> {
            let Some(value) = value else {
                return Ok(None);
            };
            let Ok(field) = schema.field_with_name(column) else {
                return Ok(Some(value));
            };
            coerce_stat_value(value.clone(), field.data_type())
                .map(Some)
                .ok_or_else(|| {
                    crate::error::CoreError::MetadataTable(format!(
                        "column_stats value {value:?} of column '{column}' does not convert to {}",
                        field.data_type()
                    ))
                })
        };
    let mut out = Vec::new();
    for (partition, by_file) in ranges {
        let mut file_ranges: Vec<Vec<ColumnRangeStats>> = by_file.into_values().collect();
        for range in file_ranges.iter_mut().flatten() {
            range.min_value = coerce(range.min_value.take(), &range.column_name)?;
            range.max_value = coerce(range.max_value.take(), &range.column_name)?;
        }
        for payload in aggregate_partition_stats(&partition, &file_ranges, tight)? {
            let key = partition_stats_index_key(&partition, &payload.column_name);
            out.push((key, payload));
        }
    }
    Ok(out)
}

/// Read `column_stats` records for the requested keys from the MDT partition
/// (HFile bases + log blocks, later blocks win), mirroring the RLI loader.
///
/// `storage` and `hudi_configs` must belong to the DATA table (paths are
/// resolved under `.hoodie/metadata` and fencing lists the data timeline).
/// Latest file slice per file group in an MDT partition, via the same
/// FileGroup/FileSlice machinery the data table uses: multi-base aware (a
/// Spark MDT compaction leaves several base versions; only the newest slice
/// is live) and log files ordered by version/completion, not lexicographically.
///
/// Returns `(file id, base hfile relative path, ordered log relative paths)`.
/// The base is `None` for a log-only file group: Spark initializes
/// column_stats and partition_stats that way, and every log of such a group
/// is live. With them comes the listed size of every file in the partition,
/// keyed by the relative path the slices name it by, so a caller opening a base
/// file can skip asking storage for its size.
pub(crate) async fn mdt_partition_latest_slices_with_sizes(
    storage: &Storage,
    partition: &str,
) -> Result<(
    Vec<(String, Option<String>, Vec<String>)>,
    HashMap<String, u64>,
)> {
    Ok(
        match mdt_partition_latest_slices_with_instants(storage, partition).await? {
            Some((slices, sizes, _)) => (slices, sizes),
            None => (Vec::new(), HashMap::new()),
        },
    )
}

/// The latest slice of each file group of a metadata table partition: file id,
/// base file and log files.
type PartitionSlices = Vec<(String, Option<String>, Vec<String>)>;

/// [`mdt_partition_latest_slices_with_sizes`] with the instants that fence the
/// base files, listed after the partition. `None` when it does not exist.
pub(crate) async fn mdt_partition_latest_slices_with_instants(
    storage: &Storage,
    partition: &str,
) -> Result<Option<(PartitionSlices, HashMap<String, u64>, CommittedInstants)>> {
    let dir = format!("{METADATA_BASE}/{partition}");
    let Some(listed) = list_mdt_partition(storage, &dir).await? else {
        return Ok(None);
    };
    let sizes = listed
        .iter()
        .map(|file| (format!("{dir}/{}", file.name), file.size))
        .collect();
    let committed = CommittedInstants::list(storage).await?;
    let slices = latest_slices_of(partition, listed, &committed)?;
    Ok(Some((slices, sizes, committed)))
}

/// [`mdt_partition_latest_slices_with_sizes`] for the write in progress on
/// `table`: from the write's one listing of the partition, its base files
/// fenced by the metadata timeline the write opened, which is listed while
/// the partition is. Without a metadata table handle the timeline is listed
/// for the fence, as for a caller that has none, and with no write in
/// progress both are listed, since what the handle holds may be old.
pub(crate) async fn mdt_partition_latest_slices_for_write(
    table: &Table,
    partition: &str,
) -> Result<(
    Vec<(String, Option<String>, Vec<String>)>,
    HashMap<String, u64>,
)> {
    if !table.write_in_progress() {
        return mdt_partition_latest_slices_with_sizes(
            table.file_system_view.storage.as_ref(),
            partition,
        )
        .await;
    }
    let (listed, metadata_table) = futures::join!(
        table.metadata_partition_files_for_write(partition),
        table.get_or_init_metadata_table()
    );
    let Some(listed) = listed? else {
        return Ok((Vec::new(), HashMap::new()));
    };
    let dir = format!("{METADATA_BASE}/{partition}");
    let sizes = listed
        .iter()
        .map(|file| (format!("{dir}/{}", file.name), file.size))
        .collect();
    let slices = mdt_partition_latest_slices_fenced(
        table.file_system_view.storage.as_ref(),
        partition,
        metadata_table
            .ok()
            .map(|metadata_table| &metadata_table.timeline),
        Some(listed.to_vec()),
    )
    .await?;
    Ok((slices, sizes))
}

/// The shard modulus of `partition` for the write in progress on `table`; see
/// [`shard_count_from_slices`].
async fn num_file_groups_for_write(
    table: &Table,
    partition: MetadataPartitionType,
    file_id_prefix: &str,
    default: usize,
) -> Result<usize> {
    let (slices, _) =
        mdt_partition_latest_slices_for_write(table, partition.partition_name()).await?;
    shard_count_from_slices(&slices, file_id_prefix, default)
}

/// The record index's shard modulus for the write in progress on `table`.
pub(crate) async fn record_index_num_file_groups_for_write(table: &Table) -> Result<usize> {
    num_file_groups_for_write(
        table,
        MetadataPartitionType::RecordIndex,
        RECORD_INDEX_FILE_ID_PREFIX,
        DEFAULT_RLI_NUM_FILE_GROUPS,
    )
    .await
}

/// The files of the metadata partition at `dir`, or `None` when it does not
/// exist.
pub(crate) async fn list_mdt_partition(
    storage: &Storage,
    dir: &str,
) -> Result<Option<Vec<crate::storage::file_metadata::FileMetadata>>> {
    match storage.list_files(Some(dir)).await {
        Ok(files) => Ok(Some(files)),
        Err(crate::storage::error::StorageError::ObjectStoreError(
            object_store::Error::NotFound { .. },
        )) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Instants a base file may be admitted on: completed on the active
/// timeline, or below its earliest instant, which archival only moves past
/// completed ones.
///
/// An instant that builds a metadata table partition sorts below every other
/// whenever it is from, so an active one does not say how far archival has come.
/// Builds reuse their instants after archival, so it does not order the other
/// builds either.
pub(crate) struct CommittedInstants {
    /// Completed instants, each with its completion time when the timeline
    /// records one.
    completed: HashMap<String, Option<String>>,
    /// Those of [`Self::completed`] that are compactions, which complete as a
    /// `commit`.
    compactions: HashSet<String>,
    /// Active commits and compactions that were requested. One that is not in
    /// [`Self::completed`] too is not committed, although a partition build or a
    /// compaction can sort below [`Self::earliest_active`].
    pending: HashSet<String>,
    /// The earliest active instant that does not build a partition.
    earliest_active: Option<String>,
}

impl CommittedInstants {
    /// From the metadata table's loaded timeline, which holds both halves.
    fn from_timeline(mdt_timeline: &crate::timeline::Timeline) -> Self {
        Self {
            completed: mdt_timeline
                .completed_commits
                .iter()
                .map(|instant| {
                    (
                        instant.requested_time.clone(),
                        instant.completion_time.clone(),
                    )
                })
                .collect(),
            compactions: mdt_timeline
                .completed_commits
                .iter()
                .filter(|instant| instant.action == Action::Commit)
                .map(|instant| instant.requested_time.clone())
                .collect(),
            pending: &mdt_timeline.pending_instants | &mdt_timeline.pending_compactions,
            earliest_active: mdt_timeline.earliest_active_non_build.clone(),
        }
    }

    /// By listing the MDT timeline, for a caller without a metadata table handle.
    async fn list(storage: &Storage) -> Result<Self> {
        let mdt_timeline_dir = format!("{METADATA_BASE}/.hoodie/timeline");
        match storage.list_files(Some(&mdt_timeline_dir)).await {
            Ok(files) => Ok(Self::from_files(&files)),
            Err(crate::storage::error::StorageError::ObjectStoreError(
                object_store::Error::NotFound { .. },
            )) => Ok(Self::from_files(&[])),
            Err(error) => Err(error.into()),
        }
    }

    /// From one listing of a timeline directory.
    pub(crate) fn from_files(files: &[crate::storage::file_metadata::FileMetadata]) -> Self {
        use std::str::FromStr;
        let mut completed: HashMap<String, Option<String>> = HashMap::new();
        let mut compactions: HashSet<String> = HashSet::new();
        let mut pending: HashSet<String> = HashSet::new();
        let mut earliest_active: Option<String> = None;
        for file in files {
            let name = &file.name;
            if let Ok(instant) = Instant::from_str(name) {
                let is_commit = crate::timeline::DEFAULT_LOADING_ACTIONS.contains(&instant.action);
                if instant.state != State::Completed
                    && (is_commit || instant.action == Action::Compaction)
                {
                    pending.insert(instant.requested_time.clone());
                }
                if is_commit
                    && !Table::is_partition_build_instant(&instant.requested_time)
                    && earliest_active
                        .as_ref()
                        .is_none_or(|earliest| instant.requested_time < *earliest)
                {
                    earliest_active = Some(instant.requested_time);
                }
            }
            if !name.chars().next().is_some_and(|c| c.is_ascii_digit())
                || name.ends_with(".requested")
                || name.ends_with(".inflight")
                // Only these write base and log files. A clean, say, does not
                // make a log file of the same instant committed.
                || ![".commit", ".deltacommit", ".replacecommit"]
                    .iter()
                    .any(|action| name.ends_with(action))
            {
                continue;
            }
            // `{requested}.{action}`, or `{requested}_{completion}.{action}`
            // from timeline layout 2.
            let times = name.split('.').next().unwrap_or_default();
            let (requested, completion) = match times.split_once('_') {
                Some((requested, completion)) => (requested, Some(completion.to_string())),
                None => (times, None),
            };
            if name.ends_with(".commit") {
                compactions.insert(requested.to_string());
            }
            completed.insert(requested.to_string(), completion);
        }
        Self {
            completed,
            compactions,
            pending,
            earliest_active,
        }
    }

    /// When `timestamp` completed, or `None` when the timeline does not say.
    pub(crate) fn completion_time(&self, timestamp: &str) -> Option<&str> {
        self.completed.get(timestamp)?.as_deref()
    }

    /// Whether `timestamp` is known to have completed before `instant`.
    fn completed_before(&self, timestamp: &str, instant: &str) -> bool {
        self.completion_time(timestamp)
            .is_some_and(|completion| completion < instant)
    }

    /// Whether `timestamp` is known to be a compaction.
    pub(crate) fn is_compaction(&self, timestamp: &str) -> bool {
        self.compactions.contains(timestamp)
    }

    pub(crate) fn is_committed(&self, timestamp: &str) -> bool {
        self.completed.contains_key(timestamp)
            || (!self.pending.contains(timestamp)
                && self
                    .earliest_active
                    .as_deref()
                    .is_some_and(|earliest| timestamp < earliest))
    }
}

/// Metadata partitions listed at once during compaction or rollback.
pub(super) const MAX_CONCURRENT_LISTS: usize = 16;

/// The latest slices of each of `partitions` as a compaction at `instant` merges
/// them: with the log files whose delta commit completed before it, as in
/// Java's `BaseHoodieCompactionPlanGenerator`. The others belong to the slice
/// that the compaction creates, or have no known completion time.
///
/// Archival can remove a delta commit from both active timelines before any
/// compaction has merged it, so an instant that the metadata timeline does not
/// hold is looked up in its history. Whether it sorts below the active timeline
/// does not tell: the instants that build a partition sort below every other
/// and can still be active. The instants found there are returned too.
///
/// The history is looked up by instant alone, whatever the action. No writer
/// gives another action a delta commit's instant: Java 1.2.1 cleans the metadata
/// table under a new instant, and under the delta commit's with a suffix on
/// table version 6. hudi-rs does not clean it.
pub(crate) async fn mdt_slices_to_compact(
    storage: &Storage,
    partitions: &[String],
    instant: &str,
) -> Result<(Vec<PartitionSlices>, HashSet<String>)> {
    let listed = bounded_in_order(partitions, MAX_CONCURRENT_LISTS, |partition| async move {
        let dir = format!("{METADATA_BASE}/{partition}");
        Ok(list_mdt_partition(storage, &dir).await?.unwrap_or_default())
    })
    .await?;
    // After the partitions: a log file listed there whose delta commit this
    // did not show would be left out.
    let mut committed = CommittedInstants::list(storage).await?;
    let unknown: BTreeSet<String> = listed
        .iter()
        .flatten()
        .filter_map(|file| mdt_file_instant(&file.name))
        .filter(|written_by| !committed.completed.contains_key(written_by))
        .collect();
    let mut archived = HashMap::new();
    if !unknown.is_empty() {
        // Java and hudi-rs create the metadata table with the default timeline
        // and history folders. Other folders are not supported here.
        archived = crate::timeline::lsm_tree::read_archived_completion_times(
            storage,
            &format!("{METADATA_BASE}/.hoodie/timeline/history"),
            &unknown,
        )
        .await?;
        committed.completed.extend(
            archived
                .iter()
                .map(|(instant, completion)| (instant.clone(), Some(completion.clone()))),
        );
    }
    let slices = partitions
        .iter()
        .zip(listed)
        .map(|(partition, files)| {
            let mut slices = latest_slices_of(partition, files, &committed)?;
            for (_, _, logs) in &mut slices {
                logs.retain(|log| {
                    mdt_file_instant(log)
                        .is_some_and(|written_by| committed.completed_before(&written_by, instant))
                });
            }
            slices.retain(|(_, _, logs)| !logs.is_empty());
            Ok(slices)
        })
        .collect::<Result<_>>()?;
    Ok((slices, archived.into_keys().collect()))
}

/// The instant that wrote the metadata table base or log file at `path`.
pub(crate) fn mdt_file_instant(path: &str) -> Option<String> {
    let name = path.rsplit('/').next()?;
    if name.ends_with(".hfile") {
        let base = name
            .parse::<crate::file_group::base_file::BaseFile>()
            .ok()?;
        return Some(base.commit_time);
    }
    let log = name.parse::<crate::file_group::log_file::LogFile>().ok()?;
    Some(log.delta_commit_time)
}

/// The slices of [`mdt_partition_latest_slices_with_sizes`] without the sizes.
#[cfg(test)]
pub(crate) async fn mdt_partition_latest_slices(
    storage: &Storage,
    partition: &str,
) -> Result<PartitionSlices> {
    mdt_partition_latest_slices_fenced(storage, partition, None, None).await
}

/// The latest slices of `partition`, fencing bases with `mdt_timeline` when
/// given and by listing the MDT timeline otherwise, from `listed` when given
/// and by listing the partition otherwise.
async fn mdt_partition_latest_slices_fenced(
    storage: &Storage,
    partition: &str,
    mdt_timeline: Option<&crate::timeline::Timeline>,
    listed: Option<Vec<crate::storage::file_metadata::FileMetadata>>,
) -> Result<Vec<(String, Option<String>, Vec<String>)>> {
    let dir = format!("{METADATA_BASE}/{partition}");
    let listed = match listed {
        Some(files) => files,
        None => match list_mdt_partition(storage, &dir).await? {
            Some(files) => files,
            None => return Ok(Vec::new()),
        },
    };
    let committed = match mdt_timeline {
        Some(mdt_timeline) => CommittedInstants::from_timeline(mdt_timeline),
        None => CommittedInstants::list(storage).await?,
    };
    latest_slices_of(partition, listed, &committed)
}

/// The latest slices of `partition` among its `listed` files, with only the base
/// files that `committed` admits.
fn latest_slices_of(
    partition: &str,
    listed: Vec<crate::storage::file_metadata::FileMetadata>,
    committed: &CommittedInstants,
) -> Result<PartitionSlices> {
    use std::str::FromStr;

    let dir = format!("{METADATA_BASE}/{partition}");
    // Admit only bases whose instant is committed on the MDT timeline: a crash
    // between writing a compaction HFile and completing its .commit must not
    // let the orphan base shadow the committed slice (and silently drop the
    // still-live pre-compaction logs). Log blocks are fenced separately by the
    // callers: on the read path with the plan's snapshot valid-instant set, on
    // the write path via valid_metadata_instants, and in a compaction with the
    // instants of the log files it merges.

    // Two passes: log-to-slice association requires the base files to be in
    // place first, and storage listing order is not guaranteed.
    let mut bases = Vec::new();
    let mut logs = Vec::new();
    for file in listed {
        let name = file.name;
        if name.ends_with(".hfile") && !name.starts_with('.') {
            let base = crate::file_group::base_file::BaseFile::from_str(&name)?;
            if !committed.is_committed(&base.commit_time) {
                continue;
            }
            bases.push(base);
        } else if name.starts_with('.')
            && name.contains(".log.")
            && crate::file_group::log_file::LogFile::is_log_file_name(&name)
        {
            let mut log = crate::file_group::log_file::LogFile::from_str(&name)?;
            // A log belongs to the slice of the last base file compacted before
            // its deltacommit *completed*. Its request time cannot stand in for
            // that: Java compacts the metadata table inside a data commit, so
            // the compaction sorts above that commit's instant without holding
            // its changes. One that `committed` has no completion time for is
            // archived or not committed. A compaction looks archived ones up
            // first; a reader fences the blocks by their instants.
            log.completion_time = Some(
                committed
                    .completion_time(&log.delta_commit_time)
                    .unwrap_or(&log.delta_commit_time)
                    .to_string(),
            );
            logs.push(log);
        }
    }
    let mut groups: HashMap<String, crate::file_group::FileGroup> = HashMap::new();
    for base in bases {
        groups
            .entry(base.file_id.clone())
            .or_insert_with(|| {
                crate::file_group::FileGroup::new(base.file_id.clone(), partition.to_string())
            })
            .add_base_file(base)?;
    }
    let mut log_only: BTreeMap<String, Vec<crate::file_group::log_file::LogFile>> = BTreeMap::new();
    for log in logs {
        match groups.get_mut(&log.file_id) {
            Some(group) => {
                group.add_log_file(log)?;
            }
            None => log_only.entry(log.file_id.clone()).or_default().push(log),
        }
    }
    let mut out = Vec::new();
    for (id, group) in &groups {
        let Some(slice) = group.get_file_slice_as_of("99999999999999999") else {
            continue;
        };
        let Some(base) = slice.base_file.as_ref() else {
            continue;
        };
        let base_path = format!("{dir}/{}", base.file_name());
        let logs = slice
            .log_files
            .iter()
            .map(|log| format!("{dir}/{}", log.file_name()))
            .collect();
        out.push((id.clone(), Some(base_path), logs));
    }
    for (id, mut logs) in log_only {
        logs.sort();
        let logs = logs
            .iter()
            .map(|log| format!("{dir}/{}", log.file_name()))
            .collect();
        out.push((id, None, logs));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

/// `mdt_timeline` is the metadata table's loaded timeline when the caller holds
/// the handle; without it, base files are fenced by listing the MDT timeline.
/// Up to `log_read_concurrency` log files are fetched at once.
pub(crate) async fn load_column_stats_records(
    storage: std::sync::Arc<Storage>,
    hudi_configs: std::sync::Arc<crate::config::HudiConfigs>,
    wanted: &HashMap<String, (String, String)>,
    valid_instants: &std::collections::HashSet<String>,
    mdt_timeline: Option<&crate::timeline::Timeline>,
    log_read_concurrency: usize,
) -> Result<HashMap<String, ColumnStatsMetadata>> {
    if wanted.is_empty() {
        return Ok(HashMap::new());
    }
    let (base_paths, log_paths) = column_stats_slices(storage.as_ref(), mdt_timeline, None).await?;
    read_column_stats_records(
        storage,
        hudi_configs,
        wanted,
        valid_instants,
        log_read_concurrency,
        base_paths,
        log_paths,
    )
    .await
}

/// [`load_column_stats_records`] from the base and log files of the latest
/// `column_stats` slices.
async fn read_column_stats_records(
    storage: std::sync::Arc<Storage>,
    hudi_configs: std::sync::Arc<crate::config::HudiConfigs>,
    wanted: &HashMap<String, (String, String)>,
    valid_instants: &std::collections::HashSet<String>,
    log_read_concurrency: usize,
    base_paths: Vec<String>,
    log_paths: Vec<String>,
) -> Result<HashMap<String, ColumnStatsMetadata>> {
    let sorted_keys = sorted_keys(wanted);

    // The keys are known, so each base is looked up as soon as it is read and
    // dropped before the next: bases are read whole, and only one is held at a
    // time. They overlap the log fetch, not each other. Every base merges
    // before any log block, in slice order.
    let read_bases = async {
        let mut merged: HashMap<String, ColumnStatsMetadata> = HashMap::new();
        for base in &base_paths {
            let (reader, schema) = open_column_stats_base(storage.as_ref(), base).await?;
            merge_column_stats_base(&mut merged, wanted, &sorted_keys, base, reader, schema)?;
        }
        Ok(merged)
    };
    let read_logs = read_column_stats_logs(
        &storage,
        &hudi_configs,
        log_paths,
        valid_instants,
        log_read_concurrency,
    );
    let (mut merged, log_groups) = futures::future::try_join(read_bases, read_logs).await?;
    merge_column_stats_logs(&mut merged, wanted, &log_groups)?;
    Ok(merged)
}

/// The base and log files of the latest `column_stats` slices, fenced as in
/// [`mdt_partition_latest_slices_fenced`], from `listed` when given and by
/// listing the partition otherwise.
async fn column_stats_slices(
    storage: &Storage,
    mdt_timeline: Option<&crate::timeline::Timeline>,
    listed: Option<Vec<crate::storage::file_metadata::FileMetadata>>,
) -> Result<(Vec<String>, Vec<String>)> {
    let partition = MetadataPartitionType::ColumnStats.partition_name();
    Ok(base_and_log_paths(
        mdt_partition_latest_slices_fenced(storage, partition, mdt_timeline, listed).await?,
    ))
}

/// The base files and the log files of `slices`, each in slice order.
fn base_and_log_paths(
    slices: Vec<(String, Option<String>, Vec<String>)>,
) -> (Vec<String>, Vec<String>) {
    let mut base_paths = Vec::new();
    let mut log_paths = Vec::new();
    for (_, base, logs) in slices {
        base_paths.extend(base);
        log_paths.extend(logs);
    }
    (base_paths, log_paths)
}

fn sorted_keys(wanted: &HashMap<String, (String, String)>) -> Vec<&str> {
    let mut sorted_keys: Vec<&str> = wanted.keys().map(String::as_str).collect();
    sorted_keys.sort_unstable();
    sorted_keys
}

async fn open_column_stats_base(
    storage: &Storage,
    base: &str,
) -> Result<(HFileReader, Option<apache_avro::Schema>)> {
    let reader = HFileReader::open(storage, base)
        .await
        .map_err(|e| crate::error::CoreError::HFile(format!("failed to open {base}: {e:?}")))?;
    let schema = reader
        .get_avro_schema()
        .map_err(|e| crate::error::CoreError::HFile(format!("failed to read {base}: {e:?}")))?
        .cloned();
    Ok((reader, schema))
}

fn merge_column_stats_base(
    merged: &mut HashMap<String, ColumnStatsMetadata>,
    wanted: &HashMap<String, (String, String)>,
    sorted_keys: &[&str],
    base: &str,
    mut reader: HFileReader,
    schema: Option<apache_avro::Schema>,
) -> Result<()> {
    let records = reader
        .lookup_records(sorted_keys)
        .map_err(|e| crate::error::CoreError::HFile(format!("failed to read {base}: {e:?}")))?;
    for (_, record) in records {
        let Some(record) = record else { continue };
        apply_column_stats_record(merged, wanted, &record, schema.as_ref())?;
    }
    Ok(())
}

async fn read_column_stats_logs(
    storage: &std::sync::Arc<Storage>,
    hudi_configs: &std::sync::Arc<crate::config::HudiConfigs>,
    log_paths: Vec<String>,
    valid_instants: &std::collections::HashSet<String>,
    log_read_concurrency: usize,
) -> Result<Vec<HFileRecordGroup>> {
    if log_paths.is_empty() {
        return Ok(Vec::new());
    }
    // Only log blocks from instants in the caller's valid set are trusted
    // (Java getValidInstantTimestamps); orphan MDT commits are skipped.
    let scanner = LogFileScanner::new(hudi_configs.clone(), storage.clone())
        .with_read_concurrency(log_read_concurrency);
    let range = InstantRange::exact_match(valid_instants.iter().cloned(), "UTC");
    scanner.scan_hfile_records(log_paths, &range).await
}

fn merge_column_stats_logs(
    merged: &mut HashMap<String, ColumnStatsMetadata>,
    wanted: &HashMap<String, (String, String)>,
    log_groups: &[HFileRecordGroup],
) -> Result<()> {
    for HFileRecordGroup { schema, records } in log_groups {
        for record in records {
            apply_column_stats_record(merged, wanted, record, schema.as_deref())?;
        }
    }
    Ok(())
}

/// The latest slices of the metadata table's `column_stats` partition, read
/// before the keys to look up are known: every base HFile opened and every log
/// block of a valid instant scanned. Looking keys up reads nothing more.
///
/// It holds every base at once until the one lookup it serves, which releases
/// each as it is done with it, so its peak memory is the sum of the partition's
/// base files rather than the largest one. A caller that already knows its keys
/// uses [`load_column_stats_records`] instead.
pub(crate) struct ColumnStatsSource {
    read: std::sync::Mutex<Option<ReadColumnStats>>,
}

struct ReadColumnStats {
    /// Each base with its path and schema, in slice order.
    bases: Vec<(String, HFileReader, Option<apache_avro::Schema>)>,
    logs: Vec<HFileRecordGroup>,
}

impl ColumnStatsSource {
    /// See [`load_column_stats_records`] for the arguments. `listed` is a
    /// listing of the partition already taken, when given.
    pub(crate) async fn read(
        storage: std::sync::Arc<Storage>,
        hudi_configs: std::sync::Arc<crate::config::HudiConfigs>,
        valid_instants: &std::collections::HashSet<String>,
        mdt_timeline: Option<&crate::timeline::Timeline>,
        log_read_concurrency: usize,
        listed: Option<Vec<crate::storage::file_metadata::FileMetadata>>,
    ) -> Result<Self> {
        let (base_paths, log_paths) =
            column_stats_slices(storage.as_ref(), mdt_timeline, listed).await?;

        // Bases are read whole, so one at a time: they overlap the log fetch,
        // not each other.
        let read_bases = async {
            let mut bases = Vec::with_capacity(base_paths.len());
            for base in base_paths {
                let (reader, schema) = open_column_stats_base(storage.as_ref(), &base).await?;
                bases.push((base, reader, schema));
            }
            Ok(bases)
        };
        let read_logs = read_column_stats_logs(
            &storage,
            &hudi_configs,
            log_paths,
            valid_instants,
            log_read_concurrency,
        );
        let (bases, logs) = futures::future::try_join(read_bases, read_logs).await?;
        Ok(Self {
            read: std::sync::Mutex::new(Some(ReadColumnStats { bases, logs })),
        })
    }

    /// The merged stats of the `wanted` keys: every base merges before any log
    /// block, in slice order. A source serves one lookup; a second fails.
    pub(crate) fn lookup(
        &self,
        wanted: &HashMap<String, (String, String)>,
    ) -> Result<HashMap<String, ColumnStatsMetadata>> {
        let read = self
            .read
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .ok_or_else(|| {
                crate::error::CoreError::MetadataTable(
                    "the column_stats partition read was already looked up".to_string(),
                )
            })?;
        let mut merged: HashMap<String, ColumnStatsMetadata> = HashMap::new();
        if wanted.is_empty() {
            return Ok(merged);
        }
        let sorted_keys = sorted_keys(wanted);
        for (base, reader, schema) in read.bases {
            merge_column_stats_base(&mut merged, wanted, &sorted_keys, &base, reader, schema)?;
        }
        merge_column_stats_logs(&mut merged, wanted, &read.logs)?;
        Ok(merged)
    }
}

fn apply_column_stats_record(
    merged: &mut HashMap<String, ColumnStatsMetadata>,
    wanted: &HashMap<String, (String, String)>,
    record: &crate::hfile::HFileRecord,
    schema: Option<&apache_avro::Schema>,
) -> Result<()> {
    let Some(key) = record.key_as_str() else {
        return Ok(());
    };
    if !wanted.contains_key(key) {
        return Ok(());
    }
    if let Some(stats) = decode_column_stats_entry(record.value(), schema)? {
        // Java HoodieMetadataPayload semantics: successive stats for a key
        // merge (range union + count sums) unless the newer record is a
        // tombstone or tight-bound, which replaces. Plain last-wins would
        // shrink bounds written by non-tight-bound writers (e.g. Spark
        // partition_stats).
        let payload_merger = crate::metadata::payload_merger::MetadataPayloadMerger;
        match merged.remove(key) {
            Some(existing) => {
                merged.insert(
                    key.to_string(),
                    payload_merger.merge_column_stats(&existing, &stats),
                );
            }
            None => {
                merged.insert(key.to_string(), stats);
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn write_stats_log_blocks(
    table: &Table,
    instant: &str,
    partition: MetadataPartitionType,
    file_id_prefix: &str,
    default_groups: usize,
    file_id_fn: &(dyn Fn(usize) -> String + Sync),
    records: &[(String, ColumnStatsMetadata)],
    is_column_stats: bool,
    version: StatsIndexVersion,
    codec: CompressionCodec,
    mode: LogPut<'_>,
) -> Result<Vec<HoodieWriteStat>> {
    let data_storage = table.file_system_view.storage.as_ref();
    let partition_name = partition.partition_name();
    let num_groups =
        num_file_groups_for_write(table, partition, file_id_prefix, default_groups).await?;
    let schema_json = hoodie_metadata_schema_json()?.to_string();
    let mut by_shard: HashMap<usize, Vec<(String, Vec<u8>)>> = HashMap::new();
    for (key, payload) in records {
        let bytes = if is_column_stats {
            encode_column_stats(payload, version)?
        } else {
            encode_partition_stats(payload, version)?
        };
        let shard = map_record_key_to_file_group_index(key, num_groups);
        by_shard
            .entry(shard)
            .or_default()
            .push((key.clone(), bytes));
    }
    // A file group's log holds only its own keys, so the groups are written
    // together.
    let schema_json = &schema_json;
    // Every group is awaited before a failure is reported, so no put is
    // dropped while in flight.
    futures::future::join_all(by_shard.into_iter().map(|(shard, entries)| async move {
        let file_id = file_id_fn(shard);
        let num_writes = entries.len() as i64;
        let hfile = write_metadata_hfile(entries, schema_json, codec).await?;
        let block = LogFileWriter::write_log_block(
            BlockType::HfileData,
            HashMap::from([
                (BlockMetadataKey::InstantTime, instant.to_string()),
                (BlockMetadataKey::Schema, schema_json.clone()),
            ]),
            &hfile,
        );
        let log_name = format!(".{file_id}_{instant}.log.1_0-0-0");
        let log_rel = format!("{partition_name}/{log_name}");
        let log_size = block.len() as i64;
        put_log(
            data_storage,
            &format!("{METADATA_BASE}/{log_rel}"),
            block,
            mode,
        )
        .await?;
        Ok(HoodieWriteStat {
            file_id: Some(file_id),
            path: Some(log_rel),
            log_files: Some(vec![log_name]),
            prev_commit: Some("null".to_string()),
            num_writes: Some(num_writes),
            total_write_bytes: Some(log_size),
            file_size_in_bytes: Some(log_size),
            partition_path: Some(partition_name.to_string()),
            ..Default::default()
        })
    }))
    .await
    .into_iter()
    .collect()
}

/// Write the MDT deltacommit for one data instant: requested + inflight fencing
/// then a completed `{instant}_{completion}.deltacommit` (Java MOR MDT).
///
/// One deltacommit per instant — callers collect write stats from all touched
/// MDT partitions and commit once, like Java `commitInternal`. Completed bytes
/// must be valid Avro `HoodieCommitMetadata` — Spark skips instants whose
/// metadata does not parse, which drops MDT log files from the file slice.
pub(crate) async fn write_metadata_commit(
    storage: &Storage,
    instant: &str,
    partition_to_write_stats: HashMap<String, Vec<HoodieWriteStat>>,
    timezone: &str,
) -> Result<()> {
    if partition_to_write_stats.values().all(|s| s.is_empty()) {
        return Ok(());
    }
    fence_metadata_commit(storage, instant).await?;
    complete_metadata_commit(storage, instant, partition_to_write_stats, timezone).await
}

/// Whether a write fences its metadata delta commit with its data instant,
/// once the data instant's requested file is stored: on every table with a
/// metadata table. The metadata commit is then pending for the whole write,
/// which no reader trusts, and a failed write leaves it for the rollback of
/// the data instant, like one fenced later.
pub(crate) fn fences_metadata_commit_with_instant(table: &Table) -> bool {
    table.is_metadata_table_enabled()
}

/// The first half of [`write_metadata_commit`]: the requested and inflight
/// files of the MDT deltacommit for one data instant.
pub(crate) async fn fence_metadata_commit(storage: &Storage, instant: &str) -> Result<()> {
    crate::write::fence_timeline_instant(
        storage,
        &format!("{METADATA_BASE}/.hoodie/timeline"),
        instant,
        Action::DeltaCommit,
        Vec::new(),
        crate::write::inflight_commit_metadata_bytes("UPSERT", true)?,
    )
    .await
}

/// Whether the MDT timeline holds a file of `instant`'s deltacommit, in any
/// state.
pub(crate) async fn has_metadata_commit(storage: &Storage, instant: &str) -> Result<bool> {
    match storage
        .list_files(Some(&format!("{METADATA_BASE}/.hoodie/timeline")))
        .await
    {
        Ok(files) => Ok(files.iter().any(|file| {
            file.name.starts_with(&format!("{instant}_"))
                || file.name.starts_with(&format!("{instant}."))
        })),
        Err(crate::storage::error::StorageError::ObjectStoreError(
            object_store::Error::NotFound { .. },
        )) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Delete the fencing files [`fence_metadata_commit`] stored for an instant
/// that completes nothing, the inflight file first.
pub(crate) async fn abort_metadata_commit(storage: &Storage, instant: &str) -> Result<()> {
    let timeline = format!("{METADATA_BASE}/.hoodie/timeline");
    for state in ["inflight", "requested"] {
        storage
            .delete_file(&format!("{timeline}/{instant}.deltacommit.{state}"))
            .await?;
    }
    Ok(())
}

/// The second half of [`write_metadata_commit`]: the completed MDT
/// deltacommit of an instant [`fence_metadata_commit`] fenced.
/// `timezone` is the data table's timeline timezone, which its metadata table's instants share.
pub(crate) async fn complete_metadata_commit(
    storage: &Storage,
    instant: &str,
    partition_to_write_stats: HashMap<String, Vec<HoodieWriteStat>>,
    timezone: &str,
) -> Result<()> {
    let timeline = format!("{METADATA_BASE}/.hoodie/timeline");
    let metadata = HoodieCommitMetadata {
        version: Some(1),
        operation_type: Some("UPSERT".to_string()),
        partition_to_write_stats: Some(partition_to_write_stats),
        compacted: Some(false),
        extra_metadata: Some(HashMap::new()),
        partition_to_replace_file_ids: None,
    };
    // Completion time is minted at completion, after the requested time (Java
    // generates it through the same monotonic skew-adjusting time generator).
    let completion = crate::write::append::generate_instant_time(timezone).await;
    let completed_path = format!("{timeline}/{instant}_{completion}.deltacommit");
    storage
        .put_file_if_absent(&completed_path, metadata.to_avro_bytes()?)
        .await?;
    Ok(())
}

/// Convert a timeline instant to epoch millis for the record index.
///
/// The zone is the table's `hoodie.table.timeline.timezone`, matching Java's
/// HoodieInstantTimeGenerator: parsing a LOCAL-zone table's instants as UTC
/// writes an offset instantTime into the index.
///
/// An instant that does not parse in `timezone` is an error naming the instant;
/// storing a fallback value would put a wrong instantTime in the index.
pub(crate) fn instant_to_epoch_millis_in(instant: &str, timezone: &str) -> Result<i64> {
    Instant::parse_datetime(instant, timezone)
        .map(|dt| dt.timestamp_millis())
        .map_err(|error| {
            crate::error::CoreError::Timeline(format!(
                "Cannot convert timeline instant '{instant}' in timezone '{timezone}' to epoch \
                 millis: {error}"
            ))
        })
}

/// The zone the table's instants are minted in: `hoodie.table.timeline.timezone`, LOCAL when
/// unset.
pub(crate) fn timeline_timezone(hudi_configs: &crate::config::HudiConfigs) -> String {
    hudi_configs
        .get_or_default(crate::config::table::HudiTableConfig::TimelineTimezone)
        .into()
}

/// Epoch millis of `instant` in the zone the table mints instants in.
pub(crate) fn instant_millis(
    hudi_configs: &crate::config::HudiConfigs,
    instant: &str,
) -> Result<i64> {
    instant_to_epoch_millis_in(instant, &timeline_timezone(hudi_configs))
}

/// Format epoch millis as a Hudi timeline instant (`yyyyMMddHHmmssSSS`) in
/// `timezone`, the inverse of [`instant_to_epoch_millis_in`].
pub fn epoch_millis_to_instant_in(millis: i64, timezone: &str) -> String {
    use crate::config::table::TimelineTimezoneValue;
    use chrono::{Local, TimeZone, Utc};
    use std::str::FromStr;
    const FORMAT: &str = "%Y%m%d%H%M%S%3f";
    let formatted = match TimelineTimezoneValue::from_str(timezone) {
        Ok(TimelineTimezoneValue::Local) => Local
            .timestamp_millis_opt(millis)
            .single()
            .map(|dt| dt.format(FORMAT).to_string()),
        _ => Utc
            .timestamp_millis_opt(millis)
            .single()
            .map(|dt| dt.format(FORMAT).to_string()),
    };
    formatted.unwrap_or_else(|| format!("{millis:017}"))
}

#[cfg(test)]
mod tests {

    /// A create-if-absent log put that finds a log with the very bytes it
    /// would store takes it as stored, and records it; one with other bytes is
    /// refused and recorded as nothing.
    #[tokio::test]
    async fn test_create_only_log_put_takes_a_log_with_its_bytes_as_stored() {
        let dir = tempfile::tempdir().unwrap();
        let storage =
            Storage::new_with_base_url(url::Url::from_directory_path(dir.path()).unwrap()).unwrap();
        let created = std::sync::Mutex::new(Vec::new());
        let path = ".hoodie/metadata/partition_stats/.partition-stats-0000-0_1.log.1_0-0-0";
        storage.put_file(path, b"same".to_vec()).await.unwrap();
        put_log(
            &storage,
            path,
            b"same".to_vec(),
            LogPut::CreateOnly(&created),
        )
        .await
        .unwrap();
        let error = put_log(
            &storage,
            path,
            b"other".to_vec(),
            LogPut::CreateOnly(&created),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("already exists"), "{error}");
        let created = created.into_inner().unwrap();
        assert_eq!(
            created
                .iter()
                .map(|log| log.path.as_str())
                .collect::<Vec<_>>(),
            [path]
        );
        assert_eq!(storage.get_file_data(path).await.unwrap().as_ref(), b"same");
    }
    use super::*;
    use crate::hfile::HFileWriter;
    use crate::metadata::table::encode::encode_record_index_entry;

    /// A metadata HFile is cut into blocks of about Java's log block size, and
    /// a keyed read of it finds a key in any block.
    #[test]
    fn test_metadata_hfile_cuts_blocks_at_the_log_block_size() {
        let schema = record_index_metadata_avro_schema_json().unwrap();
        let value = vec![7u8; 100];
        let entries: Vec<(String, Vec<u8>)> = (0..30_000)
            .rev()
            .map(|i| (format!("key-{i:08}"), value.clone()))
            .collect();
        let bytes = encode_metadata_hfile(&entries, schema, CompressionCodec::Gzip).unwrap();
        let reader = HFileReader::new(bytes).unwrap();
        let blocks = reader.blocks_for_predicate(
            &crate::file_group::base_file::reader::KeyPredicate::Prefixes(vec![String::new()]),
        );
        // 30,000 cells of about 133 bytes each.
        assert_eq!(blocks.len(), 4, "{blocks:?}");
        let keys = ["key-00000000", "key-00012345", "key-00029999"];
        let found = reader.blocks_for_keys(&keys);
        let mut got = Vec::new();
        for entry in &found {
            got.extend(
                reader
                    .records_in_block(entry, |key| keys.contains(&key))
                    .unwrap(),
            );
        }
        let got: Vec<&str> = got.iter().map(|r| r.key_as_str().unwrap()).collect();
        assert_eq!(got, keys);
    }

    /// The prefix-first sort orders keys as a stable sort by the whole key
    /// does: keys shorter than the prefix, keys that end in or hold NUL bytes,
    /// keys sharing their first eight bytes, non-ASCII keys, and repeated keys
    /// (which keep their input order).
    #[test]
    fn test_sorted_by_key_matches_a_stable_sort_by_the_whole_key() {
        let keys = [
            "b",
            "",
            "a\0",
            "a",
            "abcdefgh2",
            "abcdefgh1",
            "abcdefgh",
            "abcdefg\0x",
            "abcdefg",
            "\u{e9}t\u{e9}",
            "zz",
            "a",
            "abcdefgh1",
            "\u{1F600}",
            "b\0\0",
        ];
        let cells: Vec<(usize, String)> = keys
            .iter()
            .enumerate()
            .map(|(index, key)| (index, key.to_string()))
            .collect();
        let refs: Vec<&(usize, String)> = cells.iter().collect();
        let mut expected = refs.clone();
        expected.sort_by(|left, right| left.1.cmp(&right.1));
        let sorted = sorted_by_key(&refs);
        assert_eq!(sorted, expected);
        assert!(sorted_by_key(&[]).is_empty());
    }

    /// Shards follow Java's `Math.abs(key.hashCode()) % n` for ASCII keys and
    /// for keys with BMP and supplementary-plane characters alike; expected
    /// shards are those of the Java hash codes in the comments.
    #[test]
    fn test_map_record_key_to_file_group_index_matches_java_hash_code() {
        let cases = [
            // "hello".hashCode() == 99162322
            ("hello", 2, 0),
            // -449777821
            ("6f1c1b3e-8d0a-4b5e-9c1d-2a3b4c5d6e7f", 1, 3),
            // 226791152
            ("wr_order_number:7,wr_item_sk:9", 2, 0),
            // 61901279: U+00E9, then U+1F600 as a surrogate pair, then 'k'
            ("\u{e9}\u{1F600}k", 9, 6),
        ];
        for (key, shard_of_10, shard_of_7) in cases {
            assert_eq!(
                map_record_key_to_file_group_index(key, 10),
                shard_of_10,
                "{key}"
            );
            assert_eq!(
                map_record_key_to_file_group_index(key, 7),
                shard_of_7,
                "{key}"
            );
        }
        assert_eq!(map_record_key_to_file_group_index("hello", 1), 0);
    }

    #[test]
    fn test_metadata_hfile_codec_accepts_none_and_gz_only() {
        assert_eq!(metadata_hfile_codec(None).unwrap(), CompressionCodec::Gzip);
        for value in ["", "GZ", "gz", "Gz"] {
            assert_eq!(
                metadata_hfile_codec(Some(value)).unwrap(),
                CompressionCodec::Gzip
            );
        }
        for value in ["NONE", "none", "None"] {
            assert_eq!(
                metadata_hfile_codec(Some(value)).unwrap(),
                CompressionCodec::None
            );
        }
        for value in [
            "SNAPPY", "zstd", "LZ4", "bz2", "LZO", "gzip", " gz", "deflate",
        ] {
            let error = metadata_hfile_codec(Some(value)).unwrap_err().to_string();
            assert!(
                error.contains(HFILE_COMPRESSION_ALGORITHM) && error.contains("only NONE and GZ"),
                "{error}"
            );
        }
    }

    /// Record index instants encode and decode in the same zone.
    #[test]
    #[serial_test::serial(env_vars)]
    fn test_record_index_instant_round_trips_in_each_zone() {
        let instant = "20260102030405678";
        for zone in ["UTC", "LOCAL"] {
            let millis = instant_to_epoch_millis_in(instant, zone).unwrap();
            assert_eq!(epoch_millis_to_instant_in(millis, zone), instant, "{zone}");
        }
    }

    /// An instant that does not parse is rejected instead of stored as a
    /// fallback epoch value.
    #[test]
    fn test_record_index_instant_unparseable_is_rejected() {
        for instant in ["not-a-timestamp", "20261340000000000"] {
            let error = instant_to_epoch_millis_in(instant, "UTC")
                .unwrap_err()
                .to_string();
            assert!(error.contains(instant), "{error}");
        }
    }

    /// The latest slices of `partition`, fencing bases by listing the MDT
    /// timeline or, with `loaded`, with the timeline a metadata table handle
    /// loads, as a write does.
    async fn latest_slices_fenced_by(
        storage: &Storage,
        partition: &str,
        loaded: bool,
    ) -> Result<Vec<(String, Option<String>, Vec<String>)>> {
        if !loaded {
            return mdt_partition_latest_slices(storage, partition).await;
        }
        let timeline = load_mdt_timeline(storage).await?;
        mdt_partition_latest_slices_fenced(storage, partition, Some(&timeline), None).await
    }

    async fn load_mdt_timeline(storage: &Storage) -> Result<crate::timeline::Timeline> {
        use crate::config::HudiConfigs;
        use crate::config::table::HudiTableConfig;
        let mdt_url = crate::storage::util::join_url_segments(&storage.base_url, &[METADATA_BASE])?;
        let configs = std::sync::Arc::new(HudiConfigs::new([
            (HudiTableConfig::BasePath, mdt_url.to_string()),
            (HudiTableConfig::TableVersion, "8".to_string()),
        ]));
        let mdt_storage = Storage::new(std::sync::Arc::new(HashMap::new()), configs.clone())?;
        crate::timeline::Timeline::new_from_storage(configs, mdt_storage, None).await
    }

    /// Fabricate an MDT partition dir plus a timeline whose completed
    /// instants are `committed`; base admission depends on the latter.
    async fn slices_for_with_timeline(
        files: &[&str],
        committed: &[&str],
        loaded: bool,
    ) -> Result<Vec<(String, Option<String>, Vec<String>)>> {
        let dir = tempfile::tempdir().unwrap();
        let partition_dir = dir.path().join(".hoodie/metadata/column_stats");
        std::fs::create_dir_all(&partition_dir).unwrap();
        for name in files {
            std::fs::write(partition_dir.join(name), b"").unwrap();
        }
        let timeline_dir = dir.path().join(".hoodie/metadata/.hoodie/timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        for instant in committed {
            std::fs::write(
                timeline_dir.join(format!("{instant}_{instant}.deltacommit")),
                b"{}",
            )
            .unwrap();
        }
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(base_url)?;
        latest_slices_fenced_by(storage.as_ref(), "column_stats", loaded).await
    }

    async fn slices_for(files: &[&str]) -> Result<Vec<(String, Option<String>, Vec<String>)>> {
        // All referenced instants committed.
        slices_for_with_timeline(
            files,
            &[
                "00000000000000010",
                "00000000000000020",
                "00000000000000030",
                "00000000000000040",
            ],
            false,
        )
        .await
    }

    #[tokio::test]
    async fn test_mdt_latest_slice_multi_base_excludes_pre_compaction_logs() {
        // Post-compaction layout: bootstrap base + old logs, then a compacted
        // base at t=30. Only the newer base and the post-compaction log form
        // the live slice.
        let slices = slices_for(&[
            "col-stats-0000-0_0-0-0_00000000000000010.hfile",
            ".col-stats-0000-0_00000000000000020.log.1_0-0-0",
            "col-stats-0000-0_0-1-0_00000000000000030.hfile",
            ".col-stats-0000-0_00000000000000040.log.1_0-0-0",
            ".hoodie_partition_metadata",
        ])
        .await
        .unwrap();
        assert_eq!(slices.len(), 1);
        let (file_id, base, logs) = &slices[0];
        assert_eq!(file_id, "col-stats-0000-0");
        assert!(
            base.as_ref()
                .unwrap()
                .ends_with("col-stats-0000-0_0-1-0_00000000000000030.hfile")
        );
        assert_eq!(logs.len(), 1);
        assert!(logs[0].ends_with(".col-stats-0000-0_00000000000000040.log.1_0-0-0"));
    }

    #[tokio::test]
    async fn test_mdt_latest_slice_admits_archived_base_without_reading_history() {
        // The bootstrap base's instant (t=10) is archived off the MDT timeline,
        // which now starts at t=20, and the history cannot be parsed. The base
        // sits below the archival boundary, so it is committed; the t=40 base
        // has no completed instant and stays fenced.
        let dir = tempfile::tempdir().unwrap();
        let partition_dir = dir.path().join(".hoodie/metadata/column_stats");
        std::fs::create_dir_all(&partition_dir).unwrap();
        for name in [
            "col-stats-0000-0_0-0-0_20260101000000010.hfile",
            ".col-stats-0000-0_20260101000000020.log.1_0-0-0",
            "col-stats-0000-0_0-1-0_20260101000000040.hfile",
        ] {
            std::fs::write(partition_dir.join(name), b"").unwrap();
        }
        let timeline_dir = dir.path().join(".hoodie/metadata/.hoodie/timeline");
        let history_dir = timeline_dir.join("history");
        std::fs::create_dir_all(&history_dir).unwrap();
        std::fs::write(
            timeline_dir.join("20260101000000020_20260101000000021.deltacommit"),
            b"{}",
        )
        .unwrap();
        std::fs::write(timeline_dir.join("20260101000000040.commit.requested"), b"").unwrap();
        std::fs::write(history_dir.join("_version_"), b"1").unwrap();
        std::fs::write(
            history_dir.join("manifest_1"),
            br#"{"files":[{"fileName":"20260101000000010_20260101000000010_0.parquet","fileLen":3}]}"#,
        )
        .unwrap();
        std::fs::write(
            history_dir.join("20260101000000010_20260101000000010_0.parquet"),
            b"bad",
        )
        .unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();

        for loaded in [false, true] {
            let slices = latest_slices_fenced_by(storage.as_ref(), "column_stats", loaded)
                .await
                .unwrap();
            assert_eq!(slices.len(), 1, "loaded {loaded}");
            let (_, base, logs) = &slices[0];
            assert!(
                base.as_ref().is_some_and(
                    |base| base.ends_with("col-stats-0000-0_0-0-0_20260101000000010.hfile")
                ),
                "loaded {loaded}: {base:?}"
            );
            assert_eq!(logs.len(), 1, "loaded {loaded}");
        }
    }

    #[test]
    fn test_global_record_index_file_id() {
        assert!(is_global_record_index_file_id("record-index-0000-0"));
        assert!(is_global_record_index_file_id("record-index-0012-0"));
        for partitioned in [
            "record-index-sf-0000-0",
            "record-index-2024-0000-0",
            "record-index-2024-01-01-0003-0",
        ] {
            assert!(
                !is_global_record_index_file_id(partitioned),
                "{partitioned}"
            );
        }
    }

    #[tokio::test]
    async fn test_mdt_latest_slice_orders_logs_numerically_past_ten() {
        // Log versions 1..=12 must come back in numeric order, not the
        // lexicographic order a raw listing sort would produce (1, 10, 11, ...).
        let names: Vec<String> = (1..=12)
            .map(|v| format!(".col-stats-0000-0_00000000000000020.log.{v}_0-0-0"))
            .collect();
        let mut files: Vec<&str> = names.iter().map(String::as_str).collect();
        files.push("col-stats-0000-0_0-0-0_00000000000000010.hfile");
        let slices = slices_for(&files).await.unwrap();
        assert_eq!(slices.len(), 1);
        let logs = &slices[0].2;
        assert_eq!(logs.len(), 12);
        for (i, log) in logs.iter().enumerate() {
            assert!(
                log.ends_with(&format!(".log.{}_0-0-0", i + 1)),
                "log {i} out of order: {log}"
            );
        }
    }

    /// An HFile of a shard whose instant never completed on the metadata
    /// timeline, as a crashed writer leaves, does not change the record
    /// index's shard count, whether the count fences bases by listing the
    /// metadata timeline or, in a write, with the metadata table it opened. A
    /// table without the partition takes the default.
    #[tokio::test]
    async fn test_record_index_num_file_groups_ignores_uncommitted_shards() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let partition_dir = dir.path().join(".hoodie/metadata/record_index");
        let committed: std::collections::BTreeSet<String> = std::fs::read_dir(&partition_dir)
            .unwrap()
            .filter_map(|entry| {
                let name = entry.unwrap().file_name().into_string().unwrap();
                let shard = name
                    .trim_start_matches('.')
                    .strip_prefix(RECORD_INDEX_FILE_ID_PREFIX)?
                    .get(..4)?;
                Some(shard.to_string())
            })
            .collect();
        assert!(!committed.is_empty());
        std::fs::write(
            partition_dir.join(format!(
                "{}_0-0-0_29991231000000000.hfile",
                record_index_file_id(committed.len())
            )),
            b"",
        )
        .unwrap();
        assert_eq!(
            record_index_num_file_groups_for_write(&table)
                .await
                .unwrap(),
            committed.len()
        );
        table.reload_timeline_for_write().await.unwrap();
        assert!(table.write_in_progress());
        assert_eq!(
            record_index_num_file_groups_for_write(&table)
                .await
                .unwrap(),
            committed.len()
        );

        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_record_index_enabled(false)
            .create()
            .await
            .unwrap();
        assert_eq!(
            record_index_num_file_groups_for_write(&table)
                .await
                .unwrap(),
            DEFAULT_RLI_NUM_FILE_GROUPS
        );
        table.reload_timeline_for_write().await.unwrap();
        assert_eq!(
            record_index_num_file_groups_for_write(&table)
                .await
                .unwrap(),
            DEFAULT_RLI_NUM_FILE_GROUPS
        );
    }

    #[tokio::test]
    async fn test_mdt_latest_slice_ignores_uncommitted_compaction_base() {
        // A compaction HFile whose MDT .commit never completed (crash between
        // file write and commit) must not shadow the committed slice: the
        // older committed base stays active WITH its logs.
        for loaded in [false, true] {
            let slices = slices_for_with_timeline(
                &[
                    "col-stats-0000-0_0-0-0_00000000000000010.hfile",
                    ".col-stats-0000-0_00000000000000020.log.1_0-0-0",
                    "col-stats-0000-0_0-1-0_00000000000000030.hfile",
                ],
                &["00000000000000010", "00000000000000020"],
                loaded,
            )
            .await
            .unwrap();
            assert_eq!(slices.len(), 1, "loaded {loaded}");
            let (_, base, logs) = &slices[0];
            assert!(
                base.as_ref().is_some_and(
                    |base| base.ends_with("col-stats-0000-0_0-0-0_00000000000000010.hfile")
                ),
                "loaded {loaded}: committed base must stay active, got {base:?}"
            );
            assert_eq!(logs.len(), 1, "loaded {loaded}");
        }
    }

    /// Fencing bases with the metadata table's loaded timeline admits the same
    /// slices as listing the MDT timeline, and the column_stats records read
    /// with it, files fetched concurrently, equal those read by listing and
    /// fetching one file at a time. Both fixtures hold two column_stats file
    /// groups, each a compacted base plus logs.
    #[tokio::test]
    async fn test_load_column_stats_records_same_across_fence_source_and_read_concurrency() {
        use crate::config::read_options::ReadOptions;
        use crate::table::Table;
        use hudi_test::SampleTable;

        for sample in [
            SampleTable::V9TxnsSimpleMeta,
            SampleTable::V9TxnsNonpartMeta,
        ] {
            let table = Table::new(&sample.path_to_cow()).await.unwrap();
            let mdt = table.get_or_init_metadata_table().await.unwrap();
            let storage = table.file_system_view.storage.clone();
            let partition = MetadataPartitionType::ColumnStats.partition_name();

            let listed = mdt_partition_latest_slices(storage.as_ref(), partition)
                .await
                .unwrap();
            let fenced = mdt_partition_latest_slices_fenced(
                storage.as_ref(),
                partition,
                Some(&mdt.timeline),
                None,
            )
            .await
            .unwrap();
            assert_eq!(fenced, listed, "{sample:?}");
            let from_listing = mdt_partition_latest_slices_fenced(
                storage.as_ref(),
                partition,
                Some(&mdt.timeline),
                Some(
                    storage
                        .list_files(Some(&format!("{METADATA_BASE}/{partition}")))
                        .await
                        .unwrap(),
                ),
            )
            .await
            .unwrap();
            assert_eq!(from_listing, listed, "{sample:?}");
            assert_eq!(listed.len(), 2, "{sample:?}: {listed:?}");
            assert!(
                listed
                    .iter()
                    .all(|(_, base, logs)| base.is_some() && !logs.is_empty()),
                "{sample:?}: {listed:?}"
            );

            let schema = table.get_schema().await.unwrap();
            let mut wanted: HashMap<String, (String, String)> = HashMap::new();
            for file_slice in table.get_file_slices(&ReadOptions::new()).await.unwrap() {
                let file_name = file_slice.base_file.as_ref().unwrap().file_name();
                for field in schema.fields() {
                    wanted.insert(
                        column_stats_index_key(
                            &file_slice.partition_path,
                            &file_name,
                            field.name(),
                        ),
                        (file_name.clone(), field.name().clone()),
                    );
                }
            }
            let valid_instants = table.valid_metadata_instants().await.unwrap();
            let expected = load_column_stats_records(
                storage.clone(),
                table.hudi_configs.clone(),
                &wanted,
                &valid_instants,
                None,
                1,
            )
            .await
            .unwrap();
            let actual = load_column_stats_records(
                storage.clone(),
                table.hudi_configs.clone(),
                &wanted,
                &valid_instants,
                Some(&mdt.timeline),
                4,
            )
            .await
            .unwrap();
            assert!(!expected.is_empty(), "{sample:?}");
            assert_eq!(actual, expected, "{sample:?}");
        }
    }

    /// Keys with records in a base and in several logs merge in slice order,
    /// whatever order the files are fetched in, through both the streaming
    /// load and a [`ColumnStatsSource`]: every base before any log, a
    /// tombstone wins over the records before it and yields to the ones after
    /// it, a tight-bound log replaces a wider base, and non-tight ranges union.
    #[tokio::test]
    async fn test_column_stats_lookups_merge_in_slice_order() {
        fn stats(range: Option<(i64, i64)>, tight: bool) -> ColumnStatsMetadata {
            ColumnStatsMetadata {
                file_name: "f.parquet".to_string(),
                column_name: "c".to_string(),
                min_value: range.map(|(min, _)| ColumnStatValue::Long(min)),
                max_value: range.map(|(_, max)| ColumnStatValue::Long(max)),
                value_count: 1,
                null_count: 0,
                total_size: 0,
                total_uncompressed_size: 0,
                is_deleted: range.is_none(),
                is_tight_bound: tight,
                decoded_value_type_ordinal: None,
            }
        }
        fn hfile(records: &[(&str, ColumnStatsMetadata)]) -> Vec<u8> {
            let entries: Vec<(String, Vec<u8>)> = records
                .iter()
                .map(|(key, payload)| {
                    (
                        key.to_string(),
                        encode_column_stats(payload, StatsIndexVersion::V2).unwrap(),
                    )
                })
                .collect();
            let schema = hoodie_metadata_schema_json().unwrap().to_string();
            HFileWriter::write(
                &entries,
                BTreeMap::from([("schema".to_string(), schema.into_bytes())]),
            )
            .unwrap()
        }
        fn log(instant: &str, records: &[(&str, ColumnStatsMetadata)]) -> Vec<u8> {
            let schema = hoodie_metadata_schema_json().unwrap().to_string();
            LogFileWriter::write_log_block(
                BlockType::HfileData,
                HashMap::from([
                    (BlockMetadataKey::InstantTime, instant.to_string()),
                    (BlockMetadataKey::Schema, schema),
                ]),
                &hfile(records),
            )
        }

        let (t10, t20, t30) = (
            "00000000000000010",
            "00000000000000020",
            "00000000000000030",
        );
        let dir = tempfile::tempdir().unwrap();
        let partition_dir = dir.path().join(".hoodie/metadata/column_stats");
        std::fs::create_dir_all(&partition_dir).unwrap();
        let files = [
            // A base plus two logs.
            (
                format!("col-stats-0000-0_0-0-0_{t10}.hfile"),
                hfile(&[
                    ("key0", stats(Some((1, 5)), false)),
                    ("key1", stats(Some((1, 5)), false)),
                    ("key3", stats(Some((1, 9)), false)),
                ]),
            ),
            (
                format!(".col-stats-0000-0_{t20}.log.1_0-0-0"),
                log(
                    t20,
                    &[
                        ("key0", stats(Some((8, 9)), false)),
                        ("key1", stats(None, false)),
                        ("key3", stats(Some((3, 4)), true)),
                    ],
                ),
            ),
            (
                format!(".col-stats-0000-0_{t30}.log.1_0-0-0"),
                log(
                    t30,
                    &[
                        ("key0", stats(Some((0, 2)), false)),
                        ("key1", stats(Some((7, 8)), false)),
                    ],
                ),
            ),
            // Logs only.
            (
                format!(".col-stats-0001-0_{t20}.log.1_0-0-0"),
                log(t20, &[("key2", stats(Some((1, 2)), true))]),
            ),
            (
                format!(".col-stats-0001-0_{t30}.log.1_0-0-0"),
                log(t30, &[("key2", stats(None, false))]),
            ),
        ];
        for (name, bytes) in &files {
            std::fs::write(partition_dir.join(name), bytes).unwrap();
        }
        let timeline_dir = dir.path().join(".hoodie/metadata/.hoodie/timeline");
        std::fs::create_dir_all(&timeline_dir).unwrap();
        for instant in [t10, t20, t30] {
            std::fs::write(
                timeline_dir.join(format!("{instant}_{instant}.deltacommit")),
                b"{}",
            )
            .unwrap();
        }
        let storage =
            Storage::new_with_base_url(url::Url::from_directory_path(dir.path()).unwrap()).unwrap();
        let wanted: HashMap<String, (String, String)> = ["key0", "key1", "key2", "key3"]
            .into_iter()
            .map(|key| (key.to_string(), (String::new(), String::new())))
            .collect();
        let valid_instants: std::collections::HashSet<String> =
            [t10, t20, t30].into_iter().map(str::to_string).collect();

        let configs = std::sync::Arc::new(crate::config::HudiConfigs::empty());
        for concurrency in [1, 4] {
            let loaded = load_column_stats_records(
                storage.clone(),
                configs.clone(),
                &wanted,
                &valid_instants,
                None,
                concurrency,
            )
            .await
            .unwrap();
            let looked_up = ColumnStatsSource::read(
                storage.clone(),
                configs.clone(),
                &valid_instants,
                None,
                concurrency,
                None,
            )
            .await
            .unwrap()
            .lookup(&wanted)
            .unwrap();
            for (path, merged) in [("load", &loaded), ("source", &looked_up)] {
                let range = |key: &str| {
                    let stats = &merged[key];
                    (
                        stats.is_deleted,
                        stats.min_value.clone(),
                        stats.max_value.clone(),
                    )
                };
                let long = |v: i64| Some(ColumnStatValue::Long(v));
                let case = format!("{path}, concurrency {concurrency}");
                assert_eq!(range("key0"), (false, long(0), long(9)), "{case}");
                assert_eq!(range("key1"), (false, long(7), long(8)), "{case}");
                assert!(range("key2").0, "{case}: the later tombstone wins");
                assert_eq!(
                    range("key3"),
                    (false, long(3), long(4)),
                    "{case}: the tight-bound log replaces the wider base"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_mdt_latest_slice_log_only_group_and_missing_partition() {
        // Spark lays out column_stats as log-only file groups: every log of
        // such a group is live, in log order.
        let slices = slices_for(&[
            ".col-stats-0000-0_00000000000000020.log.1_0-0-0",
            ".col-stats-0000-0_00000000000000001.log.1_0-0-0",
            ".col-stats-0001-0_00000000000000001.log.1_0-0-0",
        ])
        .await
        .unwrap();
        assert_eq!(slices.len(), 2);
        let (file_id, base, logs) = &slices[0];
        assert_eq!(file_id, "col-stats-0000-0");
        assert!(base.is_none());
        assert_eq!(logs.len(), 2);
        assert!(logs[0].ends_with(".col-stats-0000-0_00000000000000001.log.1_0-0-0"));
        assert!(logs[1].ends_with(".col-stats-0000-0_00000000000000020.log.1_0-0-0"));
        assert_eq!(slices[1].0, "col-stats-0001-0");

        // Missing partition directory is an empty result, not an error.
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(".hoodie")).unwrap();
        let base_url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let slices = mdt_partition_latest_slices(storage.as_ref(), "column_stats")
            .await
            .unwrap();
        assert!(slices.is_empty());
    }

    fn id_value_batch(rows: &[(&str, i64)]) -> arrow_array::RecordBatch {
        use arrow_array::{Int64Array, StringArray};
        let schema = std::sync::Arc::new(Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new("value", arrow_schema::DataType::Int64, false),
        ]));
        arrow_array::RecordBatch::try_new(
            schema,
            vec![
                std::sync::Arc::new(StringArray::from(
                    rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
                )),
                std::sync::Arc::new(Int64Array::from(
                    rows.iter().map(|(_, v)| *v).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    #[tokio::test]
    async fn test_record_index_with_delete_only_log_after_compaction() {
        use crate::config::table::TableTypeValue;
        use crate::index::{HoodieIndex, HoodieKey, RecordIndex};

        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table
            .append([id_value_batch(&[("a", 1), ("b", 2)])])
            .await
            .unwrap();
        let key = |k: &str| HoodieKey {
            record_key: k.to_string(),
            partition_path: String::new(),
        };

        // Compact the record index the way a Spark MDT compaction does: every
        // shard gets a committed base holding its entries, so the delete below
        // is the only live log in the partition.
        let compaction_instant = crate::write::append::generate_instant_time("local").await;
        let mdt = dir.path().join(METADATA_BASE);
        let schema_json = record_index_metadata_avro_schema_json()
            .unwrap()
            .to_string();
        let locations = RecordIndex
            .tag_location(&table, &[key("a"), key("b")])
            .await
            .unwrap();
        for record_key in ["a", "b"] {
            let location = locations[&key(record_key)].clone().unwrap();
            let entry = RecordIndexEntry {
                record_key: record_key.to_string(),
                partition_path: location.partition_path,
                file_id: location.file_id,
                instant_time_millis: instant_millis(&table.hudi_configs, &location.instant_time)
                    .unwrap(),
                is_deleted: false,
            };
            let base = HFileWriter::write(
                &[(
                    record_key.to_string(),
                    encode_record_index_entry(&entry).unwrap(),
                )],
                BTreeMap::from([("schema".to_string(), schema_json.clone().into_bytes())]),
            )
            .unwrap();
            let shard = map_record_key_to_file_group_index(record_key, DEFAULT_RLI_NUM_FILE_GROUPS);
            std::fs::write(
                mdt.join(format!(
                    "record_index/{}_0-0-0_{compaction_instant}.hfile",
                    record_index_file_id(shard)
                )),
                base,
            )
            .unwrap();
        }
        let timeline = mdt.join(".hoodie/timeline");
        let latest_deltacommit = std::fs::read_dir(&timeline)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.to_string_lossy().ends_with(".deltacommit"))
            .max()
            .unwrap();
        std::fs::copy(
            latest_deltacommit,
            timeline.join(format!("{compaction_instant}_{compaction_instant}.commit")),
        )
        .unwrap();

        table.delete_keys([key("a")]).await.unwrap();
        table.upsert([id_value_batch(&[("b", 20)])]).await.unwrap();

        let tagged = RecordIndex
            .tag_location(&table, &[key("a"), key("b")])
            .await
            .unwrap();
        assert!(tagged[&key("a")].is_none(), "deleted key must stay deleted");
        assert!(tagged[&key("b")].is_some());
    }

    /// A log block as (block type, header, content, footer).
    type LogBlock = (u32, BTreeMap<u32, String>, Vec<u8>, Vec<u8>);

    /// The blocks of a log file, so two files compare equal whatever order
    /// their headers were written in.
    fn parse_log_blocks(mut bytes: &[u8]) -> Vec<LogBlock> {
        use crate::file_group::log_file::log_format::MAGIC;
        fn take<'a>(bytes: &mut &'a [u8], n: usize) -> &'a [u8] {
            let (head, rest) = bytes.split_at(n);
            *bytes = rest;
            head
        }
        let u32_at = |bytes: &mut &[u8]| u32::from_be_bytes(take(bytes, 4).try_into().unwrap());
        let u64_at = |bytes: &mut &[u8]| u64::from_be_bytes(take(bytes, 8).try_into().unwrap());
        let mut blocks = Vec::new();
        while !bytes.is_empty() {
            assert_eq!(take(&mut bytes, MAGIC.len()), MAGIC);
            let block_length = u64_at(&mut bytes) as usize;
            let mut block = take(&mut bytes, block_length - 8);
            assert_eq!(u32_at(&mut block), 1, "log format version");
            let block_type = u32_at(&mut block);
            let mut header = BTreeMap::new();
            for _ in 0..u32_at(&mut block) {
                let key = u32_at(&mut block);
                let len = u32_at(&mut block) as usize;
                let value = String::from_utf8(take(&mut block, len).to_vec()).unwrap();
                header.insert(key, value);
            }
            let content_len = u64_at(&mut block) as usize;
            let content = take(&mut block, content_len).to_vec();
            let footer = block.to_vec();
            assert_eq!(u64_at(&mut bytes) as usize, block_length + MAGIC.len());
            blocks.push((block_type, header, content, footer));
        }
        blocks
    }

    /// Bulk-load inserts and generic entries write the same record index log
    /// blocks, HFile bytes included, as encoding every entry on its own and
    /// sorting each shard's entries, whatever the routing parallelism.
    #[tokio::test]
    async fn test_update_record_index_matches_per_entry_encoding() {
        use crate::config::table::TableTypeValue;

        let dir = tempfile::tempdir().unwrap();
        let table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let storage = table.file_system_view.storage.clone();
        let codec = metadata_hfile_codec_for(&table).unwrap();

        // Locations: UUID file ids with and without a file index, a non-UUID
        // file id, partitioned and not, two instants.
        let locations = [
            (
                "",
                "6a2f3c1e-8b4d-4f6a-9c2e-1d3b5a7f9e0c-0",
                1_700_000_000_000i64,
            ),
            (
                "city=sf",
                "0b9e8d7c-6a5f-4e3d-8c2b-1a0f9e8d7c6b",
                1_700_000_000_000,
            ),
            ("city=sf", "not-a-uuid-file-id", 1_700_000_000_000),
            (
                "",
                "6a2f3c1e-8b4d-4f6a-9c2e-1d3b5a7f9e0c-0",
                1_700_000_123_456,
            ),
        ];
        let mut entries = Vec::new();
        for i in 0..3000usize {
            // Runs of varying length, then alternating locations.
            let location = if i < 2000 { i / 450 % 4 } else { i % 4 };
            let (partition_path, file_id, instant_time_millis) = locations[location];
            entries.push(RecordIndexEntry {
                record_key: format!("key-{:05}", (i * 7919) % 3000),
                partition_path: partition_path.to_string(),
                file_id: file_id.to_string(),
                instant_time_millis,
                is_deleted: false,
            });
        }
        // Every 10th key written again to another file in the same commit, so
        // each shard holds equal keys whose order only a stable sort keeps.
        for i in (0..3000).step_by(10) {
            entries.push(RecordIndexEntry {
                record_key: format!("key-{i:05}"),
                partition_path: "city=la".to_string(),
                file_id: "c4d5e6f7-0a1b-4c2d-8e3f-9a0b1c2d3e4f-1".to_string(),
                instant_time_millis: 1_700_000_999_999,
                is_deleted: false,
            });
        }
        // Non-ASCII keys, and a key written to two files in one commit (its
        // first location is 3).
        for (record_key, location) in [("ключ", 0), ("鍵", 1), ("🔑", 2), ("key-00042", 0)] {
            let (partition_path, file_id, instant_time_millis) = locations[location];
            entries.push(RecordIndexEntry {
                record_key: record_key.to_string(),
                partition_path: partition_path.to_string(),
                file_id: file_id.to_string(),
                instant_time_millis,
                is_deleted: false,
            });
        }
        let deletes: Vec<RecordIndexEntry> = ["gone-1", "gone-2", "key-00007"]
            .into_iter()
            .map(|record_key| RecordIndexEntry {
                record_key: record_key.to_string(),
                partition_path: String::new(),
                file_id: String::new(),
                instant_time_millis: 0,
                is_deleted: true,
            })
            .collect();

        // Reference: every entry encoded on its own, each shard's puts sorted
        // into one HFile, then its deletes.
        let schema_json = record_index_metadata_avro_schema_json()
            .unwrap()
            .to_string();
        let expected = |instant: &str| {
            let mut by_shard: BTreeMap<usize, Vec<u8>> = BTreeMap::new();
            for shard in 0..DEFAULT_RLI_NUM_FILE_GROUPS {
                let puts: Vec<(String, Vec<u8>)> = entries
                    .iter()
                    .filter(|e| {
                        map_record_key_to_file_group_index(
                            &e.record_key,
                            DEFAULT_RLI_NUM_FILE_GROUPS,
                        ) == shard
                    })
                    .map(|e| (e.record_key.clone(), encode_record_index_entry(e).unwrap()))
                    .collect();
                let shard_deletes: Vec<(String, String)> = deletes
                    .iter()
                    .filter(|e| {
                        map_record_key_to_file_group_index(
                            &e.record_key,
                            DEFAULT_RLI_NUM_FILE_GROUPS,
                        ) == shard
                    })
                    .map(|e| (e.record_key.clone(), "record_index".to_string()))
                    .collect();
                let mut log_bytes = Vec::new();
                if !puts.is_empty() {
                    log_bytes.extend(LogFileWriter::write_log_block(
                        BlockType::HfileData,
                        HashMap::from([
                            (BlockMetadataKey::InstantTime, instant.to_string()),
                            (BlockMetadataKey::Schema, schema_json.clone()),
                        ]),
                        &encode_metadata_hfile(&puts, &schema_json, codec).unwrap(),
                    ));
                }
                if !shard_deletes.is_empty() {
                    log_bytes.extend(
                        crate::write::build_delete_log_block(instant, &shard_deletes, 0).unwrap(),
                    );
                }
                if !log_bytes.is_empty() {
                    by_shard.insert(shard, log_bytes);
                }
            }
            by_shard
        };
        let written = |instant: &str, stats: &[HoodieWriteStat]| {
            let mut by_shard = BTreeMap::new();
            for shard in 0..DEFAULT_RLI_NUM_FILE_GROUPS {
                let path = dir.path().join(format!(
                    "{METADATA_BASE}/record_index/.{}_{instant}.log.1_0-0-0",
                    record_index_file_id(shard)
                ));
                if let Ok(bytes) = std::fs::read(path) {
                    by_shard.insert(shard, bytes);
                }
            }
            assert_eq!(stats.len(), by_shard.len());
            by_shard
        };
        let assert_same = |instant: &str, stats: &[HoodieWriteStat]| {
            let expected = expected(instant);
            let written = written(instant, stats);
            assert_eq!(
                written.keys().collect::<Vec<_>>(),
                expected.keys().collect::<Vec<_>>()
            );
            for (shard, bytes) in &written {
                assert_eq!(bytes.len(), expected[shard].len(), "shard {shard} size");
                assert_eq!(
                    parse_log_blocks(bytes),
                    parse_log_blocks(&expected[shard]),
                    "shard {shard} blocks"
                );
            }
            let num_writes: i64 = stats.iter().filter_map(|stat| stat.num_writes).sum();
            assert_eq!(num_writes as usize, entries.len() + deletes.len());
        };

        // Generic entries, puts and deletes mixed.
        let mut mixed = entries.clone();
        mixed.extend(deletes.iter().cloned());
        let instant = "20240101000000001";
        let num_groups = record_index_num_file_groups_for_write(&table)
            .await
            .unwrap();
        let stats = update_record_index(
            storage.as_ref(),
            instant,
            mixed,
            Vec::new(),
            num_groups,
            4,
            codec,
        )
        .await
        .unwrap();
        assert_same(instant, &stats);

        // The same puts as per-file inserts, routed by one task and by several.
        let mut inserts: Vec<RecordIndexInserts> = Vec::new();
        for entry in &entries {
            match inserts.last_mut() {
                Some(run)
                    if run.file_id == entry.file_id
                        && run.partition_path == entry.partition_path
                        && run.instant_time_millis == entry.instant_time_millis =>
                {
                    run.record_keys.push(entry.record_key.clone());
                }
                _ => inserts.push(RecordIndexInserts {
                    partition_path: entry.partition_path.clone(),
                    file_id: entry.file_id.clone(),
                    instant_time_millis: entry.instant_time_millis,
                    record_keys: vec![entry.record_key.clone()],
                }),
            }
        }
        for (instant, parallelism) in [("20240101000000002", 1), ("20240101000000003", 3)] {
            let inserts = inserts
                .iter()
                .map(|run| RecordIndexInserts {
                    partition_path: run.partition_path.clone(),
                    file_id: run.file_id.clone(),
                    instant_time_millis: run.instant_time_millis,
                    record_keys: run.record_keys.clone(),
                })
                .collect();
            let stats = update_record_index(
                storage.as_ref(),
                instant,
                deletes.clone(),
                inserts,
                num_groups,
                parallelism,
                codec,
            )
            .await
            .unwrap();
            assert_same(instant, &stats);
        }
    }

    /// A gated record index update puts no shard log before its gate opens,
    /// puts them all once it opens with `true`, and puts none when it opens
    /// with `false` or is dropped.
    #[tokio::test]
    async fn test_update_record_index_behind_puts_logs_only_through_an_open_gate() {
        let dir = tempfile::tempdir().unwrap();
        let table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let storage = table.file_system_view.storage.clone();
        let codec = metadata_hfile_codec_for(&table).unwrap();
        let inserts = || {
            vec![RecordIndexInserts {
                partition_path: String::new(),
                file_id: "6a2f3c1e-8b4d-4f6a-9c2e-1d3b5a7f9e0c-0".to_string(),
                instant_time_millis: 1_700_000_000_000,
                record_keys: (0..100).map(|i| format!("key-{i}")).collect(),
            }]
        };
        let logs = |instant: &str| {
            std::fs::read_dir(dir.path().join(".hoodie/metadata/record_index"))
                .map(|entries| {
                    entries
                        .filter(|entry| {
                            let name = entry.as_ref().unwrap().file_name();
                            name.to_string_lossy().contains(&format!("_{instant}.log."))
                        })
                        .count()
                })
                .unwrap_or(0)
        };

        let instant = "20240101000000001";
        let (open, gate) = futures::channel::oneshot::channel::<bool>();
        let update = update_record_index_behind(
            storage.as_ref(),
            instant,
            Vec::new(),
            inserts(),
            4,
            4,
            codec,
            Some(futures::FutureExt::shared(gate)),
        );
        let check_then_open = async {
            for _ in 0..20 {
                tokio::task::yield_now().await;
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            let before = logs(instant);
            open.send(true).unwrap();
            before
        };
        let (stats, before) = futures::join!(update, check_then_open);
        let stats = stats.unwrap();
        assert_eq!(before, 0);
        assert!(!stats.is_empty());
        assert_eq!(logs(instant), stats.len());

        for (instant, verdict) in [
            ("20240101000000002", Some(false)),
            ("20240101000000003", None),
        ] {
            let (open, gate) = futures::channel::oneshot::channel::<bool>();
            match verdict {
                Some(verdict) => open.send(verdict).unwrap(),
                None => drop(open),
            }
            let stats = update_record_index_behind(
                storage.as_ref(),
                instant,
                Vec::new(),
                inserts(),
                4,
                4,
                codec,
                Some(futures::FutureExt::shared(gate)),
            )
            .await
            .unwrap();
            assert!(stats.is_empty(), "{verdict:?}");
            assert_eq!(logs(instant), 0, "{verdict:?}");
        }
    }

    /// Routing over several tasks tags each key with its own run's payload
    /// and keeps each shard's keys in input order, whatever the host's
    /// parallelism.
    #[tokio::test]
    async fn test_route_record_index_puts_across_tasks() {
        let num_groups = 4;
        let runs: Vec<RecordIndexInserts> = (0..7)
            .map(|run| RecordIndexInserts {
                partition_path: format!("p{run}"),
                file_id: format!("file-{run}"),
                instant_time_millis: 1_700_000_000_000 + run as i64,
                record_keys: (0..(run + 1) * 5).map(|i| format!("k{run}-{i}")).collect(),
            })
            .collect();
        let mut expected_payloads = Vec::new();
        let mut expected: Vec<Vec<(usize, String)>> = vec![Vec::new(); num_groups];
        for (index, run) in runs.iter().enumerate() {
            expected_payloads.push(encode_record_index_location(
                &run.partition_path,
                &run.file_id,
                run.instant_time_millis,
            ));
            for key in &run.record_keys {
                expected[map_record_key_to_file_group_index(key, num_groups)]
                    .push((index, key.clone()));
            }
        }

        let routed = route_record_index_puts(runs, num_groups, 3).await.unwrap();
        assert_eq!(routed.payloads, expected_payloads);
        assert!(
            routed.puts_by_shard.iter().any(|tasks| tasks.len() > 1),
            "keys must come from more than one routing task"
        );
        let by_shard: Vec<Vec<(usize, String)>> = routed
            .puts_by_shard
            .into_iter()
            .map(|tasks| tasks.into_iter().flatten().collect())
            .collect();
        assert_eq!(by_shard, expected);
    }

    /// A failed put of one empty base file is reported only once the others
    /// have ended, so none lands after `create` has removed the partial table.
    #[tokio::test]
    async fn test_bootstrap_awaits_every_base_file_put_before_a_failure() {
        use crate::storage::fault::{FaultyPutStore, PutFault};
        use crate::storage::recording::{RequestKind, record_all_storage_requests};
        // The failed put ends at once and the others only after the delay.
        let recording = record_all_storage_requests(std::time::Duration::from_millis(10));
        let dir = tempfile::tempdir().unwrap();
        let url = url::Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(url.clone()).unwrap();
        let failing = record_index_file_id(0);
        let faulty = FaultyPutStore::new_for_any_put(
            storage.object_store.clone(),
            PutFault::NotLanded,
            move |path| path.as_ref().contains(&failing),
        );
        let storage = Storage::new_with_object_store(url, faulty, storage.hudi_configs.clone());

        let result = bootstrap_empty_hfile_partition(
            &storage,
            &bootstrap_instant(0),
            MetadataPartitionType::RecordIndex.partition_name(),
            DEFAULT_RLI_NUM_FILE_GROUPS,
            &record_index_file_id,
            record_index_metadata_avro_schema_json().unwrap(),
            DEFAULT_METADATA_HFILE_CODEC,
            "UTC",
        )
        .await;

        assert!(result.is_err());
        assert_eq!(
            recording.log.matching(RequestKind::Put, ".hfile").len(),
            DEFAULT_RLI_NUM_FILE_GROUPS - 1
        );
    }

    /// A log file that completed at a compaction's instant belongs to the slice
    /// that the compaction creates, and one with no completion time to none.
    #[test]
    fn test_completed_before_is_strict_and_needs_a_completion_time() {
        let at = |second| format!("202601010000{second:02}000");
        let name = format!("{}_{}.deltacommit", at(2), at(5));
        let file = crate::storage::file_metadata::FileMetadata::new(name, 1);
        let committed = CommittedInstants::from_files(&[file]);
        assert!(committed.completed_before(&at(2), &at(6)));
        assert!(!committed.completed_before(&at(2), &at(5)));
        assert!(committed.is_committed(&at(1)));
        assert!(!committed.completed_before(&at(1), &at(6)));
    }

    /// An active partition build does not make the base files of archived
    /// instants look uncommitted, those of earlier builds included, and is itself
    /// committed only once it has completed, as is a compaction older than every
    /// active commit. Without a build, the earliest active instant is the boundary.
    #[tokio::test]
    async fn test_a_partition_build_does_not_hide_archived_instants() {
        let build = |n| format!("{n:017}");
        let (archived, active) = ("20260101000001000", "20260101000003000");
        let compaction = "20260101000002000";
        let completed = format!("{}_20260101000005000.deltacommit", build(0));
        let requested = format!("{}.deltacommit.requested", build(0));
        let inflight = format!("{}.deltacommit.inflight", build(0));
        for (names, committed_build) in [
            (vec![], true),
            (vec![&requested], false),
            (vec![&requested, &inflight], false),
            (vec![&requested, &inflight, &completed], true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let timeline = dir.path().join(format!("{METADATA_BASE}/.hoodie/timeline"));
            std::fs::create_dir_all(&timeline).unwrap();
            let other = format!("{active}_20260101000004000.deltacommit");
            let compacting = format!("{compaction}.compaction.requested");
            for name in names.into_iter().chain([&other, &compacting]) {
                std::fs::write(timeline.join(name), "").unwrap();
            }
            let base_url = url::Url::from_directory_path(dir.path()).unwrap();
            let storage = Storage::new_with_base_url(base_url).unwrap();
            let loaded = load_mdt_timeline(&storage).await.unwrap();
            for committed in [
                CommittedInstants::list(&storage).await.unwrap(),
                CommittedInstants::from_timeline(&loaded),
            ] {
                assert!(committed.is_committed(archived));
                assert!(committed.is_committed(active));
                assert!(committed.is_committed(&build(1)), "an archived build");
                assert_eq!(committed.is_committed(&build(0)), committed_build);
                assert!(!committed.is_committed(compaction));
                assert!(!committed.is_committed("20260101000006000"));
            }
        }
    }

    /// A metadata table clean under the instant of a log file whose delta commit
    /// never completed does not let a compaction merge the log file, and one
    /// under a completed delta commit's instant does not hide that commit.
    #[test]
    fn test_only_commit_actions_complete_the_files_of_their_instant() {
        let at = |second| format!("202601010000{second:02}000");
        let committed = |names: &[String]| {
            let files: Vec<_> = names
                .iter()
                .map(|name| crate::storage::file_metadata::FileMetadata::new(name, 1))
                .collect();
            CommittedInstants::from_files(&files)
        };
        let clean = format!("{}_{}.clean", at(2), at(8));
        let pending = format!("{}.deltacommit.inflight", at(2));
        let completed = format!("{}_{}.deltacommit", at(2), at(5));

        let orphan = committed(&[pending, clean.clone()]);
        assert!(!orphan.completed_before(&at(2), &at(9)));
        assert!(!orphan.is_committed(&at(2)));
        for names in [[clean.clone(), completed.clone()], [completed, clean]] {
            assert!(committed(&names).completed_before(&at(2), &at(6)));
        }
    }
}
