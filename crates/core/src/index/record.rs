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
//! Record-level index backed by the metadata table `record_index` partition.

use apache_avro::Schema as AvroSchema;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::Result;
use crate::config::read::HudiReadConfig;
use crate::error::CoreError;
use crate::file_group::base_file::BaseFile;
use crate::file_group::base_file::reader::{KeyMatcher, KeyPredicate};
use crate::file_group::log_file::scanner::{HFileRecordGroup, LogFileScanner};
use crate::hfile::{HFileReader, HFileRecord};
use crate::index::{CopyGroup, CopyGrouper, HoodieIndex, HoodieKey, RecordLocation};
use crate::metadata::table::encode::RecordIndexDecoder;
use crate::metadata::table::records::MetadataPartitionType;
use crate::storage::Storage;
use crate::storage::reader::{HFILE_WHOLE_READ_WITH_KEYS_MAX_SIZE, hfile_whole_read_max_size};
use crate::table::Table;
use crate::timeline::selector::InstantRange;
use crate::util::concurrency::{available_cores, bounded_in_order, spawn_aborting};
use crate::write::metadata::{
    DEFAULT_RLI_NUM_FILE_GROUPS, RECORD_INDEX_FILE_ID_PREFIX, epoch_millis_to_instant_in,
    map_record_key_to_file_group_index, mdt_partition_latest_slices_as_of,
    mdt_partition_latest_slices_for_write, mdt_partition_latest_slices_with_sizes,
    record_index_file_id, shard_count_from_slices, timeline_timezone,
};

/// Metadata-table record-level index (global: key = record key).
#[derive(Clone, Debug, Default)]
pub struct RecordIndex;

impl HoodieIndex for RecordIndex {
    async fn tag_location(
        &self,
        table: &Table,
        keys: &[HoodieKey],
    ) -> Result<HashMap<HoodieKey, Option<RecordLocation>>> {
        if keys.is_empty() {
            return Ok(HashMap::new());
        }

        let storage = table.file_system_view.storage.clone();
        let record_keys: Vec<&str> = keys.iter().map(|key| key.record_key.as_str()).collect();
        let found = lookup_record_index(table, storage, &record_keys).await?;
        let timezone = timeline_timezone(&table.hudi_configs);
        // Entries written by one commit share its instant, so it is formatted
        // once per commit rather than once per key.
        let mut instants: HashMap<i64, String> = HashMap::new();
        Ok(keys
            .iter()
            .map(|key| {
                let location = found.get(&key.record_key).map(|entry| RecordLocation {
                    file_id: entry.file_id.clone(),
                    instant_time: instants
                        .entry(entry.instant_time_millis)
                        .or_insert_with(|| {
                            epoch_millis_to_instant_in(entry.instant_time_millis, &timezone)
                        })
                        .clone(),
                    partition_path: entry.partition_path.clone(),
                });
                (key.clone(), location)
            })
            .collect())
    }
}

/// [`crate::index::TableIndex::stored_copy_groups`] through the record index, which holds at most
/// one copy per record key; a key with a partition path counts only a copy in that partition.
pub(super) async fn stored_copy_groups(
    table: &Table,
    keys: &[HoodieKey],
) -> Result<Vec<CopyGroup>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let storage = table.file_system_view.storage.clone();
    let record_keys: Vec<&str> = keys.iter().map(|key| key.record_key.as_str()).collect();
    let found = lookup_record_index(table, storage, &record_keys).await?;
    let mut grouper = CopyGrouper::with_capacity(keys.len());
    for (position, key) in keys.iter().enumerate() {
        let Some(location) = found.get(key.record_key.as_str()) else {
            continue;
        };
        if key.partition_path.is_empty() || key.partition_path == location.partition_path {
            grouper.add(
                &key.record_key,
                position,
                &location.partition_path,
                &location.file_id,
            );
        }
    }
    Ok(grouper.finish())
}

/// Located record keys; the maps hold every key of a lookup, so they hash with foldhash.
type Located = HashMap<String, LoadedLocation, foldhash::fast::RandomState>;

struct LoadedLocation {
    file_id: String,
    partition_path: String,
    instant_time_millis: i64,
}

/// Locations of `record_keys` in the index's latest state.
async fn lookup_record_index(
    table: &Table,
    storage: Arc<Storage>,
    record_keys: &[&str],
) -> Result<Located> {
    Ok(lookup_as_of(table, storage, record_keys, None, None)
        .await?
        .unwrap_or_default())
}

/// The file groups holding `record_keys` in the snapshot whose latest commit
/// is `as_of`, or `None` when the index cannot answer for that snapshot.
///
/// `snapshot_valid_instants` is the valid-instant set a plan of the snapshot
/// already built; see [`lookup_as_of`]. With `kept` as well, the lookup reads
/// through what the snapshot's earlier lookups read; see [`lookup_kept`].
pub(crate) async fn locate_file_groups(
    table: &Table,
    record_keys: &[&str],
    as_of: &str,
    snapshot_valid_instants: Option<&HashSet<String>>,
    kept: Option<KeptReads<'_>>,
) -> Result<Option<HashSet<(String, String)>>> {
    let storage = table.file_system_view.storage.clone();
    let found = match (kept, snapshot_valid_instants) {
        (Some(kept), Some(valid_instants)) => {
            lookup_kept(table, storage, record_keys, as_of, valid_instants, kept).await?
        }
        _ => {
            lookup_as_of(
                table,
                storage,
                record_keys,
                Some(as_of),
                snapshot_valid_instants,
            )
            .await?
        }
    };
    Ok(found.map(|found| {
        found
            .into_values()
            .map(|location| (location.partition_path, location.file_id))
            .collect()
    }))
}

/// The `record_index` partition's latest slices, with the listed size of each
/// file.
type ListedSlices = (
    Vec<(String, Option<String>, Vec<String>)>,
    HashMap<String, u64>,
);

/// A shard a lookup reads: the predicate on its keys, its file id, base file
/// and log files.
type TouchedShard<'a> = (Arc<KeyPredicate>, &'a str, Option<&'a String>, &'a [String]);

/// Whether the index, as `slices` list it, describes the snapshot whose
/// latest commit is `as_of`. An empty partition answers every key with
/// "absent", and a base file compacted after the snapshot may hold later
/// commits' changes, which no instant filter can take back out.
fn index_describes(slices: &[(String, Option<String>, Vec<String>)], as_of: &str) -> bool {
    let compacted_after = |base: &str| {
        base.rsplit('/')
            .next()
            .and_then(|name| name.parse::<BaseFile>().ok())
            .is_none_or(|base| base.commit_timestamp.as_str() > as_of)
    };
    !slices.is_empty()
        && !slices
            .iter()
            .any(|(_, base, _)| base.as_deref().is_some_and(compacted_after))
}

/// The slices of `slices` that hold `record_keys`, each with the predicate on
/// the keys it holds.
fn route_keys<'a>(
    slices: &'a [(String, Option<String>, Vec<String>)],
    record_keys: &[&str],
) -> Result<Vec<TouchedShard<'a>>> {
    let num_groups = shard_count_from_slices(
        slices,
        RECORD_INDEX_FILE_ID_PREFIX,
        DEFAULT_RLI_NUM_FILE_GROUPS,
    )?;
    let mut keys_of_shard = vec![Vec::new(); num_groups.max(1)];
    for key in record_keys {
        keys_of_shard[map_record_key_to_file_group_index(key, num_groups)].push((*key).to_string());
    }
    let mut keys_by_shard: HashMap<String, Vec<String>> = keys_of_shard
        .into_iter()
        .enumerate()
        .filter(|(_, keys)| !keys.is_empty())
        .map(|(shard, keys)| (record_index_file_id(shard), keys))
        .collect();
    let touched = slices
        .iter()
        .filter_map(|(file_id, base, logs)| {
            keys_by_shard.remove(file_id).map(|keys| {
                (
                    Arc::new(KeyPredicate::Keys(keys)),
                    file_id.as_str(),
                    base.as_ref(),
                    logs.as_slice(),
                )
            })
        })
        .collect();
    // Shard numbers are contiguous, but a listed id spelled other than
    // `record-index-NNNN-0` would still leave its keys unread, and an absent
    // key turns an upsert into a duplicate insert.
    if let Some(missing) = keys_by_shard.keys().next() {
        return Err(CoreError::MetadataTable(format!(
            "record keys route to record index file group {missing}, which is not in the record_index partition ({num_groups} file groups listed)"
        )));
    }
    Ok(touched)
}

/// The size below which a shard's base is read whole: a Spark-compacted shard
/// can be large, so only below the threshold the base file reader uses for a
/// keyed read.
fn whole_read_below(table: &Table) -> Result<u64> {
    Ok(hfile_whole_read_max_size(&table.hudi_configs)?.min(HFILE_WHOLE_READ_WITH_KEYS_MAX_SIZE))
}

/// How one shard's base and log files are read.
struct ShardFiles {
    storage: Arc<Storage>,
    hudi_configs: Arc<crate::config::HudiConfigs>,
    base: Option<String>,
    base_size: Option<u64>,
    whole_below: u64,
    logs: Vec<String>,
    /// The log blocks a lookup admits; `None` when no shard it reads has logs.
    range: Option<Arc<InstantRange>>,
    log_reads: Arc<tokio::sync::Semaphore>,
    concurrency: usize,
}

impl ShardFiles {
    /// The locations the shard gives the keys of `predicate`, with its base
    /// reader and its log records: only the keys' records, or every record
    /// when `every_log_record`. The logs are fetched while the base is read,
    /// and folded in after it, in order.
    async fn read(
        self,
        predicate: &KeyPredicate,
        every_log_record: bool,
    ) -> Result<(Located, Option<HFileReader>, Vec<HFileRecordGroup>)> {
        let matcher = predicate.matcher();
        let Self {
            storage,
            hudi_configs,
            base,
            base_size,
            whole_below,
            logs,
            range,
            log_reads,
            concurrency,
        } = self;
        let scan_logs = async {
            let (false, Some(range)) = (logs.is_empty(), range.as_deref()) else {
                return Ok(Vec::new());
            };
            LogFileScanner::new(hudi_configs, storage.clone())
                .with_key_predicate((!every_log_record).then(|| predicate.clone()))
                .with_read_concurrency(concurrency)
                .with_read_permits(log_reads)
                .scan_hfile_records(logs, range)
                .await
        };
        let read_base = async {
            let Some(base) = &base else {
                return Ok((Located::default(), None));
            };
            let reader = HFileReader::open_sized(storage.as_ref(), base, whole_below, base_size)
                .await
                .map_err(|e| {
                    CoreError::HFile(format!("failed to open record_index base: {e:?}"))
                })?;
            let merged = fold_base(&reader, predicate, &matcher).await?;
            Ok::<_, CoreError>((merged, Some(reader)))
        };
        let ((mut merged, reader), log_groups) = futures::try_join!(read_base, scan_logs)?;
        fold_logs(&mut merged, &log_groups, &matcher)?;
        Ok((merged, reader, log_groups))
    }
}

/// Locations of `record_keys`, read from only the index shards and HFile
/// blocks that can hold them; with `as_of`, as of the snapshot whose latest
/// commit that is, and `None` when the index cannot describe it.
///
/// Keys are hashed to their `record_index` file group the way the writer
/// placed them, so a lookup opens the touched shards rather than the whole
/// partition, and inside a shard the HFile block index narrows the read to the
/// blocks the keys fall in. Values are Avro-decoded only for the requested keys.
///
/// `snapshot_valid_instants`, the set [`Table::valid_instant_timestamps`] built
/// for this handle's snapshot, saves reading the timelines again to fence log
/// blocks; without it the set comes from the timelines in storage now.
async fn lookup_as_of(
    table: &Table,
    storage: Arc<Storage>,
    record_keys: &[&str],
    as_of: Option<&str>,
    snapshot_valid_instants: Option<&HashSet<String>>,
) -> Result<Option<Located>> {
    let partition = MetadataPartitionType::RecordIndex.partition_name();
    // Slice-resolved: only each file group's LIVE slice (multi-base aware
    // after a Spark MDT compaction), logs in version order. One listing serves
    // both the shard modulus and the routing, so the two cannot disagree.
    let (slices, file_sizes) = match as_of {
        Some(_) => mdt_partition_latest_slices_with_sizes(storage.as_ref(), partition).await?,
        // A lookup of the latest state takes the listing a write in progress
        // keeps, and lists when there is none.
        None => mdt_partition_latest_slices_for_write(table, partition).await?,
    };
    if as_of.is_some_and(|as_of| !index_describes(&slices, as_of)) {
        return Ok(None);
    }
    let touched = route_keys(&slices, record_keys)?;

    // Only trust log blocks whose instant completed on the data timeline
    // (Java getValidInstantTimestamps): orphan MDT commits are skipped.
    let range = if touched.iter().any(|(_, _, _, logs)| !logs.is_empty()) {
        let valid = log_block_instants(table, as_of, snapshot_valid_instants).await?;
        Some(InstantRange::exact_match(valid, "UTC"))
    } else {
        None
    };
    let whole_below = whole_read_below(table)?;

    // Shards hold disjoint keys, so each is folded on its own and the maps
    // are combined afterwards.
    let concurrency = record_index_lookup_concurrency(&table.hudi_configs)?;
    // The same ceiling holds for the log files of all shards together, which
    // are read whole.
    let log_reads = Arc::new(tokio::sync::Semaphore::new(concurrency.max(1)));
    let range = range.map(Arc::new);
    let per_shard = bounded_in_order(&touched, concurrency, |(predicate, _, base, logs)| {
        let files = ShardFiles {
            storage: storage.clone(),
            hudi_configs: table.hudi_configs.clone(),
            base: base.cloned(),
            base_size: base.and_then(|base| file_sizes.get(base).copied()),
            whole_below,
            logs: logs.to_vec(),
            range: range.clone(),
            log_reads: log_reads.clone(),
            concurrency,
        };
        let predicate = predicate.clone();
        // Spawned so shards decode in parallel: `bounded_in_order` joins in one
        // task, which would run every shard's decoding, inflate included, on
        // one thread.
        spawn_aborting(async move { Ok(files.read(&predicate, false).await?.0) })
    })
    .await?;
    let mut found = Located::with_capacity_and_hasher(
        per_shard.iter().map(HashMap::len).sum(),
        Default::default(),
    );
    for shard in per_shard {
        found.extend(shard);
    }
    Ok(Some(found))
}

/// The most the shards a [`RecordIndexReads`] keeps may hold, in estimated
/// bytes, counting the shards being read to be kept.
const MAX_KEPT_SHARD_BYTES: usize = 64 << 20;

/// What the records of a log file take in memory once decoded, per byte of the
/// file, estimated: its HFile blocks are compressed.
const DECODED_BYTES_PER_LOG_BYTE: u64 = 4;

/// What the record index lookups of one metadata table snapshot have read, for
/// the snapshot's later lookups: the partition's latest slices, and each shard
/// read whole, while the shards fit in [`MAX_KEPT_SHARD_BYTES`].
///
/// Everything here is fenced by the snapshot: slices by its metadata timeline,
/// log blocks by its valid instants. So it serves only lookups of that
/// snapshot, and goes with it.
#[derive(Debug, Default)]
pub(crate) struct RecordIndexReads {
    /// The slices, or `None` when the partition holds a base file the
    /// snapshot's metadata timeline does not admit; lookups then list and
    /// fence it as one that keeps nothing does.
    listed: tokio::sync::OnceCell<Option<Arc<ListedSlices>>>,
    shards: std::sync::Mutex<KeptShards>,
    /// Set by a failed lookup: the snapshot's later lookups list and fence
    /// the partition as one that keeps nothing does, rather than read through
    /// what was kept.
    failed: std::sync::atomic::AtomicBool,
}

#[derive(Default)]
struct KeptShards {
    by_file_id: HashMap<String, Arc<KeptShard>>,
    /// Shards read whole that did not fit, which later lookups read by key.
    not_kept: HashSet<String>,
    /// What the kept shards hold.
    bytes: usize,
    /// What the shards being read whole are estimated to hold.
    reserved: usize,
}

impl std::fmt::Debug for KeptShards {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeptShards")
            .field("kept", &self.by_file_id.keys().collect::<Vec<_>>())
            .field("not_kept", &self.not_kept)
            .field("bytes", &self.bytes)
            .field("reserved", &self.reserved)
            .finish()
    }
}

/// One shard read whole: its base file's reader, and every record of its log
/// blocks of the snapshot's instants, in block order.
struct KeptShard {
    base: Option<HFileReader>,
    logs: Vec<HFileRecordGroup>,
}

impl KeptShard {
    fn bytes(&self) -> usize {
        let logs: usize = self
            .logs
            .iter()
            .flat_map(|group| &group.records)
            .map(|record| {
                std::mem::size_of::<HFileRecord>() + record.key.len() + record.value.len()
            })
            .sum();
        self.base.as_ref().map_or(0, HFileReader::resident_bytes) + logs
    }
}

/// What one shard's lookup reads from.
#[derive(Clone)]
enum ShardSource {
    /// A shard an earlier lookup kept.
    Kept(Arc<KeptShard>),
    /// Read whole, to be kept, with the bytes reserved for it.
    ReadWhole(usize),
    /// Read by key, as a lookup that keeps nothing does.
    ReadByKey,
}

/// A snapshot's metadata table and what its earlier lookups read.
#[derive(Clone, Copy)]
pub(crate) struct KeptReads<'a> {
    pub metadata_table: &'a Table,
    pub reads: &'a RecordIndexReads,
}

impl RecordIndexReads {
    fn kept_shards(&self) -> std::sync::MutexGuard<'_, KeptShards> {
        self.shards
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Where the lookup of the shard `file_id` reads from. A shard is read
    /// whole only when it can be read whole at all (`estimated_bytes`) and
    /// fits beside what is kept and being read whole; its estimate is then
    /// reserved until [`Self::release`].
    fn source_of(&self, file_id: &str, estimated_bytes: Option<usize>) -> ShardSource {
        let mut kept = self.kept_shards();
        if let Some(shard) = kept.by_file_id.get(file_id) {
            return ShardSource::Kept(shard.clone());
        }
        match estimated_bytes {
            Some(bytes)
                if !kept.not_kept.contains(file_id)
                    && kept.bytes + kept.reserved + bytes <= MAX_KEPT_SHARD_BYTES =>
            {
                kept.reserved += bytes;
                ShardSource::ReadWhole(bytes)
            }
            _ => ShardSource::ReadByKey,
        }
    }

    fn release(&self, reserved: usize) {
        let mut kept = self.kept_shards();
        kept.reserved = kept.reserved.saturating_sub(reserved);
    }

    /// What the shards being read whole are estimated to hold.
    #[cfg(test)]
    pub(crate) fn reserved_bytes(&self) -> usize {
        self.kept_shards().reserved
    }

    /// Keep `shard`, unless it does not fit; then the shard is read by key from
    /// here on.
    fn keep(&self, file_id: &str, shard: KeptShard) {
        let bytes = shard.bytes();
        let mut kept = self.kept_shards();
        if kept.by_file_id.contains_key(file_id) {
            return;
        }
        if kept.bytes + bytes > MAX_KEPT_SHARD_BYTES {
            kept.not_kept.insert(file_id.to_string());
            return;
        }
        kept.bytes += bytes;
        kept.by_file_id.insert(file_id.to_string(), Arc::new(shard));
    }
}

/// The bytes [`RecordIndexReads::source_of`] reserved for the shards one
/// lookup reads whole, released when dropped, so a lookup dropped before it
/// ends releases them too.
struct Reservation<'a> {
    reads: &'a RecordIndexReads,
    bytes: usize,
}

impl<'a> Reservation<'a> {
    fn of(reads: &'a RecordIndexReads, sources: &[ShardSource]) -> Self {
        let bytes = sources
            .iter()
            .map(|source| match source {
                ShardSource::ReadWhole(bytes) => *bytes,
                _ => 0,
            })
            .sum();
        Self { reads, bytes }
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.reads.release(self.bytes);
    }
}

/// [`lookup_as_of`] for the snapshot `kept` belongs to, through what its
/// earlier lookups read. The partition is listed once, its bases fenced by
/// the snapshot's metadata timeline, and each touched shard is read whole
/// once, while it fits, and kept. A partition with a base that timeline does
/// not admit is not kept. After a lookup that fails, the snapshot's later
/// ones read as one that keeps nothing does.
async fn lookup_kept(
    table: &Table,
    storage: Arc<Storage>,
    record_keys: &[&str],
    as_of: &str,
    valid_instants: &HashSet<String>,
    kept: KeptReads<'_>,
) -> Result<Option<Located>> {
    use std::sync::atomic::Ordering;
    if kept.reads.failed.load(Ordering::Relaxed) {
        return lookup_as_of(
            table,
            storage,
            record_keys,
            Some(as_of),
            Some(valid_instants),
        )
        .await;
    }
    let found =
        lookup_kept_unguarded(table, storage, record_keys, as_of, valid_instants, kept).await;
    if found.is_err() {
        kept.reads.failed.store(true, Ordering::Relaxed);
    }
    found
}

async fn lookup_kept_unguarded(
    table: &Table,
    storage: Arc<Storage>,
    record_keys: &[&str],
    as_of: &str,
    valid_instants: &HashSet<String>,
    kept: KeptReads<'_>,
) -> Result<Option<Located>> {
    let partition = MetadataPartitionType::RecordIndex.partition_name();
    let listed = kept
        .reads
        .listed
        .get_or_try_init(|| async {
            Ok::<_, CoreError>(
                mdt_partition_latest_slices_as_of(
                    storage.as_ref(),
                    partition,
                    &kept.metadata_table.timeline,
                )
                .await?
                .map(Arc::new),
            )
        })
        .await?
        .clone();
    let Some(listed) = listed else {
        return lookup_as_of(
            table,
            storage,
            record_keys,
            Some(as_of),
            Some(valid_instants),
        )
        .await;
    };
    let (slices, file_sizes) = listed.as_ref();
    if !index_describes(slices, as_of) {
        return Ok(None);
    }
    let touched = route_keys(slices, record_keys)?;
    let whole_below = whole_read_below(table)?;
    // A shard is read whole only when its base is, so a kept base never
    // fetches.
    let sources: Vec<ShardSource> = touched
        .iter()
        .map(|(_, file_id, base, logs)| {
            let base_size = base.map(|base| file_sizes.get(base).copied());
            let estimated_bytes = match base_size {
                Some(None) => None,
                Some(Some(size)) if size >= whole_below => None,
                _ => {
                    let log_bytes: u64 = logs
                        .iter()
                        .map(|log| file_sizes.get(log).copied().unwrap_or(0))
                        .sum();
                    usize::try_from(
                        base_size.flatten().unwrap_or(0)
                            + log_bytes.saturating_mul(DECODED_BYTES_PER_LOG_BYTE),
                    )
                    .ok()
                }
            };
            kept.reads.source_of(file_id, estimated_bytes)
        })
        .collect();
    let reservation = Reservation::of(kept.reads, &sources);

    // Only trust log blocks whose instant completed on the data timeline
    // (Java getValidInstantTimestamps): orphan MDT commits are skipped.
    let range = if touched
        .iter()
        .zip(&sources)
        .any(|((_, _, _, logs), source)| {
            !logs.is_empty() && !matches!(source, ShardSource::Kept(_))
        }) {
        let valid = log_block_instants(table, Some(as_of), Some(valid_instants)).await?;
        Some(Arc::new(InstantRange::exact_match(valid, "UTC")))
    } else {
        None
    };
    let concurrency = record_index_lookup_concurrency(&table.hudi_configs)?;
    let log_reads = Arc::new(tokio::sync::Semaphore::new(concurrency.max(1)));
    let shards: Vec<_> = touched.into_iter().zip(sources).collect();
    let per_shard = bounded_in_order(
        &shards,
        concurrency,
        |((predicate, id, base, logs), source)| {
            let files = ShardFiles {
                storage: storage.clone(),
                hudi_configs: table.hudi_configs.clone(),
                base: base.cloned(),
                base_size: base.and_then(|base| file_sizes.get(base).copied()),
                whole_below,
                logs: logs.to_vec(),
                range: range.clone(),
                log_reads: log_reads.clone(),
                concurrency,
            };
            let (predicate, id, source) = (predicate.clone(), id.to_string(), source.clone());
            spawn_aborting(async move {
                let shard = match source {
                    ShardSource::Kept(shard) => shard,
                    ShardSource::ReadByKey => {
                        return Ok((files.read(&predicate, false).await?.0, None));
                    }
                    ShardSource::ReadWhole(_) => {
                        let (merged, base, logs) = files.read(&predicate, true).await?;
                        return Ok((merged, Some((id, KeptShard { base, logs }))));
                    }
                };
                let matcher = predicate.matcher();
                let mut merged = match &shard.base {
                    Some(reader) => fold_base(reader, &predicate, &matcher).await?,
                    None => Located::default(),
                };
                fold_logs(&mut merged, &shard.logs, &matcher)?;
                Ok::<_, CoreError>((merged, None))
            })
        },
    )
    .await;
    drop(reservation);
    let per_shard = per_shard?;
    let mut found = Located::with_capacity_and_hasher(
        per_shard.iter().map(|(merged, _)| merged.len()).sum(),
        Default::default(),
    );
    for (merged, shard) in per_shard {
        if let Some((id, shard)) = shard {
            kept.reads.keep(&id, shard);
        }
        found.extend(merged);
    }
    Ok(Some(found))
}

/// The locations `reader` gives the keys of `predicate`.
async fn fold_base(
    reader: &HFileReader,
    predicate: &KeyPredicate,
    matcher: &KeyMatcher<'_>,
) -> Result<Located> {
    let mut merged = Located::default();
    let blocks = reader.blocks_for_predicate(predicate);
    // A scattered batch can select most blocks of a large shard, so they are
    // fetched a window at a time. A resident file is under the keyed
    // whole-read bound and needs no windows.
    let windows = match reader.window_budget() {
        Some(budget) => HFileReader::plan_windows(&blocks, budget),
        None => vec![blocks],
    };
    let schema = reader
        .get_avro_schema()
        .map_err(|e| CoreError::HFile(format!("failed to read record_index schema: {e:?}")))?;
    for window in windows {
        let records = reader
            .read_admitted_records_batched(&window, |key| matcher.admits(key))
            .await
            .map_err(|e| CoreError::HFile(format!("failed to read record_index base: {e:?}")))?;
        apply_hfile_records(&mut merged, &records, schema, matcher)?;
    }
    Ok(merged)
}

/// Fold `log_groups` into `merged`, in order.
fn fold_logs(
    merged: &mut Located,
    log_groups: &[HFileRecordGroup],
    matcher: &KeyMatcher<'_>,
) -> Result<()> {
    for HFileRecordGroup { schema, records } in log_groups {
        apply_hfile_records(merged, records, schema.as_deref(), matcher)?;
    }
    Ok(())
}

/// The most shards a lookup reads at once when no concurrency is configured.
/// Each shard in flight holds its own ranged read window, so the core count
/// alone is not a safe bound on a large host.
const SHARD_LOOKUP_DEFAULT_MAX_CONCURRENCY: usize = 16;

/// How many shards a record index lookup reads at once, and how many log
/// files at once across them: `hoodie.read.file.slice.read.concurrency` when
/// set, otherwise one per core up to [`SHARD_LOOKUP_DEFAULT_MAX_CONCURRENCY`].
/// Each shard decodes on its own task, so the config's default of a few slices
/// per engine partition would leave the other cores idle. A configured value
/// that does not parse, or is 0, is an error rather than a silent default; one
/// above what a semaphore can hold is clamped to it.
pub(crate) fn record_index_lookup_concurrency(
    hudi_configs: &crate::config::HudiConfigs,
) -> Result<usize> {
    match hudi_configs.get(HudiReadConfig::FileSliceReadConcurrency) {
        Ok(value) => Ok(usize::from(value).min(tokio::sync::Semaphore::MAX_PERMITS)),
        Err(crate::config::error::ConfigError::NotFound(_)) => {
            Ok(available_cores().min(SHARD_LOOKUP_DEFAULT_MAX_CONCURRENCY))
        }
        Err(e) => Err(e.into()),
    }
}

/// The instants whose record index log blocks a lookup reads.
async fn log_block_instants(
    table: &Table,
    as_of: Option<&str>,
    snapshot_valid_instants: Option<&HashSet<String>>,
) -> Result<HashSet<String>> {
    // The snapshot holds the commits that had completed by `as_of` when the
    // table was opened; one pending then may have completed since.
    let admitted = |instant: &String| {
        as_of.is_none_or(|as_of| {
            instant.as_str() <= as_of && !table.timeline.pending_instants.contains(instant)
        })
    };
    Ok(match snapshot_valid_instants {
        // The snapshot already leaves out what was pending at open, and past
        // `as_of` it holds only non-commit actions, which write no record index
        // entries, so `admitted` changes no result here; it stays as a guard.
        Some(valid) => valid.iter().filter(|i| admitted(i)).cloned().collect(),
        None => {
            let mut valid = match as_of {
                Some(_) => table.valid_metadata_instants().await?,
                // As for the listing: a write in progress holds the set.
                None => table.valid_metadata_instants_for_write().await?,
            };
            valid.retain(admitted);
            valid
        }
    })
}

/// Fold `records` into `merged`, later records overriding earlier ones and a
/// tombstone removing the key.
///
/// Data records reach here already narrowed to admitted, UTF-8 keys by both
/// callers. Delete blocks arrive whole, since a delete block names every key its
/// commit removed, so `matcher` still drops those tombstones; the UTF-8 check is
/// only a guard.
fn apply_hfile_records(
    merged: &mut Located,
    records: &[HFileRecord],
    schema: Option<&AvroSchema>,
    matcher: &KeyMatcher<'_>,
) -> Result<()> {
    let decoder = RecordIndexDecoder::new(schema)?;
    for record in records {
        let Some(key) = record.key_as_str().filter(|key| matcher.admits(key)) else {
            continue;
        };
        match decoder.decode_location(record.value())? {
            Some(entry) => {
                merged.insert(
                    key.to_string(),
                    LoadedLocation {
                        file_id: entry.file_id,
                        partition_path: entry.partition_path,
                        instant_time_millis: entry.instant_time_millis,
                    },
                );
            }
            None => {
                merged.remove(key);
            }
        }
    }
    Ok(())
}

/// Whether the table's record index is available for use.
///
/// Only `hoodie.table.metadata.partitions` can answer this: it is written after
/// the partition is actually bootstrapped, so it means "initialized", not
/// "wanted". Java gates on the same property (`isMetadataPartitionAvailable`)
/// and falls back to a global simple index otherwise. Honoring the write-side
/// wish `hoodie.metadata.record.index.enable` here would select an index that
/// was never built: every lookup would miss, so upserts would duplicate rows
/// and deletes would silently do nothing. That key still enables the partition
/// at table-create time, where it is bootstrapped for real.
pub fn is_record_index_enabled(table: &Table) -> bool {
    use crate::config::table::HudiTableConfig::MetadataTablePartitions;
    let from_partitions: Vec<String> = table
        .hudi_configs
        .get_or_default(MetadataTablePartitions)
        .into();
    from_partitions.iter().any(|p| p == "record_index")
}

/// Whether the record index is both advertised and actually populated.
///
/// Java requires BOTH (`isMetadataPartitionAvailable` AND a non-zero file
/// group count) before tagging through the RLI, falling back to a global index
/// otherwise "so that tagLocation is still accurate and there are no
/// duplicates". A partition that advertises the index but has no file groups
/// would answer every lookup with "not found", turning updates into duplicate
/// inserts and deletes into no-ops.
pub(crate) async fn record_index_has_file_groups(table: &Table) -> bool {
    if !is_record_index_enabled(table) {
        return false;
    }
    mdt_partition_latest_slices_for_write(
        table,
        MetadataPartitionType::RecordIndex.partition_name(),
    )
    .await
    .map(|(slices, _)| !slices.is_empty())
    .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hfile::HFileReader;
    use crate::metadata::table::encode::decode_record_index_entry;

    fn is_read_whole(source: ShardSource, reserved: usize) -> bool {
        matches!(source, ShardSource::ReadWhole(bytes) if bytes == reserved)
    }

    /// A shard is read whole only while its estimate fits beside the shards
    /// kept and those other reads are reading whole, and only when it has an
    /// estimate at all; releasing a reservation frees its room.
    #[test]
    fn test_record_index_reads_reserve_what_shards_read_whole_hold() {
        let reads = RecordIndexReads::default();
        let half = MAX_KEPT_SHARD_BYTES / 2;
        assert!(is_read_whole(reads.source_of("a", Some(half)), half));
        assert!(matches!(
            reads.source_of("b", Some(half + 1)),
            ShardSource::ReadByKey
        ));
        assert!(matches!(reads.source_of("b", None), ShardSource::ReadByKey));
        assert!(is_read_whole(reads.source_of("b", Some(half)), half));
        assert!(matches!(
            reads.source_of("c", Some(1)),
            ShardSource::ReadByKey
        ));
        reads.release(2 * half);
        assert!(is_read_whole(
            reads.source_of("c", Some(MAX_KEPT_SHARD_BYTES)),
            MAX_KEPT_SHARD_BYTES
        ));
    }

    /// A lookup's reservation is released when it is dropped.
    #[test]
    fn test_record_index_reads_reservation_is_released_on_drop() {
        let reads = RecordIndexReads::default();
        let sources = [
            reads.source_of("a", Some(10)),
            reads.source_of("b", None),
            reads.source_of("c", Some(20)),
        ];
        let reservation = Reservation::of(&reads, &sources);
        assert_eq!(reads.reserved_bytes(), 30);
        drop(reservation);
        assert_eq!(reads.reserved_bytes(), 0);
    }

    /// A shard read whole that does not fit is not kept, and is read by key
    /// from then on; one that fits is served from what was kept.
    #[test]
    fn test_record_index_reads_keep_only_what_fits() {
        let reads = RecordIndexReads::default();
        let shard = |value_len: usize| KeptShard {
            base: None,
            logs: vec![HFileRecordGroup {
                schema: None,
                records: vec![HFileRecord::new(b"k".to_vec(), vec![0; value_len])],
            }],
        };
        reads.keep("big", shard(MAX_KEPT_SHARD_BYTES));
        reads.keep("small", shard(10));
        assert!(matches!(
            reads.source_of("big", Some(1)),
            ShardSource::ReadByKey
        ));
        assert!(matches!(
            reads.source_of("small", Some(1)),
            ShardSource::Kept(_)
        ));
    }

    /// A missing shard also shrinks the modulus, so the keys it misroutes are
    /// mostly ones that live in intact shards, not ones in the missing shard.
    #[tokio::test]
    async fn test_lookup_errors_when_a_shard_is_missing() {
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["d"])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();
        // `d` lives in shard 0 of 10, and mod 9 it would route to shard 1,
        // which is intact.
        assert_eq!(map_record_key_to_file_group_index("d", 10), 0);
        assert_eq!(map_record_key_to_file_group_index("d", 9), 1);
        let storage = table.file_system_view.storage.clone();
        let found = lookup_record_index(&table, storage, &["d"]).await.unwrap();
        assert!(found.contains_key("d"));

        let rli = dir.path().join(".hoodie/metadata/record_index");
        for entry in std::fs::read_dir(&rli).unwrap() {
            let path = entry.unwrap().path();
            if path.to_string_lossy().contains("record-index-0005-") {
                std::fs::remove_file(path).unwrap();
            }
        }
        let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let storage = table.file_system_view.storage.clone();
        let err = lookup_record_index(&table, storage, &["d"])
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("missing shards [5]"), "{err}");
    }

    /// On a multi-threaded runtime each shard is looked up on its own task:
    /// keys from every shard come back, over several fan-out rounds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_lookup_finds_keys_of_every_shard_on_spawned_tasks() {
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let keys: Vec<String> = (0..200).map(|i| format!("key-{i}")).collect();
        let shards: HashSet<usize> = keys
            .iter()
            .map(|k| map_record_key_to_file_group_index(k, DEFAULT_RLI_NUM_FILE_GROUPS))
            .collect();
        assert_eq!(shards.len(), DEFAULT_RLI_NUM_FILE_GROUPS);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys.clone())),
                Arc::new(Int64Array::from_iter_values(0..keys.len() as i64)),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();

        let table = Table::new_with_options(
            dir.path().to_str().unwrap(),
            [("hoodie.read.file.slice.read.concurrency", "3")],
        )
        .await
        .unwrap();
        let storage = table.file_system_view.storage.clone();
        let requested: Vec<&str> = keys.iter().map(String::as_str).collect();
        let found = lookup_record_index(&table, storage, &requested)
            .await
            .unwrap();
        assert_eq!(found.len(), keys.len());
        assert!(keys.iter().all(|k| found.contains_key(k)));
    }

    /// The largest accepted read concurrency still looks keys up.
    #[tokio::test]
    async fn test_lookup_with_maximum_read_concurrency() {
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["d"])),
                Arc::new(Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();

        let max = usize::MAX.to_string();
        let table = Table::new_with_options(
            dir.path().to_str().unwrap(),
            [("hoodie.read.file.slice.read.concurrency", max.as_str())],
        )
        .await
        .unwrap();
        let storage = table.file_system_view.storage.clone();
        let found = lookup_record_index(&table, storage, &["d"]).await.unwrap();
        assert!(found.contains_key("d"));
    }

    /// A lookup reads its shards' log files under one bound: with a concurrency
    /// of 2 and several logs in every shard, two shards each reading two logs
    /// would have four in flight, and at most two are.
    #[tokio::test]
    async fn test_lookup_reads_at_most_its_concurrency_of_log_files_at_once() {
        use crate::storage::recording::{RequestKind, record_storage_requests};
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        // Each commit inserts keys into every shard, adding a log to each.
        let mut keys = Vec::new();
        for commit in 0..3 {
            let inserted: Vec<String> = (0..200).map(|i| format!("key-{commit}-{i}")).collect();
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(inserted.clone())),
                    Arc::new(Int64Array::from_iter_values(0..inserted.len() as i64)),
                ],
            )
            .unwrap();
            table.append([batch]).await.unwrap();
            keys.extend(inserted);
        }

        let recording = record_storage_requests(std::time::Duration::from_millis(20), false);
        let table = Table::new_with_options(
            dir.path().to_str().unwrap(),
            [(HudiReadConfig::FileSliceReadConcurrency.as_ref(), "2")],
        )
        .await
        .unwrap();
        let storage = table.file_system_view.storage.clone();
        let requested: Vec<&str> = keys.iter().map(String::as_str).collect();
        let found = lookup_record_index(&table, storage, &requested)
            .await
            .unwrap();
        assert_eq!(found.len(), keys.len());

        let log_reads: Vec<_> = recording
            .log
            .requests()
            .into_iter()
            .filter(|r| {
                r.kind == RequestKind::Get
                    && r.path.contains("/record_index/")
                    && r.path.contains(".log.")
            })
            .collect();
        let mut shards_with_logs: HashMap<&str, usize> = HashMap::new();
        for read in &log_reads {
            let name = read.path.rsplit('/').next().unwrap();
            let file_id = name.trim_start_matches('.').split('_').next().unwrap();
            *shards_with_logs.entry(file_id).or_default() += 1;
        }
        assert_eq!(shards_with_logs.len(), DEFAULT_RLI_NUM_FILE_GROUPS);
        assert!(
            shards_with_logs.values().all(|logs| *logs >= 2),
            "{shards_with_logs:?}"
        );
        let mut events: Vec<_> = log_reads
            .iter()
            .flat_map(|r| [(r.end, -1), (r.start, 1)])
            .collect();
        events.sort();
        let (mut in_flight, mut most) = (0, 0);
        for (_, change) in events {
            in_flight += change;
            most = most.max(in_flight);
        }
        assert_eq!(most, 2, "{log_reads:#?}");
    }

    #[test]
    fn test_lookup_concurrency_defaults_to_the_capped_core_count() -> Result<()> {
        let configs = |value: Option<&str>| {
            crate::config::HudiConfigs::new(
                value
                    .map(|value| (HudiReadConfig::FileSliceReadConcurrency.as_ref(), value))
                    .into_iter()
                    .collect::<Vec<_>>(),
            )
        };
        for (cores, expected) in [(6, 6), (16, 16), (96, 16)] {
            let _cores = crate::util::concurrency::fix_available_cores(cores);
            assert_eq!(record_index_lookup_concurrency(&configs(None))?, expected);
        }
        assert_eq!(record_index_lookup_concurrency(&configs(Some("3")))?, 3);
        assert_eq!(record_index_lookup_concurrency(&configs(Some("64")))?, 64);
        let absurd = usize::MAX.to_string();
        let clamped = record_index_lookup_concurrency(&configs(Some(&absurd)))?;
        assert_eq!(clamped, tokio::sync::Semaphore::MAX_PERMITS);
        tokio::sync::Semaphore::new(clamped);
        for invalid in ["0", "many"] {
            let err = record_index_lookup_concurrency(&configs(Some(invalid))).unwrap_err();
            assert!(
                err.to_string()
                    .contains(HudiReadConfig::FileSliceReadConcurrency.as_ref()),
                "{invalid}: {err}"
            );
        }
        Ok(())
    }

    /// A write whose record index entries outgrow one data block per shard
    /// leaves log HFiles of several data blocks, and every key is still found
    /// through them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_lookup_finds_keys_in_multi_block_log_hfiles() {
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        // About 2 MiB of cells per shard before compression.
        let keys: Vec<String> = (0..100_000).map(|i| format!("{i:0>120}")).collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys.clone())),
                Arc::new(Int64Array::from_iter_values(0..keys.len() as i64)),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();

        // Block headers stay uncompressed, so each data block shows its magic.
        let rli = dir.path().join(".hoodie/metadata/record_index");
        let mut data_blocks_per_log = Vec::new();
        for entry in std::fs::read_dir(&rli).unwrap() {
            let path = entry.unwrap().path();
            if path.to_string_lossy().contains(".log.") {
                let bytes = std::fs::read(&path).unwrap();
                data_blocks_per_log.push(bytes.windows(8).filter(|w| w == b"DATABLK*").count());
            }
        }
        assert_eq!(data_blocks_per_log.len(), DEFAULT_RLI_NUM_FILE_GROUPS);
        assert!(
            data_blocks_per_log.iter().all(|&blocks| blocks > 1),
            "{data_blocks_per_log:?}"
        );

        let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let storage = table.file_system_view.storage.clone();
        let requested: Vec<&str> = keys.iter().step_by(997).map(String::as_str).collect();
        let found = lookup_record_index(&table, storage, &requested)
            .await
            .unwrap();
        assert_eq!(found.len(), requested.len());
        assert!(requested.iter().all(|k| found.contains_key(*k)));
    }

    /// An error raised inside a shard's task fails the lookup.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_lookup_returns_a_shard_task_error() {
        let dir = tempfile::tempdir().unwrap();
        let table = table_with_record_index_base(dir.path(), b"not an hfile", &[]).await;
        let storage = table.file_system_view.storage.clone();
        let err = lookup_record_index(&table, storage, &["key-a"])
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("failed to open record_index base"), "{err}");
    }

    /// A table whose record index is one shard, file group 0, with `base` as
    /// its compacted base file, opened with `options`.
    async fn table_with_record_index_base(
        dir: &std::path::Path,
        base: &[u8],
        options: &[(&str, &str)],
    ) -> Table {
        Table::create(dir.to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let mdt = dir.join(".hoodie/metadata");
        let rli = mdt.join("record_index");
        for entry in std::fs::read_dir(&rli).unwrap() {
            let p = entry.unwrap().path();
            let name = p.file_name().unwrap().to_string_lossy().to_string();
            if name.starts_with("record-index-") && !name.starts_with("record-index-0000-") {
                std::fs::remove_file(&p).unwrap();
            }
        }
        let compaction_instant = crate::write::append::generate_instant_time().await;
        std::fs::write(
            rli.join(format!(
                "record-index-0000-0_0-0-0_{compaction_instant}.hfile"
            )),
            base,
        )
        .unwrap();
        let timeline = mdt.join(".hoodie/timeline");
        let latest = std::fs::read_dir(&timeline)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.to_string_lossy().ends_with(".deltacommit"))
            .max()
            .unwrap();
        std::fs::copy(
            latest,
            timeline.join(format!("{compaction_instant}_{compaction_instant}.commit")),
        )
        .unwrap();
        Table::new_with_options(dir.to_str().unwrap(), options.iter().copied())
            .await
            .unwrap()
    }

    /// A key that is not UTF-8 is skipped, as on the log-block path, and the
    /// requested keys around it in the same base block are still found.
    #[tokio::test]
    async fn test_lookup_skips_a_non_utf8_key_in_a_base_block() {
        use crate::hfile::HFileBuilder;
        use crate::metadata::table::encode::{
            RecordIndexEntry, encode_record_index_entry, record_index_metadata_avro_schema_json,
        };
        let entry = |key: &str| {
            encode_record_index_entry(&RecordIndexEntry {
                record_key: key.to_string(),
                partition_path: "p".to_string(),
                file_id: "00000000-0000-0000-0000-000000000001-0".to_string(),
                instant_time_millis: 1_700_000_000_000,
                is_deleted: false,
            })
            .unwrap()
        };
        let mut builder = HFileBuilder::new(1024 * 1024);
        builder.append(b"key-a", &entry("key-a")).unwrap();
        builder.append(b"key-b\xff", &entry("key-b")).unwrap();
        builder.append(b"key-c", &entry("key-c")).unwrap();
        let bytes = builder
            .finish(std::collections::BTreeMap::from([(
                "schema".to_string(),
                record_index_metadata_avro_schema_json()
                    .unwrap()
                    .as_bytes()
                    .to_vec(),
            )]))
            .unwrap();
        assert_eq!(
            HFileReader::new(bytes.clone())
                .unwrap()
                .data_block_entries()
                .len(),
            1
        );

        let dir = tempfile::tempdir().unwrap();
        let table = table_with_record_index_base(dir.path(), &bytes, &[]).await;
        let storage = table.file_system_view.storage.clone();
        let found = lookup_record_index(&table, storage, &["key-a", "key-b", "key-c"])
            .await
            .unwrap();
        let mut keys: Vec<&str> = found.keys().map(String::as_str).collect();
        keys.sort();
        assert_eq!(keys, ["key-a", "key-c"]);
    }

    #[tokio::test]
    async fn test_lookup_reads_selected_blocks_of_multi_block_spark_base() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
            "../test/data/metadata_multi_block_hfile/record-index-0009-0_10-71-248_20260830075534042.hfile",
        );
        let bytes = std::fs::read(&fixture).unwrap();
        let table = table_with_record_index_base(dir.path(), &bytes, &[]).await;
        let storage = table.file_system_view.storage.clone();

        let mut reader = HFileReader::new(bytes.clone()).unwrap();
        let entries = reader.data_block_entries();
        let mut firsts = Vec::new();
        let mut lasts = Vec::new();
        for e in &entries {
            let recs = reader.records_in_block(e, |_| true).unwrap();
            firsts.push(recs.first().unwrap().key_as_str().unwrap().to_string());
            lasts.push(recs.last().unwrap().key_as_str().unwrap().to_string());
        }
        let schema = reader.get_avro_schema().unwrap().cloned();
        let all = reader.collect_records().unwrap();
        let mut expected = HashMap::new();
        for r in &all {
            let k = r.key_as_str().unwrap().to_string();
            let e = decode_record_index_entry(&k, r.value(), schema.as_ref())
                .unwrap()
                .unwrap();
            expected.insert(k, (e.file_id, e.partition_path, e.instant_time_millis));
        }
        // A Spark-compacted shard above the whole-read threshold, so the
        // base is opened in ranges and only the selected blocks are fetched.
        assert!(entries.len() > 1);
        assert!(bytes.len() as u64 > crate::storage::reader::HFILE_WHOLE_READ_WITH_KEYS_MAX_SIZE);
        // Block boundary keys, one at a time (the exact-separator path).
        for k in firsts.iter().chain(lasts.iter()) {
            let n = lookup_record_index(&table, storage.clone(), &[k.as_str()])
                .await
                .unwrap();
            assert_eq!(
                n.get(k).map(|l| (
                    l.file_id.clone(),
                    l.partition_path.clone(),
                    l.instant_time_millis
                )),
                expected.get(k).cloned(),
                "boundary {k}"
            );
        }
        // Every key at once.
        let keys: Vec<&str> = expected.keys().map(String::as_str).collect();
        let n = lookup_record_index(&table, storage.clone(), &keys)
            .await
            .unwrap();
        assert_eq!(n.len(), expected.len());
        for (k, v) in &expected {
            let got = n.get(k).map(|l| {
                (
                    l.file_id.clone(),
                    l.partition_path.clone(),
                    l.instant_time_millis,
                )
            });
            assert_eq!(got.as_ref(), Some(v), "key {k}");
        }
        // Keys just below the first key and between blocks must miss, not error.
        let below = format!("{}\u{0}", &firsts[0][..firsts[0].len() - 1]);
        let n = lookup_record_index(&table, storage.clone(), &["", below.as_str(), "\u{10FFFF}"])
            .await
            .unwrap();
        assert!(n.is_empty());
    }

    /// Lookups against a multi-block base answer exactly what decoding every
    /// record of the base and folding the requested keys answers: for present
    /// and absent keys, every block's first and last key, keys with several
    /// entries (the last wins, a tombstone removes), including entries that
    /// straddle block boundaries. Read in ranges and whole.
    #[tokio::test]
    async fn test_lookup_matches_full_decode_of_multi_block_base() {
        use crate::hfile::{CompressionCodec, HFileBuilder};
        use crate::metadata::table::encode::{
            RecordIndexEntry, encode_record_index_entry, record_index_metadata_avro_schema_json,
        };
        use crate::storage::reader::CONFIG_HFILE_WHOLE_READ_MAX_SIZE_MB;

        let entry = |key: &str, file: usize| {
            encode_record_index_entry(&RecordIndexEntry {
                record_key: key.to_string(),
                partition_path: format!("p{}", file % 3),
                file_id: format!("00000000-0000-0000-0000-{file:012}-0"),
                instant_time_millis: 1_700_000_000_000 + file as i64,
                is_deleted: false,
            })
            .unwrap()
        };
        // Splits a key's entries across blocks, as other writers may.
        let mut builder = HFileBuilder::new(2048)
            .splitting_keys()
            .with_compression(CompressionCodec::Gzip)
            .unwrap();
        for i in 0..600 {
            let key = format!("key-{i:04}");
            builder.append(key.as_bytes(), &entry(&key, i)).unwrap();
            // Every 50th key has a second entry: a moved location, or a
            // tombstone for every 100th.
            if i % 50 == 0 {
                let later = if i % 100 == 0 {
                    Vec::new()
                } else {
                    entry(&key, i + 1000)
                };
                builder.append(key.as_bytes(), &later).unwrap();
            }
            // Two keys with more entries than a block holds, so their entries
            // straddle block boundaries: the last moves `key-0250`, and
            // deletes `key-0350`.
            if i == 250 || i == 350 {
                for copy in 1..=40 {
                    let later = if i == 350 && copy == 40 {
                        Vec::new()
                    } else {
                        entry(&key, i + 1000 * copy)
                    };
                    builder.append(key.as_bytes(), &later).unwrap();
                }
            }
        }
        let bytes = builder
            .finish(std::collections::BTreeMap::from([(
                "schema".to_string(),
                record_index_metadata_avro_schema_json()
                    .unwrap()
                    .as_bytes()
                    .to_vec(),
            )]))
            .unwrap();

        let mut reader = HFileReader::new(bytes.clone()).unwrap();
        let blocks = reader.data_block_entries();
        assert!(blocks.len() > 10);
        let schema = reader.get_avro_schema().unwrap().cloned();
        let all = reader.collect_records().unwrap();
        let mut boundaries = Vec::new();
        for block in &blocks {
            let records = reader.records_in_block(block, |_| true).unwrap();
            for record in [records.first(), records.last()].into_iter().flatten() {
                boundaries.push(record.key_as_str().unwrap().to_string());
            }
        }
        // The many-entry keys end one block and start the next.
        for key in ["key-0250", "key-0350"] {
            assert!(
                boundaries.windows(2).any(|w| w[0] == key && w[1] == key),
                "{key} must straddle a block boundary"
            );
        }
        let absent = [
            "".to_string(),
            "key-0000\u{0}".to_string(),
            "key-9999".to_string(),
        ];
        let mut probes: Vec<Vec<&str>> = boundaries.iter().map(|k| vec![k.as_str()]).collect();
        probes.extend(absent.iter().map(|k| vec![k.as_str()]));
        probes.push(vec![
            "key-0100", "key-0150", "key-0151", "key-0250", "key-0350",
        ]);
        let every: Vec<String> = (0..600).map(|i| format!("key-{i:04}")).collect();
        probes.push(every.iter().chain(&absent).map(String::as_str).collect());

        let as_tuples = |found: Located| {
            found
                .into_iter()
                .map(|(k, l)| (k, (l.file_id, l.partition_path, l.instant_time_millis)))
                .collect::<HashMap<_, _>>()
        };
        for whole_mb in ["0", "50"] {
            let dir = tempfile::tempdir().unwrap();
            let table = table_with_record_index_base(
                dir.path(),
                &bytes,
                &[(CONFIG_HFILE_WHOLE_READ_MAX_SIZE_MB, whole_mb)],
            )
            .await;
            let storage = table.file_system_view.storage.clone();
            for keys in &probes {
                let predicate = KeyPredicate::Keys(keys.iter().map(|k| k.to_string()).collect());
                let mut expected = Located::default();
                apply_hfile_records(&mut expected, &all, schema.as_ref(), &predicate.matcher())
                    .unwrap();
                let found = lookup_record_index(&table, storage.clone(), keys)
                    .await
                    .unwrap();
                assert_eq!(
                    as_tuples(found),
                    as_tuples(expected),
                    "whole_mb={whole_mb} {keys:?}"
                );
            }
            let found = lookup_record_index(
                &table,
                storage.clone(),
                &["key-0050", "key-0100", "key-0250", "key-0350"],
            )
            .await
            .unwrap();
            assert_eq!(found["key-0050"].instant_time_millis, 1_700_000_001_050);
            assert_eq!(found["key-0250"].instant_time_millis, 1_700_000_040_250);
            assert!(!found.contains_key("key-0100"));
            assert!(!found.contains_key("key-0350"));
        }
    }

    /// A key lookup fences log blocks with the valid-instant set the plan built
    /// for the snapshot, and saves the three timeline listings the set read
    /// from the timelines in storage takes. With a rolled-back write, a pending
    /// instant, and a commit pending at open that completes, with its metadata
    /// commit, before the lookup, the two sets admit the same instants. They
    /// differ on a clean pending at open that completes the same way: only the
    /// set from storage admits it, since the lookup's own pending-at-open
    /// filter covers commit actions only.
    /// A small base is opened at its listed size, without a size lookup.
    #[tokio::test]
    async fn test_locate_file_groups_with_snapshot_valid_instants_lists_less() {
        use crate::storage::recording::{RequestKind, record_storage_requests};
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};

        let recording = record_storage_requests(std::time::Duration::from_millis(1), false);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut writer = Table::create(path)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let batch = |ids: &[&str]| {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("value", DataType::Int64, false),
            ]));
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(ids.to_vec())),
                    Arc::new(Int64Array::from(vec![1; ids.len()])),
                ],
            )
            .unwrap()
        };
        let storage = writer.file_system_view.storage.clone();
        let put_timeline_file = |name: String| {
            let storage = storage.clone();
            async move {
                storage
                    .put_file(&format!(".hoodie/timeline/{name}"), Vec::<u8>::new())
                    .await
                    .unwrap();
            }
        };
        writer.append([batch(&["a", "b"])]).await.unwrap();
        // A crashed write, which the next write rolls back.
        let crashed = crate::write::append::generate_instant_time().await;
        put_timeline_file(format!("{crashed}.commit.requested")).await;
        put_timeline_file(format!("{crashed}.inflight")).await;
        let completes_later = crate::write::append::generate_instant_time().await;
        let clean_completes_later = crate::write::append::generate_instant_time().await;
        writer.append([batch(&["c"])]).await.unwrap();
        // Actions in flight when the reader opens, all but one below the latest
        // commit.
        let pending = crate::write::append::generate_instant_time().await;
        for instant in [&pending, &completes_later] {
            put_timeline_file(format!("{instant}.commit.requested")).await;
            put_timeline_file(format!("{instant}.inflight")).await;
        }
        put_timeline_file(format!("{clean_completes_later}.clean.requested")).await;
        put_timeline_file(format!("{clean_completes_later}.clean.inflight")).await;

        // The metadata commits of `completes_later` and `clean_completes_later`
        // land while they are pending; the instants themselves complete after
        // the snapshot set is built and before the lookup reads the timelines.
        let partition = writer
            .get_file_slices(&crate::config::read_options::ReadOptions::new())
            .await
            .unwrap()[0]
            .partition_path
            .clone();
        for instant in [&completes_later, &clean_completes_later] {
            let stats = crate::write::metadata::update_files_partition_entries(
                storage.as_ref(),
                instant,
                &[(
                    partition.clone(),
                    format!("unseen-{instant}_0-0-0_0.parquet"),
                    1,
                    false,
                )],
                crate::write::metadata::metadata_hfile_codec_for(&writer).unwrap(),
            )
            .await
            .unwrap();
            crate::write::metadata::write_metadata_commit(
                storage.as_ref(),
                instant,
                HashMap::from([("files".to_string(), stats)]),
            )
            .await
            .unwrap();
        }
        let handle = Table::new(path).await.unwrap();
        assert_eq!(handle.timeline.listed.rollbacks_and_restores.len(), 1);
        assert!(handle.timeline.listed.pending.contains(&pending));
        let as_of = handle
            .timeline
            .get_latest_commit_timestamp_as_option()
            .unwrap()
            .to_string();
        assert!(completes_later < as_of && clean_completes_later < as_of);
        let mdt = handle.metadata_table_now().await.unwrap();
        let snapshot = handle.valid_instant_timestamps(&mdt).await.unwrap();
        let completion = crate::write::append::generate_instant_time().await;
        put_timeline_file(format!("{completes_later}_{completion}.commit")).await;
        put_timeline_file(format!("{clean_completes_later}_{completion}.clean")).await;
        let from_storage = log_block_instants(&handle, Some(&as_of), None)
            .await
            .unwrap();
        let from_snapshot = log_block_instants(&handle, Some(&as_of), Some(&snapshot))
            .await
            .unwrap();
        // The metadata commits are there for the timelines in storage to admit,
        // so only the pending-at-open filters keep them out.
        let latest = handle.valid_metadata_instants().await.unwrap();
        assert!(latest.contains(&completes_later) && latest.contains(&clean_completes_later));
        // The one difference: the snapshot set leaves out the clean pending at
        // open, and the lookup's filter, over commit actions, does not.
        assert!(from_storage.contains(&clean_completes_later));
        assert!(!from_snapshot.contains(&clean_completes_later));
        let mut from_storage_but_clean = from_storage.clone();
        from_storage_but_clean.remove(&clean_completes_later);
        assert_eq!(from_snapshot, from_storage_but_clean);
        assert!(from_snapshot.contains(&crashed) && from_snapshot.contains(&as_of));
        assert!(!from_snapshot.contains(&pending) && !from_snapshot.contains(&completes_later));

        async fn with_requests<T>(
            recording: &crate::storage::recording::RecordingGuard,
            call: impl std::future::Future<Output = T>,
        ) -> (T, Vec<crate::storage::recording::Request>) {
            let start = std::time::Instant::now();
            let out = call.await;
            let requests = recording
                .log
                .requests()
                .into_iter()
                .filter(|r| r.start >= start)
                .collect();
            (out, requests)
        }
        let lookup = |valid| locate_file_groups(&handle, &["a", "c"], &as_of, valid, None);
        let (from_storage_located, from_storage_requests) =
            with_requests(&recording, lookup(None)).await;
        let (snapshot_located, snapshot_requests) =
            with_requests(&recording, lookup(Some(&snapshot))).await;
        let (from_storage_located, snapshot_located) =
            (from_storage_located.unwrap(), snapshot_located.unwrap());
        assert_eq!(snapshot_located, from_storage_located);
        assert!(snapshot_located.is_some_and(|groups| !groups.is_empty()));
        let lists = |requests: &[crate::storage::recording::Request]| {
            requests
                .iter()
                .filter(|r| r.kind == RequestKind::List)
                .count()
        };
        assert_eq!(
            lists(&from_storage_requests),
            lists(&snapshot_requests) + 3,
            "{from_storage_requests:?}\n{snapshot_requests:?}"
        );
        // Each touched shard's base is a small bootstrap file, read whole in
        // one request.
        let base_gets = snapshot_requests
            .iter()
            .filter(|r| r.kind == RequestKind::Get && r.path.ends_with(".hfile"))
            .count();
        let shards = snapshot_requests
            .iter()
            .filter(|r| r.path.ends_with(".hfile"))
            .map(|r| {
                r.path
                    .rsplit('/')
                    .next()
                    .unwrap()
                    .split('_')
                    .next()
                    .unwrap()
            })
            .collect::<HashSet<_>>()
            .len();
        assert_eq!(base_gets, shards, "{snapshot_requests:?}");
    }
}
