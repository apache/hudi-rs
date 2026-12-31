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
use crate::file_group::log_file::LogFile;
use crate::file_group::log_file::scanner::{HFileRecordGroup, LogFileScanner};
use crate::hfile::{HFileReader, HFileRecord};
use crate::index::{CopyGroup, CopyGrouper, HoodieIndex, HoodieKey, RecordLocation};
use crate::metadata::table::encode::RecordIndexDecoder;
use crate::metadata::table::records::MetadataPartitionType;
use crate::storage::Storage;
use crate::storage::reader::hfile_whole_read_with_keys_max_size;
use crate::table::Table;
use crate::timeline::instant::Instant;
use crate::timeline::selector::InstantRange;
use crate::util::concurrency::{available_cores, bounded_in_order, spawn_aborting};
use crate::write::metadata::{
    CommittedInstants, DEFAULT_RLI_NUM_FILE_GROUPS, RECORD_INDEX_FILE_ID_PREFIX,
    epoch_millis_to_instant_in, map_record_key_to_file_group_index,
    mdt_partition_latest_slices_for_write, mdt_partition_latest_slices_with_instants,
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
/// already built; see [`lookup_as_of`].
pub(crate) async fn locate_file_groups(
    table: &Table,
    record_keys: &[&str],
    as_of: &str,
    snapshot_valid_instants: Option<&HashSet<String>>,
) -> Result<Option<HashSet<(String, String)>>> {
    let storage = table.file_system_view.storage.clone();
    Ok(lookup_as_of(
        table,
        storage,
        record_keys,
        Some(as_of),
        snapshot_valid_instants,
    )
    .await?
    .map(file_groups_of))
}

/// As [`locate_file_groups`] for keys that are known to be in the snapshot:
/// `None` as well when the index does not hold every one of them.
pub(super) async fn locate_file_groups_of_existing(
    table: &Table,
    record_keys: &[&str],
    as_of: &str,
    snapshot_valid_instants: Option<&HashSet<String>>,
) -> Result<Option<HashSet<(String, String)>>> {
    let storage = table.file_system_view.storage.clone();
    let found = lookup_as_of(
        table,
        storage,
        record_keys,
        Some(as_of),
        snapshot_valid_instants,
    )
    .await?;
    Ok(found
        .filter(|found| found.len() == record_keys.len())
        .map(file_groups_of))
}

fn file_groups_of(found: Located) -> HashSet<(String, String)> {
    found
        .into_values()
        .map(|location| (location.partition_path, location.file_id))
        .collect()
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
    // One listing serves both the shard modulus and the routing, so the two
    // cannot disagree.
    let Some((slices, file_sizes)) = index_slices(table, &storage, partition, as_of).await? else {
        return Ok(None);
    };
    let num_groups = shard_count_from_slices(
        &slices,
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
    let touched: Vec<IndexShard> = slices
        .into_iter()
        .filter_map(|(file_id, base, logs)| {
            keys_by_shard
                .remove(&file_id)
                .map(|keys| (Arc::new(KeyPredicate::Keys(keys)), base, logs))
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

    let per_shard = read_index_shards::<Located>(
        table,
        &storage,
        touched,
        &file_sizes,
        as_of,
        snapshot_valid_instants,
        usize::MAX,
    )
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

/// The latest slice of each file group of the index partition `partition`, as
/// `(file id, base file, log files)`, and the listed file sizes. With `as_of`,
/// `None` when the partition has no slices, is still being built, or was
/// compacted or built with a commit that the snapshot whose latest commit is
/// `as_of` cannot see.
///
/// Slice-resolved: only each file group's LIVE slice (multi-base aware after a
/// Spark MDT compaction), logs in version order.
pub(super) async fn index_slices(
    table: &Table,
    storage: &Storage,
    partition: &str,
    as_of: Option<&str>,
) -> Result<Option<(Vec<IndexSlice>, HashMap<String, u64>)>> {
    let Some(as_of) = as_of else {
        // A lookup of the latest state takes the listing a write in progress
        // keeps, and lists when there is none.
        return Ok(Some(
            mdt_partition_latest_slices_for_write(table, partition).await?,
        ));
    };
    // Listed before the partition: a build that is complete here had written
    // all of its files by then.
    let opened = table.get_or_init_metadata_table().await?;
    let Some((slices, file_sizes, instants)) =
        mdt_partition_latest_slices_with_instants(storage, partition).await?
    else {
        return Ok(None);
    };
    // An empty partition answers every key with "absent".
    if slices.is_empty() {
        return Ok(None);
    }
    // A base file may hold changes of commits the snapshot cannot see,
    // which no instant filter can take back out. One compacted after `as_of`
    // may, but often holds nothing new, since a metadata compaction sorts
    // above the commits it folds in, so its instant alone does not decide.
    let compacted_after = |base: &str| {
        base.rsplit('/')
            .next()
            .and_then(|name| name.parse::<BaseFile>().ok())
            .is_none_or(|base| base.commit_time.as_str() > as_of)
    };
    let compacted = slices
        .iter()
        .any(|(_, base, _)| base.as_deref().is_some_and(compacted_after));
    // An index dropped and built again since the table was opened holds the
    // table as it was then, and its instant does not say when that was. What
    // the snapshot cannot see completed after its latest commit began, so a
    // build that finished before that commit began holds none of it.
    let builds: HashSet<String> = slices
        .iter()
        .flat_map(|(_, base, logs)| base.iter().chain(logs))
        .filter_map(|path| build_instant(path, file_sizes.get(path).copied(), &instants))
        .filter(|instant| {
            instants
                .completion_time(instant)
                .is_none_or(|built| built >= as_of)
        })
        .collect();
    let mut reason = match unfilled_build(&slices, &builds, &opened.timeline.completed_commits) {
        Some(build) => Some(format!(
            "The metadata table's {build} has written only the log files that start its file groups"
        )),
        None => table.partition_built_past_snapshot(opened, &builds).await?,
    };
    if reason.is_none() && compacted {
        // Listed after the slices, so it shows every compaction and every
        // commit that can be in the files above.
        let mdt = table.metadata_table_now().await?;
        reason = table.partition_compacted_past_snapshot(&mdt).await?;
    }
    if let Some(reason) = reason {
        log::warn!("{reason}; not using {partition} for this snapshot");
        return Ok(None);
    }
    Ok(Some((slices, file_sizes)))
}

/// One of `builds` that wrote no base file of `slices` and is not among
/// `completed`, the metadata table's instants completed before `slices` were
/// listed.
///
/// A build creates each file group with an empty log file before it starts the
/// commit that fills them, so such a build may not have begun, and the
/// partition would answer every key with "absent". It is not an archived
/// build: archival stops at the latest compaction, which writes a base file in
/// every file group.
fn unfilled_build<'a>(
    slices: &[IndexSlice],
    builds: &'a HashSet<String>,
    completed: &[Instant],
) -> Option<&'a String> {
    let filled: HashSet<String> = slices
        .iter()
        .filter_map(|(_, base, _)| {
            base.as_deref()?
                .rsplit('/')
                .next()?
                .parse::<BaseFile>()
                .ok()
        })
        .map(|base| base.commit_time)
        .collect();
    builds.iter().find(|build| {
        !filled.contains(*build)
            && !completed
                .iter()
                .any(|instant| instant.requested_time == **build)
    })
}

/// The instant that built the index partition, when the file at `path` is one
/// that a build writes: a base file that no compaction wrote, or the empty log
/// file that starts a file group.
///
/// `create index` builds with an instant of the metadata table's own, and
/// asynchronous indexing with one like those of the data timeline.
fn build_instant(path: &str, size: Option<u64>, instants: &CommittedInstants) -> Option<String> {
    let name = path.rsplit('/').next()?;
    if name.starts_with('.') {
        let log: LogFile = name.parse().ok()?;
        let is_empty = size.is_some_and(|size| size <= EMPTY_LOG_SIZE);
        return (is_empty || Table::is_partition_build_instant(&log.delta_commit_time))
            .then_some(log.delta_commit_time);
    }
    let base: BaseFile = name.parse().ok()?;
    (!instants.is_compaction(&base.commit_time)).then_some(base.commit_time)
}

/// The size of the log file that starts each file group of an index partition: a
/// delete block without keys. Its write token `0-0-0` does not tell it, since
/// this crate gives that to every index log file it writes.
const EMPTY_LOG_SIZE: u64 = 80;

/// A file group of an index partition: file id, base file and log files.
pub(super) type IndexSlice = (String, Option<String>, Vec<String>);

/// What to read of one index file group: the keys, its base file and its logs.
pub(super) type IndexShard = (Arc<KeyPredicate>, Option<String>, Vec<String>);

/// The entries of one index file group, folded together in commit order.
pub(super) trait IndexEntries: Default + Send + 'static {
    /// Fold `records` in, later records overriding earlier ones and a tombstone
    /// removing the key.
    ///
    /// Data records are already narrowed to the requested keys. Delete blocks
    /// arrive whole, since a delete block names every key its commit removed,
    /// so `matcher` has to drop those tombstones.
    fn apply(
        &mut self,
        records: &[HFileRecord],
        schema: Option<&AvroSchema>,
        matcher: &KeyMatcher<'_>,
    ) -> Result<()>;

    /// Whether these entries are more than `limit`, so that the rest of the base
    /// file need not be read.
    fn stop_at(&mut self, _limit: usize) -> bool {
        false
    }
}

/// Read and fold each of `shards` of an index partition, in order.
///
/// `as_of` and `snapshot_valid_instants` are as for [`lookup_as_of`], and
/// `limit` is for [`IndexEntries::stop_at`].
pub(super) async fn read_index_shards<F: IndexEntries>(
    table: &Table,
    storage: &Arc<Storage>,
    touched: Vec<IndexShard>,
    file_sizes: &HashMap<String, u64>,
    as_of: Option<&str>,
    snapshot_valid_instants: Option<&HashSet<String>>,
    limit: usize,
) -> Result<Vec<F>> {
    // Only trust log blocks whose instant completed on the data timeline
    // (Java getValidInstantTimestamps): orphan MDT commits are skipped.
    let range = if touched.iter().any(|(_, _, logs)| !logs.is_empty()) {
        let valid = log_block_instants(table, as_of, snapshot_valid_instants).await?;
        Some(InstantRange::exact_match(valid, "UTC"))
    } else {
        None
    };
    // A Spark-compacted shard can be large; read whole only below the
    // threshold the base file reader uses for a keyed read.
    let whole_below = hfile_whole_read_with_keys_max_size(&table.hudi_configs)?;

    // Shards hold disjoint keys, so each is folded on its own and the caller
    // combines them.
    let concurrency = record_index_lookup_concurrency(&table.hudi_configs)?;
    // The same ceiling holds for the log files of all shards together, which
    // are read whole.
    let log_reads = Arc::new(tokio::sync::Semaphore::new(concurrency.max(1)));
    let range = range.map(Arc::new);
    bounded_in_order(&touched, concurrency, |(predicate, base, logs)| {
        let storage = storage.clone();
        let hudi_configs = table.hudi_configs.clone();
        let range = range.clone();
        let log_reads = log_reads.clone();
        let base_size = base.as_ref().and_then(|base| file_sizes.get(base).copied());
        let (predicate, base, logs) = (predicate.clone(), base.clone(), logs.clone());
        // Spawned so shards decode in parallel: `bounded_in_order` joins in one
        // task, which would run every shard's decoding, inflate included, on
        // one thread.
        spawn_aborting(async move {
            let predicate: &KeyPredicate = &predicate;
            let matcher = predicate.matcher();
            // The shard's logs are fetched while its base is read, and folded
            // in after it, in order.
            let scan_logs = async {
                let (false, Some(range)) = (logs.is_empty(), range.as_deref()) else {
                    return Ok(Vec::new());
                };
                LogFileScanner::new(hudi_configs, storage.clone())
                    .with_key_predicate(Some(predicate.clone()))
                    .with_read_concurrency(concurrency)
                    .with_read_permits(log_reads)
                    .scan_hfile_records(logs, range)
                    .await
            };
            let read_base = async {
                let mut merged = F::default();
                let Some(base) = &base else {
                    return Ok(merged);
                };
                // `{partition}/{file name}`, for errors.
                let partition = base.rsplit('/').nth(1).unwrap_or(base);
                let reader =
                    HFileReader::open_sized(storage.as_ref(), base, whole_below, base_size)
                        .await
                        .map_err(|e| {
                            CoreError::HFile(format!("failed to open {partition} base: {e:?}"))
                        })?;
                let blocks = reader.blocks_for_predicate(predicate);
                // A scattered batch can select most blocks of a large shard, so
                // they are fetched a window at a time. A resident file is under
                // the keyed whole-read bound and needs no windows.
                let windows = match reader.window_budget() {
                    Some(budget) => HFileReader::plan_windows(&blocks, budget),
                    None => vec![blocks],
                };
                let schema = reader.get_avro_schema().map_err(|e| {
                    CoreError::HFile(format!("failed to read {partition} schema: {e:?}"))
                })?;
                for window in windows {
                    let records = reader
                        .read_admitted_records_batched(&window, |key| matcher.admits(key))
                        .await
                        .map_err(|e| {
                            CoreError::HFile(format!("failed to read {partition} base: {e:?}"))
                        })?;
                    merged.apply(&records, schema, &matcher)?;
                    if merged.stop_at(limit) {
                        break;
                    }
                }
                Ok::<_, CoreError>(merged)
            };
            let (mut merged, log_groups) = futures::try_join!(read_base, scan_logs)?;
            for HFileRecordGroup { schema, records } in log_groups {
                merged.apply(&records, schema.as_deref(), &matcher)?;
            }
            Ok::<_, CoreError>(merged)
        })
    })
    .await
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

impl IndexEntries for Located {
    fn apply(
        &mut self,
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
                    self.insert(
                        key.to_string(),
                        LoadedLocation {
                            file_id: entry.file_id,
                            partition_path: entry.partition_path,
                            instant_time_millis: entry.instant_time_millis,
                        },
                    );
                }
                None => {
                    self.remove(key);
                }
            }
        }
        Ok(())
    }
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

const RECORD_INDEX_UPDATE_PARTITION_PATH_KEY: &str = "hoodie.record.index.update.partition.path";

/// Return whether `hoodie.record.index.update.partition.path` is explicitly
/// set to `false` on a partitioned table with an active record index.
fn should_warn_record_index_update_partition_path(
    configs: &crate::config::HudiConfigs,
    metadata_table_enabled: bool,
    record_index_enabled: bool,
) -> bool {
    metadata_table_enabled
        && record_index_enabled
        && crate::table::partition::is_table_partitioned(configs).unwrap_or(false)
        && configs
            .get_raw(RECORD_INDEX_UPDATE_PARTITION_PATH_KEY)
            .is_some_and(|raw| raw.trim().eq_ignore_ascii_case("false"))
}

/// Warn when `hoodie.record.index.update.partition.path` is explicitly set to
/// `false` on a partitioned table with an active record index.
///
/// In Java Hudi, `hoodie.record.index.update.partition.path` defaults to
/// `false`, keeping updated records in their old partition. In `hudi-rs`,
/// an upsert that changes a record's partition moves the record (unless an
/// older event-time update loses the merge).
pub(crate) fn warn_record_index_update_partition_path(table: &Table) {
    if !should_warn_record_index_update_partition_path(
        &table.hudi_configs,
        table.is_metadata_table_enabled(),
        is_record_index_enabled(table),
    ) {
        return;
    }
    if let Some(raw) = table
        .hudi_configs
        .get_raw(RECORD_INDEX_UPDATE_PARTITION_PATH_KEY)
    {
        log::warn!(
            "{RECORD_INDEX_UPDATE_PARTITION_PATH_KEY}={raw} is ignored: \
             an upsert that changes a record's partition moves the record, whereas \
             Java Hudi keeps it in its old partition"
        );
    }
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
    use crate::timeline::instant::Action;

    #[test]
    fn test_a_build_is_told_by_the_files_it_writes() {
        let instants = CommittedInstants::from_files(
            &[
                "00000000000000002_20260101000000500.deltacommit",
                "20260101000001000_20260101000001500.deltacommit",
                "20260101000002000_20260101000002500.commit",
            ]
            .map(|name| crate::storage::file_metadata::FileMetadata::new(name, 0)),
        );
        let build = |name: &str, size| build_instant(&format!("p/{name}"), Some(size), &instants);
        // `create index`, asynchronous indexing, and an instant that is no
        // longer on the timeline, which may have been either.
        for instant in [
            "00000000000000002",
            "20260101000001000",
            "20250101000000000",
        ] {
            let expected = Some(instant.to_string());
            let base = format!("s-0000-0_1-2-3_{instant}.hfile");
            assert_eq!(build(&base, 9_000), expected);
            let first_log = format!(".s-0000-0_{instant}.log.1_0-0-0");
            assert_eq!(build(&first_log, EMPTY_LOG_SIZE), expected);
        }
        // A compaction, and the changes of a commit.
        let compacted = "s-0000-0_1-2-3_20260101000002000.hfile";
        assert_eq!(build(compacted, 9_000), None);
        let one_delete = crate::write::build_delete_log_block(
            "20260101000001000",
            &[("k".to_string(), "record_index".to_string())],
            0,
        )
        .unwrap();
        for log in [
            ".s-0000-0_20260101000001000.log.1_1-2-3",
            ".s-0000-0_20260101000001000.log.1_0-0-0",
        ] {
            assert_eq!(build(log, one_delete.len() as u64), None);
        }
    }

    #[test]
    fn test_a_build_without_base_files_must_have_completed() {
        let completed: Vec<Instant> = ["00000000000000001_20260101000000500.deltacommit"]
            .iter()
            .map(|name| name.parse().unwrap())
            .collect();
        let shard = |base: Option<&str>, log: &str| {
            let logs = vec![format!("p/.s-0000-0_{log}.log.1_0-0-0")];
            ("s-0000-0".to_string(), base.map(|b| format!("p/{b}")), logs)
        };
        let unfilled = |slices: &[IndexSlice], build: &str| {
            unfilled_build(slices, &HashSet::from([build.to_string()]), &completed).cloned()
        };
        // Only its empty log files: complete, or with its commit not begun.
        let started = [shard(None, "00000000000000001")];
        assert_eq!(unfilled(&started, "00000000000000001"), None);
        let started = [shard(None, "00000000000000004")];
        assert_eq!(
            unfilled(&started, "00000000000000004"),
            Some("00000000000000004".to_string())
        );
        // A base file of the build, as an archived one has.
        let filled = [shard(
            Some("s-0000-0_0-1-2_00000000000000004.hfile"),
            "00000000000000004",
        )];
        assert_eq!(unfilled(&filled, "00000000000000004"), None);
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
        let compaction_instant = crate::write::append::generate_instant_time("local").await;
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
                expected
                    .apply(&all, schema.as_ref(), &predicate.matcher())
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
    /// for the snapshot, and saves the two timeline listings the set read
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
        let crashed = crate::write::append::generate_instant_time("local").await;
        put_timeline_file(format!("{crashed}.commit.requested")).await;
        put_timeline_file(format!("{crashed}.inflight")).await;
        let completes_later = crate::write::append::generate_instant_time("local").await;
        let clean_completes_later = crate::write::append::generate_instant_time("local").await;
        writer.append([batch(&["c"])]).await.unwrap();
        // Actions in flight when the reader opens, all but one below the latest
        // commit.
        let pending = crate::write::append::generate_instant_time("local").await;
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
                "local",
            )
            .await
            .unwrap();
        }
        let handle = Table::new(path).await.unwrap();
        assert_eq!(handle.timeline.listed.rollbacks_and_restores.len(), 1);
        assert!(handle.timeline.listed.pending.contains(&pending));
        let as_of = handle
            .timeline
            .get_latest_commit_time_as_option()
            .unwrap()
            .to_string();
        assert!(completes_later < as_of && clean_completes_later < as_of);
        let mdt = handle.metadata_table_now().await.unwrap();
        let snapshot = handle.valid_instant_timestamps(&mdt).await.unwrap();
        let completion = crate::write::append::generate_instant_time("local").await;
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
        let lookup = |valid| locate_file_groups(&handle, &["a", "c"], &as_of, valid);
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
            lists(&snapshot_requests) + 2,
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

    /// Key ranges that all cover `c` and `m`, so only the record index, and not
    /// column statistics, can narrow a read of either.
    const GROUPS: &[&[&str]] = &[&["a", "z"], &["b", "y"], &["c", "x"]];

    /// A COW table with a record index, one commit per group of keys.
    async fn key_table(path: &str, groups: &[&[&str]]) {
        let mut writer = Table::create(path)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_option("hoodie.parquet.small.file.limit", "0")
            .create()
            .await
            .unwrap();
        for ids in groups {
            writer.append([key_batch(ids)]).await.unwrap();
        }
    }

    fn key_batch(ids: &[&str]) -> arrow_array::RecordBatch {
        use arrow_schema::{DataType, Field, Schema};
        arrow_array::RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)])),
            vec![Arc::new(arrow_array::StringArray::from(ids.to_vec()))],
        )
        .unwrap()
    }

    async fn compacting_writer(path: &str) -> Table {
        Table::new_with_options(path, [("hoodie.metadata.compact.max.delta.commits", "1")])
            .await
            .unwrap()
    }

    fn key_options(id: &str) -> crate::config::read_options::ReadOptions {
        crate::config::read_options::ReadOptions::new()
            .with_filters([("id", "=", id)])
            .unwrap()
    }

    /// File slices planned and rows returned for a read of one record key.
    async fn key_read(handle: &Table, id: &str) -> (usize, usize) {
        let options = key_options(id);
        let slices = handle.get_file_slices(&options).await.unwrap().len();
        let batches = handle.read(&options).await.unwrap();
        (slices, batches.iter().map(|b| b.num_rows()).sum())
    }

    /// Whether a `record_index` base file sorts above the handle's latest commit.
    async fn index_compacted_after_snapshot(handle: &Table) -> bool {
        let as_of = handle.timeline.get_latest_commit_time_as_option().unwrap();
        let storage = handle.file_system_view.storage.clone();
        let (slices, _) = crate::write::metadata::mdt_partition_latest_slices_with_sizes(
            storage.as_ref(),
            "record_index",
        )
        .await
        .unwrap();
        slices
            .iter()
            .filter_map(|(_, base, _)| base.as_ref())
            .any(|base| {
                let name = base.rsplit('/').next().unwrap();
                name.parse::<BaseFile>().unwrap().commit_time.as_str() > as_of
            })
    }

    /// A metadata compaction that sorts above the latest commit but folds in
    /// nothing the snapshot cannot see leaves the record index usable.
    #[tokio::test]
    async fn a_key_read_uses_a_record_index_compacted_after_the_latest_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        key_table(path, GROUPS).await;
        compacting_writer(path)
            .await
            .append([key_batch(&["d", "w"])])
            .await
            .unwrap();

        let handle = Table::new(path).await.unwrap();
        assert!(index_compacted_after_snapshot(&handle).await);
        for id in ["a", "y", "c", "d"] {
            assert_eq!(key_read(&handle, id).await, (1, 1), "{id}");
        }
        assert_eq!(key_read(&handle, "m").await, (0, 0));
    }

    /// A handle opened before a delete that a metadata compaction then folded
    /// in must not ask the index, which no longer names the key its snapshot
    /// still holds.
    #[tokio::test]
    async fn a_key_read_skips_a_record_index_compacted_with_a_commit_after_its_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        key_table(path, GROUPS).await;
        let handle = Table::new(path).await.unwrap();
        compacting_writer(path)
            .await
            .delete("id = 'c'")
            .await
            .unwrap();

        assert!(index_compacted_after_snapshot(&handle).await);
        assert_eq!(key_read(&handle, "c").await, (3, 1));
        let latest = Table::new(path).await.unwrap();
        assert_eq!(key_read(&latest, "c").await, (0, 0));
        assert_eq!(key_read(&latest, "x").await, (1, 1));
    }

    /// As above for a delete still in flight when the handle opened: its
    /// metadata commit completed and was compacted, its data commit had not.
    #[tokio::test]
    async fn a_key_read_skips_a_record_index_compacted_with_a_commit_pending_at_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        key_table(path, GROUPS).await;
        compacting_writer(path)
            .await
            .delete("id = 'c'")
            .await
            .unwrap();
        // Take the delete's data commit back to inflight.
        let deleted = Table::new(path)
            .await
            .unwrap()
            .timeline
            .get_latest_commit_time_as_option()
            .unwrap()
            .to_string();
        let timeline = dir.path().join(".hoodie/timeline");
        for entry in std::fs::read_dir(&timeline).unwrap() {
            let entry = entry.unwrap();
            if entry
                .file_name()
                .to_str()
                .unwrap()
                .starts_with(&format!("{deleted}_"))
            {
                std::fs::remove_file(entry.path()).unwrap();
            }
        }

        let handle = Table::new(path).await.unwrap();
        assert!(handle.timeline.listed.pending.contains(&deleted));
        assert!(index_compacted_after_snapshot(&handle).await);
        assert_eq!(key_read(&handle, "c").await, (3, 1));
    }

    /// The compactions of the metadata table, in order.
    async fn metadata_compactions(path: &str) -> Vec<String> {
        let table = Table::new(path).await.unwrap();
        let mdt = table.metadata_table_now().await.unwrap();
        mdt.timeline
            .completed_commits
            .iter()
            .filter(|instant| instant.action == Action::Commit)
            .map(|instant| instant.requested_time.clone())
            .collect()
    }

    /// Remove the `archived` instants from the metadata table's active timeline,
    /// as archival does, but none that build a partition: an index created
    /// after the last archival leaves such an instant there.
    fn archive_metadata_instants(path: &str, archived: impl Fn(&str) -> bool) {
        let timeline = std::path::Path::new(path).join(".hoodie/metadata/.hoodie/timeline");
        let mut builds = 0;
        for entry in std::fs::read_dir(&timeline).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().into_string().unwrap();
            let instant: String = name.chars().take_while(char::is_ascii_digit).collect();
            if Table::is_partition_build_instant(&instant) {
                builds += 1;
            } else if !instant.is_empty() && archived(&instant) {
                std::fs::remove_file(entry.path()).unwrap();
            }
        }
        assert!(builds > 0, "a partition build must stay active");
    }

    /// The delete that the compaction folded in is archived, and an active
    /// partition build sorts below the snapshot, so nothing on the metadata
    /// timeline names a commit that the handle cannot see.
    #[tokio::test]
    async fn a_key_read_skips_a_record_index_whose_later_commits_were_archived() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        key_table(path, GROUPS).await;
        let handle = Table::new(path).await.unwrap();
        compacting_writer(path)
            .await
            .delete("id = 'c'")
            .await
            .unwrap();
        let compaction = metadata_compactions(path).await.pop().unwrap();
        archive_metadata_instants(path, |instant| instant < compaction.as_str());

        assert!(index_compacted_after_snapshot(&handle).await);
        assert_eq!(key_read(&handle, "c").await, (3, 1));

        // The compaction archived as well, after the partition was listed.
        archive_metadata_instants(path, |_| true);
        let mdt = handle.metadata_table_now().await.unwrap();
        let reason = handle.partition_compacted_past_snapshot(&mdt).await;
        assert!(reason.unwrap().is_some());
    }

    /// As above for a delete pending when the handle opened and completed since,
    /// below a commit that the handle sees and that is still active.
    #[tokio::test]
    async fn a_key_read_skips_a_record_index_whose_commit_pending_at_open_was_archived() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        key_table(path, GROUPS).await;
        let mut writer = Table::new(path).await.unwrap();
        writer.delete("id = 'c'").await.unwrap();
        let deleted = writer.timeline.get_latest_commit_time().unwrap();
        let mut writer = compacting_writer(path).await;
        writer.append([key_batch(&["d", "w"])]).await.unwrap();
        let latest = writer.timeline.get_latest_commit_time().unwrap();

        // Open the handle while the delete's data commit is inflight.
        let timeline = dir.path().join(".hoodie/timeline");
        let completed = std::fs::read_dir(&timeline)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|file| {
                let name = file.file_name().unwrap().to_str().unwrap();
                name.starts_with(&format!("{deleted}_"))
            })
            .unwrap();
        let aside = dir.path().join(".hoodie/completed");
        std::fs::rename(&completed, &aside).unwrap();
        let handle = Table::new(path).await.unwrap();
        std::fs::rename(&aside, &completed).unwrap();
        assert!(handle.timeline.listed.pending.contains(&deleted));
        archive_metadata_instants(path, |instant| instant < latest.as_str());

        assert!(index_compacted_after_snapshot(&handle).await);
        assert_eq!(key_read(&handle, "c").await, (3, 1));

        // A handle that sees every commit still uses the index.
        let fresh = Table::new(path).await.unwrap();
        assert!(index_compacted_after_snapshot(&fresh).await);
        assert_eq!(key_read(&fresh, "c").await, (0, 0));
        assert_eq!(key_read(&fresh, "x").await, (1, 1));
    }

    /// The same for a secondary index, on a table and compactions that Spark
    /// wrote.
    #[tokio::test]
    async fn a_read_skips_a_secondary_index_whose_later_commits_were_archived() {
        let zip = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../test/data/secondary_index/cow.zip");
        let dir = hudi_test::extract_test_table_fresh(&zip).join("cow");
        let path = dir.as_str();
        // Open the table as it was when its indexes had just been created.
        let timeline = dir.join(".hoodie/timeline");
        let names: Vec<String> = std::fs::read_dir(&timeline)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name != "history")
            .collect();
        let created = names.iter().filter(|name| name.ends_with(".indexing"));
        let created = created.max().unwrap().split('_').next().unwrap();
        let later = |name: &&String| &name[..created.len()] > created;
        let aside = dir.join("aside");
        std::fs::create_dir(&aside).unwrap();
        for name in names.iter().filter(later) {
            std::fs::rename(timeline.join(name), aside.join(name)).unwrap();
        }
        let use_index = [("hoodie.read.use.secondary.index", "true")];
        let handle = Table::new_with_options(path, use_index).await.unwrap();
        for name in names.iter().filter(later) {
            std::fs::rename(aside.join(name), timeline.join(name)).unwrap();
        }
        // The last compaction did not write every file group of the index, so the
        // one before it, which is also after the snapshot, stays as well.
        let compactions = metadata_compactions(path).await;
        let [.., previous, last] = compactions.as_slice() else {
            panic!("the table has two compactions: {compactions:?}");
        };
        assert!(previous.as_str() > created);
        archive_metadata_instants(path, |instant| {
            instant < last.as_str() && instant != previous
        });

        // `c1`, the one row of this city, was deleted after the indexes were created.
        let options = crate::config::read_options::ReadOptions::new()
            .with_filters([("city", "=", "gone")])
            .unwrap();
        assert_eq!(handle.get_file_slices(&options).await.unwrap().len(), 3);
        let batches = handle.read(&options).await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    }

    /// Java compacts the metadata table inside a data commit, before that
    /// commit's own metadata deltacommit: the compaction sorts above the commit
    /// but does not hold its changes, and its log files must still be read.
    #[tokio::test]
    async fn a_key_read_finds_keys_of_the_commit_that_compacted_the_record_index() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        key_table(path, GROUPS).await;
        let mut writer = compacting_writer(path).await;
        writer.append([key_batch(&["d", "w"])]).await.unwrap();
        let mdt = dir.path().join(".hoodie/metadata");
        let names = |dir: &std::path::Path| -> Vec<String> {
            std::fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .collect()
        };
        let timeline = mdt.join(".hoodie/timeline");
        let compaction = names(&timeline)
            .iter()
            .filter(|name| name.ends_with(".commit"))
            .map(|name| name.split('_').next().unwrap().to_string())
            .max()
            .unwrap();
        // A commit after the compaction, by a writer that does not compact.
        let mut writer = Table::new(path).await.unwrap();
        writer.append([key_batch(&["e", "v"])]).await.unwrap();
        let handle = Table::new(path).await.unwrap();
        let commit = handle.timeline.get_latest_commit_time_as_option().unwrap();
        // Move the compaction inside it: requested just after the commit was,
        // completed before the commit's metadata deltacommit.
        let moved = format!("{:017}", commit.parse::<u64>().unwrap() + 1);
        for dir in [&timeline, &mdt.join("files"), &mdt.join("record_index")]
            .into_iter()
            .chain([&mdt.join("column_stats"), &mdt.join("partition_stats")])
            .filter(|dir| dir.exists())
        {
            for name in names(dir) {
                let to = if name.starts_with(&format!("{compaction}_")) {
                    format!("{moved}_{moved}.commit")
                } else {
                    name.replace(&compaction, &moved)
                };
                std::fs::rename(dir.join(&name), dir.join(to)).unwrap();
            }
        }

        let handle = Table::new(path).await.unwrap();
        assert!(index_compacted_after_snapshot(&handle).await);
        for id in ["c", "d", "e", "v"] {
            assert_eq!(key_read(&handle, id).await, (1, 1), "{id}");
        }
        assert_eq!(key_read(&handle, "m").await, (0, 0));
        // Later commits must not hide them either.
        writer.append([key_batch(&["f", "u"])]).await.unwrap();
        let handle = Table::new(path).await.unwrap();
        for id in ["c", "d", "e", "f"] {
            assert_eq!(key_read(&handle, id).await, (1, 1), "{id}");
        }

        // An upsert by a freshly opened table takes the completion times from
        // the loaded timeline, and must find the key rather than insert it again.
        let mut writer = Table::new(path).await.unwrap();
        writer.upsert([key_batch(&["e"])]).await.unwrap();
        let handle = Table::new(path).await.unwrap();
        let options = crate::config::read_options::ReadOptions::new();
        let batches = handle.read(&options).await.unwrap();
        let ids: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                let ids = batch.column_by_name("id").unwrap();
                let ids = arrow_cast::cast(ids, &arrow_schema::DataType::Utf8).unwrap();
                let ids = ids.as_any().downcast_ref::<arrow_array::StringArray>();
                ids.unwrap()
                    .iter()
                    .flatten()
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(ids.iter().filter(|id| *id == "e").count(), 1, "{ids:?}");
        assert_eq!(ids.len(), 12, "{ids:?}");
    }

    #[test]
    fn test_should_warn_record_index_update_partition_path() {
        let partitioned_absent =
            crate::config::HudiConfigs::new([("hoodie.table.partition.fields", "city")]);
        assert!(!should_warn_record_index_update_partition_path(
            &partitioned_absent,
            true,
            true
        ));

        for explicit_false in ["false", "FALSE", " false "] {
            let partitioned = crate::config::HudiConfigs::new([
                ("hoodie.table.partition.fields", "city"),
                (RECORD_INDEX_UPDATE_PARTITION_PATH_KEY, explicit_false),
            ]);
            assert!(
                should_warn_record_index_update_partition_path(&partitioned, true, true),
                "expected true for partitioned table with {explicit_false:?}"
            );
            assert!(
                !should_warn_record_index_update_partition_path(&partitioned, false, true),
                "expected false when metadata table is disabled ({explicit_false:?})"
            );
            assert!(
                !should_warn_record_index_update_partition_path(&partitioned, true, false),
                "expected false when record index is disabled ({explicit_false:?})"
            );

            let unpartitioned_omitted = crate::config::HudiConfigs::new([(
                RECORD_INDEX_UPDATE_PARTITION_PATH_KEY,
                explicit_false,
            )]);
            assert!(
                !should_warn_record_index_update_partition_path(&unpartitioned_omitted, true, true),
                "expected false for unpartitioned table ({explicit_false:?})"
            );

            let unpartitioned_empty = crate::config::HudiConfigs::new([
                ("hoodie.table.partition.fields", ""),
                (RECORD_INDEX_UPDATE_PARTITION_PATH_KEY, explicit_false),
            ]);
            assert!(
                !should_warn_record_index_update_partition_path(&unpartitioned_empty, true, true),
                "expected false for empty partition fields ({explicit_false:?})"
            );

            let unpartitioned_keygen = crate::config::HudiConfigs::new([
                ("hoodie.table.partition.fields", "city"),
                ("hoodie.table.keygenerator.type", "NON_PARTITION"),
                (RECORD_INDEX_UPDATE_PARTITION_PATH_KEY, explicit_false),
            ]);
            assert!(
                !should_warn_record_index_update_partition_path(&unpartitioned_keygen, true, true),
                "expected false for NON_PARTITION keygen ({explicit_false:?})"
            );
        }

        for non_false in ["true", "TRUE", " true ", "", "   ", "yes", "no", "0", "1"] {
            let configs = crate::config::HudiConfigs::new([
                ("hoodie.table.partition.fields", "city"),
                (RECORD_INDEX_UPDATE_PARTITION_PATH_KEY, non_false),
            ]);
            assert!(
                !should_warn_record_index_update_partition_path(&configs, true, true),
                "expected false for {non_false:?}"
            );
        }
    }
}
