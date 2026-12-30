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

//! Size-tracked merge map that spills to RocksDB, after Java's `ExternalSpillableMap`.
//! `SpillableRecordMap` holds the budget and eviction rules, `RocksDbDiskMap` the disk tier.

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use crate::Result;
use crate::error::CoreError;
use crate::file_group::reader_v2::buffered_record::{BufferedRecord, OrderingValue, RecordPayload};
// Only the RocksDB tier serializes; without it there is nothing to encode.
#[cfg(feature = "spill-rocksdb")]
use crate::file_group::reader_v2::row_serde;

// `fast` has no DoS protection. The seed is fixed because log-only records are emitted in drain
// order, and a per-map seed would reorder the same rows between two reads.
pub type MergeHasher = foldhash::fast::FixedState;
/// Merge map: record key → buffered record, with the configurable [`MergeHasher`].
pub type MergeMap = std::collections::HashMap<String, BufferedRecord, MergeHasher>;

// ── Budget / accounting constants ──────────────────────────────────────────

/// Fraction of `hoodie.memory.merge.max.size` that the in-memory tier may use, as in Java's
/// `ExternalSpillableMap`.
pub const SPILL_TRIGGER_FRACTION: f64 = 0.8;

/// Default `hoodie.memory.merge.max.size` when unset: 1 GiB, matching the Java
/// reader's default merge memory budget.
pub const DEFAULT_MERGE_MAX_SIZE_BYTES: u64 = 1024 * 1024 * 1024;

/// Estimated bytes per entry for the map node, the `BufferedRecord` struct and the key header.
pub const ENTRY_OVERHEAD_BYTES: u64 = 64;

/// RocksDB engine memory (memtables plus block cache), charged to the merge budget only while
/// the disk tier is live.
pub const ROCKSDB_RESERVED_BYTES: u64 = ROCKSDB_WRITE_BUFFER_SIZE as u64
    * ROCKSDB_MAX_WRITE_BUFFERS as u64
    + ROCKSDB_BLOCK_CACHE_BYTES as u64;

/// Live-row ratio below which a source batch is compacted in memory. At or above it, eviction
/// spills the batch to disk.
pub const COMPACTION_LIVE_RATIO: f64 = 0.5;

/// Eviction frees down to this fraction of the limit that was exceeded, so that one grouping
/// scan serves many inserts.
pub const EVICTION_LOW_WATER_FRACTION: f64 = 0.8;

// ── RocksDB tuning constants (documented for memory accounting) ─────────────

/// RocksDB write-buffer (memtable) size: 16 MiB. With
/// [`ROCKSDB_MAX_WRITE_BUFFERS`] this caps live memtable memory at 32 MiB.
pub const ROCKSDB_WRITE_BUFFER_SIZE: usize = 16 * 1024 * 1024;

/// Maximum number of live RocksDB write buffers (memtables): 2. Bounds memtable
/// memory at [`ROCKSDB_WRITE_BUFFER_SIZE`] × 2 = 32 MiB.
pub const ROCKSDB_MAX_WRITE_BUFFERS: i32 = 2;

/// RocksDB LRU block-cache size: 8 MiB. Index and filter blocks count against it too.
pub const ROCKSDB_BLOCK_CACHE_BYTES: usize = 8 * 1024 * 1024;

// ── Config keys / defaults ──────────────────────────────────────────────────

/// Config key: total merge memory budget (bytes). `0.8×` of it is the spill
/// threshold. Default [`DEFAULT_MERGE_MAX_SIZE_BYTES`] (1 GiB).
pub const CONFIG_MERGE_MAX_SIZE: &str = "hoodie.memory.merge.max.size";
/// Config key: hard cap (bytes) on the map's tracked in-memory footprint. Unset means no cap.
/// An insert that stays over it after eviction fails with [`CoreError::MemoryLimitExceeded`].
pub const CONFIG_MAX_PEAK_MEMORY: &str = "hoodie.memory.merge.max.peak.size";
/// Config key: parent directory for spill files. Default [`DEFAULT_SPILL_PATH`].
pub const CONFIG_SPILLABLE_MAP_PATH: &str = "hoodie.memory.spillable.map.path";
/// Config key: spill backend. `ROCKS_DB` and `BITCASK` (Java's default) both select RocksDB.
pub const CONFIG_DISKMAP_TYPE: &str = "hoodie.common.spillable.diskmap.type";

/// Parent directory for spill files when [`CONFIG_SPILLABLE_MAP_PATH`] is unset. The first
/// spill to it logs a warning, because `/tmp` is often RAM-backed.
pub const DEFAULT_SPILL_PATH: &str = "/tmp";

/// On-disk spill backend. The choice does not affect the rows a read returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiskMapType {
    /// RocksDB-backed spill (the only implemented backend; BITCASK aliases here).
    RocksDb,
}

impl DiskMapType {
    /// Parse `hoodie.common.spillable.diskmap.type`, ignoring case. `BITCASK` is an alias for
    /// RocksDB, and an unknown value is an error.
    pub fn parse(raw: Option<&str>) -> Result<Self> {
        match raw {
            None => Ok(DiskMapType::RocksDb),
            Some(v) if v.eq_ignore_ascii_case("ROCKS_DB") => Ok(DiskMapType::RocksDb),
            Some(v) if v.eq_ignore_ascii_case("BITCASK") => {
                // `debug!` and not `warn!`: BITCASK is Java's default, so many reads would log it.
                log::debug!(
                    "spillable diskmap type '{v}' is not natively implemented; \
                     using the RocksDB spill backend (output-equivalent)"
                );
                Ok(DiskMapType::RocksDb)
            }
            Some(v) => Err(CoreError::Unsupported(format!(
                "unknown spillable diskmap type '{v}'; only ROCKS_DB and BITCASK are recognized"
            ))),
        }
    }
}

/// Spill configuration of a merge map, parsed from the reader config.
#[derive(Debug, Clone)]
pub struct SpillConfig {
    /// Spill budget in bytes, `0.8 × hoodie.memory.merge.max.size`. The RocksDB reserve is not
    /// deducted here, see `SpillableRecordMap::in_memory_allowance`.
    pub max_in_memory_size: u64,
    /// Parent directory for spill files (`hoodie.memory.spillable.map.path`).
    /// Each map creates its own temporary subdirectory on the first spill.
    pub spill_path: PathBuf,
    /// The spill backend (always [`DiskMapType::RocksDb`] once parsed).
    pub diskmap_type: DiskMapType,
    /// Hard cap (bytes) on the tracked in-memory footprint ([`CONFIG_MAX_PEAK_MEMORY`]), or
    /// `None` for no cap.
    pub max_peak_in_memory_size: Option<u64>,
}

impl SpillConfig {
    /// Parse the spill configuration. An unset key takes its default, and an invalid byte count
    /// is a [`CoreError::InvalidValue`].
    pub fn from_config(config: &HashMap<String, String>) -> Result<Self> {
        let merge_max_size = match config.get(CONFIG_MERGE_MAX_SIZE) {
            None => DEFAULT_MERGE_MAX_SIZE_BYTES,
            Some(v) => v.trim().parse::<u64>().map_err(|_| {
                CoreError::InvalidValue(format!(
                    "{CONFIG_MERGE_MAX_SIZE} must be a positive integer byte count, got '{v}'"
                ))
            })?,
        };
        let max_peak_in_memory_size = match config.get(CONFIG_MAX_PEAK_MEMORY) {
            None => None,
            Some(v) => Some(v.trim().parse::<u64>().map_err(|_| {
                CoreError::InvalidValue(format!(
                    "{CONFIG_MAX_PEAK_MEMORY} must be a positive integer byte count, got '{v}'"
                ))
            })?),
        };
        let mut spill_config = Self::from_parts(
            merge_max_size,
            config
                .get(CONFIG_SPILLABLE_MAP_PATH)
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from(DEFAULT_SPILL_PATH)),
            DiskMapType::parse(config.get(CONFIG_DISKMAP_TYPE).map(String::as_str))?,
        )?;
        spill_config.max_peak_in_memory_size = max_peak_in_memory_size;
        Ok(spill_config)
    }

    /// Build a config with no hard cap from explicit parts. Warns when the budget cannot hold
    /// the RocksDB engine.
    pub fn from_parts(
        merge_max_size: u64,
        spill_path: PathBuf,
        diskmap_type: DiskMapType,
    ) -> Result<Self> {
        let max_in_memory_size = (merge_max_size as f64 * SPILL_TRIGGER_FRACTION) as u64;
        // With a budget this small the in-memory allowance is zero once the disk tier opens.
        if max_in_memory_size <= ROCKSDB_RESERVED_BYTES {
            log::warn!(
                "[SpillConfig] {CONFIG_MERGE_MAX_SIZE}={merge_max_size} leaves a spill budget of \
                 {max_in_memory_size} bytes, at or below the {ROCKSDB_RESERVED_BYTES} bytes the \
                 RocksDB spill tier itself needs; if this read spills, its in-memory allowance \
                 becomes zero and total memory will exceed the configured budget. Set it above \
                 {} bytes.",
                (ROCKSDB_RESERVED_BYTES as f64 / SPILL_TRIGGER_FRACTION) as u64,
            );
        }
        Ok(Self {
            max_in_memory_size,
            spill_path,
            diskmap_type,
            max_peak_in_memory_size: None,
        })
    }
}

/// Pin accounting of one source batch, keyed by `Arc::as_ptr` as `usize`. Holding an `Arc`
/// here would itself keep the batch alive.
#[derive(Debug)]
struct PinnedBatch {
    /// `get_array_memory_size()` of the source batch (its true retained heap).
    batch_bytes: u64,
    /// Number of live in-memory `BatchRef` entries that reference this batch.
    live_refs: u64,
}

/// The distinct source batches pinned by the in-memory tier, and the sum of their bytes.
#[derive(Debug, Default)]
struct PinnedBatches {
    /// `Arc::as_ptr as usize` to pin record. Uses the merge map's hasher, because it is probed
    /// once per log record.
    by_ptr: HashMap<usize, PinnedBatch, MergeHasher>,
    /// Running sum of the DISTINCT batches' `batch_bytes` — the true retained
    /// heap of all pinned source batches.
    total_bytes: u64,
}

impl PinnedBatches {
    /// Register one more live ref to `batch`. Initializes the pin record (and
    /// adds `batch_bytes` to the total) on the FIRST ref to a batch.
    fn add_ref(&mut self, batch: &Arc<RecordBatch>) {
        let ptr = Arc::as_ptr(batch) as usize;
        match self.by_ptr.get_mut(&ptr) {
            Some(pin) => pin.live_refs += 1,
            None => {
                let batch_bytes = batch.get_array_memory_size() as u64;
                self.total_bytes = self.total_bytes.saturating_add(batch_bytes);
                self.by_ptr.insert(
                    ptr,
                    PinnedBatch {
                        batch_bytes,
                        live_refs: 1,
                    },
                );
            }
        }
    }

    /// Drop one live ref to the batch at `ptr`. When the last ref leaves,
    /// subtract its bytes and remove the pin record.
    fn remove_ref(&mut self, ptr: usize) {
        if let Some(pin) = self.by_ptr.get_mut(&ptr) {
            pin.live_refs -= 1;
            if pin.live_refs == 0 {
                self.total_bytes = self.total_bytes.saturating_sub(pin.batch_bytes);
                self.by_ptr.remove(&ptr);
            }
        }
    }

    /// Convenience: drop one live ref to `batch` (by its pointer).
    fn remove_ref_to(&mut self, batch: &Arc<RecordBatch>) {
        self.remove_ref(Arc::as_ptr(batch) as usize);
    }

    /// Sum of the distinct pinned batches' bytes (the true retained heap of
    /// pinned source batches).
    fn total_bytes(&self) -> u64 {
        self.total_bytes
    }
}

/// Size-tracked map of record key to [`BufferedRecord`] with an in-memory tier and a RocksDB
/// tier. A key lives in one tier at a time.
pub struct SpillableRecordMap {
    /// In-memory tier.
    in_memory: MergeMap,
    /// Disk tier — lazily created on first spill.
    disk: Option<RocksDbDiskMap>,
    /// Distinct source batches pinned by the in-memory tier and their summed
    /// true retained bytes. The TRUE-retained budget trigger uses this.
    pinned: PinnedBatches,
    /// Bytes of owned payloads, keys and [`ENTRY_OVERHEAD_BYTES`] over all in-memory entries.
    current_owned_and_overhead_bytes: u64,
    /// Soft spill budget in bytes. See [`Self::in_memory_allowance`].
    max_in_memory_size: u64,
    /// Hard cap on the tracked in-memory footprint, or `None`. See [`Self::enforce_peak_cap`].
    max_peak_in_memory_size: Option<u64>,
    /// Parent dir for this map's lazily-created spill subdirectory.
    #[cfg_attr(
        not(feature = "spill-rocksdb"),
        expect(dead_code, reason = "only the `spill-rocksdb` disk tier reads it")
    )]
    spill_path: PathBuf,
    /// Spill backend (always RocksDB once constructed).
    #[cfg_attr(
        not(feature = "spill-rocksdb"),
        expect(dead_code, reason = "only the `spill-rocksdb` disk tier reads it")
    )]
    diskmap_type: DiskMapType,
    /// True once any entry has spilled to disk. Surfaced
    /// to `HoodieReadStats.merge_map_spilled`.
    spill_fired: bool,
    /// Highest tracked in-memory footprint, surfaced as
    /// `HoodieReadStats.merge_map_peak_in_memory_bytes`.
    peak_in_memory_size: u64,
}

impl std::fmt::Debug for SpillableRecordMap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpillableRecordMap")
            .field("in_memory_len", &self.in_memory.len())
            .field("disk_len", &self.disk.as_ref().map(|d| d.len()))
            .field("true_retained_bytes", &self.true_retained_bytes())
            .field("current_pinned_bytes", &self.pinned.total_bytes())
            .field("max_in_memory_size", &self.max_in_memory_size)
            .field("spill_fired", &self.spill_fired)
            .finish()
    }
}

impl SpillableRecordMap {
    /// Create an empty map with the default budget and spill path, for call sites that have no
    /// reader config.
    pub fn new() -> Self {
        let config = SpillConfig::from_parts(
            DEFAULT_MERGE_MAX_SIZE_BYTES,
            PathBuf::from(DEFAULT_SPILL_PATH),
            DiskMapType::RocksDb,
        )
        .expect("default spill config is always valid");
        Self::with_config(config)
    }

    /// Create an empty map with an explicit [`SpillConfig`].
    pub fn with_config(config: SpillConfig) -> Self {
        Self {
            in_memory: HashMap::default(),
            disk: None,
            pinned: PinnedBatches::default(),
            current_owned_and_overhead_bytes: 0,
            max_in_memory_size: config.max_in_memory_size,
            max_peak_in_memory_size: config.max_peak_in_memory_size,
            spill_path: config.spill_path,
            diskmap_type: config.diskmap_type,
            spill_fired: false,
            peak_in_memory_size: 0,
        }
    }

    /// Per-entry `key.len() + `[`ENTRY_OVERHEAD_BYTES`] (the bookkeeping that is
    /// charged for EVERY in-memory entry, independent of its payload kind).
    fn entry_key_overhead_bytes(key: &str) -> u64 {
        key.len() as u64 + ENTRY_OVERHEAD_BYTES
    }

    /// Payload bytes the entry owns. A `BatchRef` owns none: [`PinnedBatches`] counts its batch.
    fn owned_payload_bytes(record: &BufferedRecord) -> u64 {
        match &record.payload {
            RecordPayload::Owned(batch) | RecordPayload::DeleteWithImage(batch) => {
                batch.get_array_memory_size() as u64
            }
            RecordPayload::BatchRef { .. } | RecordPayload::Delete => 0,
        }
    }

    /// Tracked heap of the in-memory tier: the distinct pinned source batches plus owned
    /// payloads, keys and per-entry overhead.
    pub fn true_retained_bytes(&self) -> u64 {
        self.pinned
            .total_bytes()
            .saturating_add(self.current_owned_and_overhead_bytes)
    }

    /// Tracked in-memory footprint. Leaves out RocksDB's memory and the decoded-batch cache.
    #[must_use]
    #[cfg(test)]
    pub fn current_in_memory_bytes(&self) -> u64 {
        self.true_retained_bytes()
    }

    /// The soft budget, less RocksDB's memory while the disk tier exists. Charging the reserve
    /// from the start would leave a small budget with no in-memory room.
    fn in_memory_allowance(&self) -> u64 {
        if self.disk.is_some() {
            self.max_in_memory_size
                .saturating_sub(ROCKSDB_RESERVED_BYTES)
        } else {
            self.max_in_memory_size
        }
    }

    /// True once the tracked footprint reaches the in-memory allowance.
    fn over_budget(&self) -> bool {
        self.true_retained_bytes() >= self.in_memory_allowance()
    }

    /// Account a newly-added in-memory entry into the size trackers (pinned-batch
    /// ref + owned/overhead bytes). Call AFTER inserting into `in_memory`.
    fn account_added(&mut self, key: &str, record: &BufferedRecord) {
        if let RecordPayload::BatchRef { batch, .. } = &record.payload {
            self.pinned.add_ref(batch);
        }
        self.current_owned_and_overhead_bytes = self
            .current_owned_and_overhead_bytes
            .saturating_add(Self::entry_key_overhead_bytes(key))
            .saturating_add(Self::owned_payload_bytes(record));
    }

    /// Un-account an entry that leaves the in-memory tier. Call with the entry that was in
    /// `in_memory`.
    fn account_removed(&mut self, key: &str, record: &BufferedRecord) {
        if let RecordPayload::BatchRef { batch, .. } = &record.payload {
            self.pinned.remove_ref_to(batch);
        }
        self.current_owned_and_overhead_bytes = self
            .current_owned_and_overhead_bytes
            .saturating_sub(Self::entry_key_overhead_bytes(key))
            .saturating_sub(Self::owned_payload_bytes(record));
    }

    /// Insert or overwrite a record. An existing key is updated in its tier. A new entry that is
    /// not a `BatchRef` goes to disk while the map is over budget.
    pub fn insert(&mut self, key: String, value: BufferedRecord) -> Result<()> {
        // Update in place if the key already lives in the in-memory tier.
        if let Some(existing) = self.in_memory.get(&key) {
            let existing = existing.clone();
            self.account_removed(&key, &existing);
            self.account_added(&key, &value);
            self.in_memory.insert(key, value);
            self.track_peak();
            self.enforce_memory_limits()?;
            return Ok(());
        }
        if let Some(disk) = self.disk.as_mut()
            && disk.contains_key(&key)?
        {
            disk.put(&key, &value)?;
            return Ok(());
        }

        // Only a `BatchRef` has a source batch that eviction can free, so any other new entry
        // goes straight to disk while over budget.
        let is_batch_ref = matches!(value.payload, RecordPayload::BatchRef { .. });
        if !is_batch_ref && self.over_budget() {
            let disk = self.ensure_disk()?;
            disk.put(&key, &value)?;
            return Ok(());
        }

        self.account_added(&key, &value);
        self.in_memory.insert(key, value);
        self.track_peak();
        self.enforce_memory_limits()?;
        Ok(())
    }

    /// Get a clone of the record for `key`, checking memory then disk.
    pub fn get(&self, key: &str) -> Result<Option<BufferedRecord>> {
        if let Some(r) = self.in_memory.get(key) {
            return Ok(Some(r.clone()));
        }
        match self.disk.as_ref() {
            Some(disk) => disk.get(key),
            None => Ok(None),
        }
    }

    /// Merge into the entry at `key` through `f`. A present key costs one probe while the map has
    /// not spilled. Returns whether a record was present.
    pub fn merge_in_place<F>(&mut self, key: &str, f: F) -> Result<bool>
    where
        F: FnOnce(Option<&BufferedRecord>) -> Result<Option<BufferedRecord>>,
    {
        self.merge_in_place_with(std::borrow::Cow::Borrowed(key), f)
    }

    /// [`Self::merge_in_place`] for a caller that owns the key, so a vacant slot takes the
    /// string instead of copying it.
    pub fn merge_in_place_owned<F>(&mut self, key: String, f: F) -> Result<bool>
    where
        F: FnOnce(Option<&BufferedRecord>) -> Result<Option<BufferedRecord>>,
    {
        self.merge_in_place_with(std::borrow::Cow::Owned(key), f)
    }

    fn merge_in_place_with<F>(&mut self, key: std::borrow::Cow<'_, str>, f: F) -> Result<bool>
    where
        F: FnOnce(Option<&BufferedRecord>) -> Result<Option<BufferedRecord>>,
    {
        let key_cow = key;
        let key: &str = &key_cow;
        if self.disk.is_none() {
            if let Some(slot) = self.in_memory.get_mut(key) {
                if let Some(new) = f(Some(&*slot))? {
                    // `account_removed` and `account_added` inlined: `slot` borrows `in_memory`,
                    // so only the other fields can be touched here.
                    if let RecordPayload::BatchRef { batch, .. } = &slot.payload {
                        self.pinned.remove_ref_to(batch);
                    }
                    let removed = Self::entry_key_overhead_bytes(key)
                        .saturating_add(Self::owned_payload_bytes(&*slot));
                    if let RecordPayload::BatchRef { batch, .. } = &new.payload {
                        self.pinned.add_ref(batch);
                    }
                    let added = Self::entry_key_overhead_bytes(key)
                        .saturating_add(Self::owned_payload_bytes(&new));
                    self.current_owned_and_overhead_bytes = self
                        .current_owned_and_overhead_bytes
                        .saturating_sub(removed)
                        .saturating_add(added);
                    *slot = new;
                }
                self.track_peak();
                self.enforce_memory_limits()?;
                return Ok(true);
            }
            // Vacant: no existing record. The get_mut borrow has ended.
            if let Some(new) = f(None)? {
                self.insert(key_cow.into_owned(), new)?;
            }
            return Ok(false);
        }
        // Disk tier present: correctness-first fallback (clone-get + routed insert).
        let existing = self.get(key)?;
        let had = existing.is_some();
        if let Some(new) = f(existing.as_ref())? {
            self.insert(key_cow.into_owned(), new)?;
        }
        Ok(had)
    }

    /// Remove and return the record for `key`, checking memory then disk.
    pub fn remove(&mut self, key: &str) -> Result<Option<BufferedRecord>> {
        if let Some(record) = self.in_memory.remove(key) {
            self.account_removed(key, &record);
            return Ok(Some(record));
        }
        match self.disk.as_mut() {
            Some(disk) => disk.remove(key),
            None => Ok(None),
        }
    }

    /// True if `key` is present in either tier.
    pub fn contains_key(&self, key: &str) -> Result<bool> {
        if self.in_memory.contains_key(key) {
            return Ok(true);
        }
        match self.disk.as_ref() {
            Some(disk) => disk.contains_key(key),
            None => Ok(false),
        }
    }

    /// Total number of entries across both tiers.
    pub fn len(&self) -> usize {
        self.in_memory.len() + self.disk.as_ref().map(|d| d.len()).unwrap_or(0)
    }

    /// True if both tiers are empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The in-memory tier only, without spilled entries.
    pub fn in_memory(&self) -> &MergeMap {
        &self.in_memory
    }

    /// Mutable in-memory tier. Changes made through it are not accounted.
    #[cfg(test)]
    pub fn in_memory_mut(&mut self) -> &mut MergeMap {
        &mut self.in_memory
    }

    /// True once any entry has been spilled to disk during this read.
    pub fn spill_fired(&self) -> bool {
        self.spill_fired
    }

    /// Highest tracked in-memory footprint observed so far, in bytes.
    pub fn peak_in_memory_size(&self) -> u64 {
        self.peak_in_memory_size
    }

    /// Current count of distinct pinned source batches (diagnostic).
    #[cfg(test)]
    pub fn pinned_batch_count(&self) -> usize {
        self.pinned.by_ptr.len()
    }

    /// Drain the map, in-memory entries first and then disk entries. The disk tier is dropped
    /// with the iterator.
    pub fn drain_iter(self) -> SpillDrainIter {
        let in_memory: Vec<BufferedRecord> = self.in_memory.into_values().collect();
        SpillDrainIter {
            in_memory: in_memory.into_iter(),
            disk_iter: self.disk.map(|d| d.into_drain_iter()),
        }
    }

    /// Track the peak TRUE-retained in-memory bytes.
    fn track_peak(&mut self) {
        let cur = self.true_retained_bytes();
        if cur > self.peak_in_memory_size {
            self.peak_in_memory_size = cur;
        }
    }

    /// Without the `spill-rocksdb` feature there is no disk tier, so a merge that needs to spill
    /// fails here instead of growing past its budget.
    #[cfg(not(feature = "spill-rocksdb"))]
    fn ensure_disk(&mut self) -> Result<&mut RocksDbDiskMap> {
        Err(CoreError::Unsupported(format!(
            "this merge needs to spill — its in-memory tier reached the {} byte budget from \
             {CONFIG_MERGE_MAX_SIZE} — but hudi-core was built without the `spill-rocksdb` \
             feature, so there is no on-disk tier to spill to. Rebuild with the feature, or raise \
             {CONFIG_MERGE_MAX_SIZE} so the merge fits in memory.",
            self.max_in_memory_size,
        )))
    }

    #[cfg(feature = "spill-rocksdb")]
    fn ensure_disk(&mut self) -> Result<&mut RocksDbDiskMap> {
        if self.disk.is_none() {
            debug_assert_eq!(self.diskmap_type, DiskMapType::RocksDb);
            let disk = RocksDbDiskMap::create(&self.spill_path)?;
            self.disk = Some(disk);
            self.spill_fired = true;
            log::debug!(
                "[SpillableRecordMap] spill engaged: in-memory budget {} bytes exhausted, \
                 routing new entries to RocksDB under {:?}",
                self.max_in_memory_size,
                self.spill_path,
            );
            // The default path is often tmpfs, where spilling frees no memory. Any other path is a
            // deliberate choice and gets no warning.
            if self.spill_path.as_path() == Path::new(DEFAULT_SPILL_PATH) {
                log::warn!(
                    "[SpillableRecordMap] spilling under {:?}; if this is tmpfs (RAM-backed) \
                     the RocksDB spill tier gives no memory relief and may OOM faster. Set {} \
                     to a real scratch volume.",
                    self.spill_path,
                    CONFIG_SPILLABLE_MAP_PATH,
                );
            }
        }
        Ok(self.disk.as_mut().expect("disk just created"))
    }

    /// Enforce the soft budget by evicting source batches, then the hard cap. Runs after every
    /// in-memory insert or merge.
    fn enforce_memory_limits(&mut self) -> Result<()> {
        if self.over_budget() {
            let low_water =
                (self.in_memory_allowance() as f64 * EVICTION_LOW_WATER_FRACTION) as u64;
            self.evict_source_batches_until(low_water)?;
        }
        self.enforce_peak_cap()
    }

    /// Evict whole source batches, largest first, until the footprint is at most `target` or
    /// every batch was visited. A sparse batch is compacted, a dense one is spilled.
    fn evict_source_batches_until(&mut self, target: u64) -> Result<()> {
        // ── ONE grouping scan: bucket every live in-memory BatchRef entry by its
        // source-batch pointer, capturing keys + row indices + an Arc handle. ──
        struct Victim {
            batch: Arc<RecordBatch>,
            batch_bytes: u64,
            keys: Vec<String>,
            rows: Vec<usize>,
        }
        let mut victims: HashMap<usize, Victim> = HashMap::new();
        for (key, record) in self.in_memory.iter() {
            if let RecordPayload::BatchRef { batch, row_idx } = &record.payload {
                let ptr = Arc::as_ptr(batch) as usize;
                let v = victims.entry(ptr).or_insert_with(|| Victim {
                    batch: batch.clone(),
                    batch_bytes: batch.get_array_memory_size() as u64,
                    keys: Vec::new(),
                    rows: Vec::new(),
                });
                v.keys.push(key.clone());
                v.rows.push(*row_idx);
            }
        }

        // Order: largest bytes first (frees the most per eviction), deterministic
        // tie-break by pointer.
        let mut ordered: Vec<(usize, Victim)> = victims.into_iter().collect();
        ordered.sort_by(|a, b| b.1.batch_bytes.cmp(&a.1.batch_bytes).then(a.0.cmp(&b.0)));

        for (_ptr, victim) in ordered {
            if self.true_retained_bytes() <= target {
                break;
            }
            let num_rows = victim.batch.num_rows();
            let live = victim.keys.len();
            let live_ratio = if num_rows == 0 {
                1.0
            } else {
                live as f64 / num_rows as f64
            };
            if live_ratio < COMPACTION_LIVE_RATIO {
                self.compact_victim_batch(&victim.batch, &victim.keys, &victim.rows)?;
            } else {
                self.spill_victim_batch(&victim.keys)?;
            }
        }
        self.track_peak();
        Ok(())
    }

    /// Enforce the hard cap ([`CONFIG_MAX_PEAK_MEMORY`]): evict, then fail with
    /// [`CoreError::MemoryLimitExceeded`] if the footprint is still above it.
    fn enforce_peak_cap(&mut self) -> Result<()> {
        let Some(cap) = self.max_peak_in_memory_size else {
            return Ok(());
        };
        if self.true_retained_bytes() <= cap {
            return Ok(());
        }
        // Evict below the cap, so that one grouping scan serves many inserts.
        let low_water = (cap as f64 * EVICTION_LOW_WATER_FRACTION) as u64;
        self.evict_source_batches_until(low_water)?;
        let footprint = self.true_retained_bytes();
        if footprint > cap {
            return Err(CoreError::MemoryLimitExceeded(format!(
                "hudi-rs merge map in-memory footprint {footprint} bytes exceeds the configured \
                 hard cap {cap} bytes ({CONFIG_MAX_PEAK_MEMORY}) and cannot be reduced by \
                 spilling (a single record or pinned source batch alone exceeds the cap); \
                 failing loudly instead of risking a silent executor OOM"
            )));
        }
        Ok(())
    }

    /// Copy the live rows of a source batch into a new batch and repoint their entries to it.
    fn compact_victim_batch(
        &mut self,
        victim_batch: &Arc<RecordBatch>,
        keys: &[String],
        rows: &[usize],
    ) -> Result<()> {
        let indices: Vec<(usize, usize)> = rows.iter().map(|&r| (0usize, r)).collect();
        let compact = arrow::compute::interleave_record_batch(&[victim_batch.as_ref()], &indices)
            .map_err(|e| {
            CoreError::ReadFileSliceError(format!(
                "spill/compact: failed to interleave {} survivors of a pinned source batch: {e}",
                keys.len()
            ))
        })?;
        let compact = Arc::new(compact);

        // `keys[i]` was the i-th row given to interleave, so it is row `i` of the compact batch.
        for (compact_row, key) in keys.iter().enumerate() {
            let repointed = if let Some(record) = self.in_memory.get_mut(key) {
                record.payload = RecordPayload::BatchRef {
                    batch: Arc::clone(&compact),
                    row_idx: compact_row,
                };
                true
            } else {
                false
            };
            if repointed {
                // Old ref to the victim batch is gone; account the move.
                self.pinned.remove_ref_to(victim_batch);
                self.pinned.add_ref(&compact);
            }
        }
        Ok(())
    }

    /// Move every live entry of a source batch to the disk tier, so that the batch is freed.
    fn spill_victim_batch(&mut self, keys: &[String]) -> Result<()> {
        // Remove and un-account the entries first, because `ensure_disk` borrows `self`.
        let mut spilled: Vec<(String, BufferedRecord)> = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(record) = self.in_memory.remove(key) {
                self.account_removed(key, &record);
                spilled.push((key.clone(), record));
            }
        }
        let disk = self.ensure_disk()?;
        for (key, record) in &spilled {
            disk.put(key, record)?;
        }
        // Flush at once: a staged `BatchRef` still pins its whole source batch, so a victim with
        // fewer than `SPILL_BATCH_ROWS` live rows would stay in memory.
        disk.flush()?;
        Ok(())
    }

    /// Compact every in-memory source batch whose live-row ratio is below
    /// `live_ratio_threshold`. Runs once, after the log scan and before the drain.
    pub fn compact_sparse_batches(&mut self, live_ratio_threshold: f64) -> Result<()> {
        // Group keys + a representative Arc by source-batch pointer.
        struct Group {
            batch: Arc<RecordBatch>,
            num_rows: usize,
            keys: Vec<String>,
            rows: Vec<usize>,
        }
        let mut groups: HashMap<usize, Group> = HashMap::new();
        for (key, record) in self.in_memory.iter() {
            if let RecordPayload::BatchRef { batch, row_idx } = &record.payload {
                let g = groups
                    .entry(Arc::as_ptr(batch) as usize)
                    .or_insert_with(|| Group {
                        batch: batch.clone(),
                        num_rows: batch.num_rows(),
                        keys: Vec::new(),
                        rows: Vec::new(),
                    });
                g.keys.push(key.clone());
                g.rows.push(*row_idx);
            }
        }
        for group in groups.into_values() {
            if group.num_rows == 0 {
                continue;
            }
            let ratio = group.keys.len() as f64 / group.num_rows as f64;
            if ratio >= live_ratio_threshold {
                continue;
            }
            self.compact_victim_batch(&group.batch, &group.keys, &group.rows)?;
        }
        self.track_peak();
        Ok(())
    }
}

impl Default for SpillableRecordMap {
    fn default() -> Self {
        Self::new()
    }
}

/// Draining iterator over a [`SpillableRecordMap`]: in-memory entries, then disk entries.
pub struct SpillDrainIter {
    in_memory: std::vec::IntoIter<BufferedRecord>,
    disk_iter: Option<RocksDbDrainIter>,
}

impl Iterator for SpillDrainIter {
    type Item = Result<BufferedRecord>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(r) = self.in_memory.next() {
            return Some(Ok(r));
        }
        match self.disk_iter.as_mut() {
            Some(it) => it.next(),
            None => None,
        }
    }
}

/// Rows packed into one spilled Arrow batch.
#[cfg(feature = "spill-rocksdb")]
const SPILL_BATCH_ROWS: usize = 1024;
/// Decoded batches kept by the disk tier. Up to `SPILL_BATCH_CACHE × SPILL_BATCH_ROWS` rows
/// are held on top of the merge budget.
#[cfg(feature = "spill-rocksdb")]
const SPILL_BATCH_CACHE: usize = 8;
/// Batch blob tag: body-only (decode against the cached schema).
#[cfg(feature = "spill-rocksdb")]
const SPILL_BATCH_TAG_BODY: u8 = 0x01;
/// Batch blob tag: self-describing IPC stream (fallback when body-only can't
/// encode, e.g. dictionary columns).
#[cfg(feature = "spill-rocksdb")]
const SPILL_BATCH_TAG_FULL: u8 = 0x02;

/// Location of a flushed record: a row inside a spilled batch, or a delete tombstone.
#[cfg(feature = "spill-rocksdb")]
enum DiskLoc {
    Data {
        batch_id: u64,
        row_idx: u32,
        is_delete_image: bool,
    },
    /// A delete tombstone. It keeps its own record key, because the map key is a base file
    /// position in a position-based merge.
    Delete { record_key: String },
}

/// Per-key index entry for a flushed (on-disk) record. The ordering value is held
/// here (not in the batch) so a row can be reconstructed without re-extracting it.
#[cfg(feature = "spill-rocksdb")]
struct DiskEntry {
    ordering_value: Option<OrderingValue>,
    loc: DiskLoc,
}

#[cfg(feature = "spill-rocksdb")]
mod rocksdb_disk_tier {
    use super::*;
    use rocksdb::{
        BlockBasedOptions, Cache, DB, DBCompressionType, Options, WriteBatch, WriteOptions,
    };

    /// Disk tier of the merge map. Records are staged in memory, flushed as Arrow batches, and
    /// found through an index from key to batch and row.
    pub struct RocksDbDiskMap {
        db: DB,
        /// Owns the on-disk directory; removed on drop (RAII).
        dir: tempfile::TempDir,
        /// Live (distinct-key) entry count across staging + index.
        len: usize,
        /// Schemas of the spilled batches. A body-only blob records its schema's index here.
        schemas: Vec<SchemaRef>,
        /// Data records not yet flushed to a batch (≤ `SPILL_BATCH_ROWS`). Kept as full
        /// records so `get`/`contains_key` see them without forcing a flush.
        staging: MergeMap,
        /// Flushed records: `key → (ordering, location)`.
        index: HashMap<String, DiskEntry>,
        /// Monotonic id for the next flushed batch (the RocksDB key).
        next_batch_id: u64,
        /// Decoded batches, first in first out (interior-mutable so `get` stays `&self`).
        cache: RefCell<VecDeque<(u64, Arc<RecordBatch>)>>,
    }

    impl RocksDbDiskMap {
        /// Create a fresh RocksDB in a temporary directory under `parent`.
        pub fn create(parent: &Path) -> Result<Self> {
            std::fs::create_dir_all(parent).map_err(|e| {
                CoreError::ReadFileSliceError(format!(
                    "spill: failed to create spill parent dir {parent:?}: {e}"
                ))
            })?;
            let dir = tempfile::Builder::new()
                .prefix("hudi-spill-")
                .tempdir_in(parent)
                .map_err(|e| {
                    CoreError::ReadFileSliceError(format!(
                        "spill: failed to create spill temp dir under {parent:?}: {e}"
                    ))
                })?;
            let db = DB::open(&Self::options(), dir.path()).map_err(|e| {
                CoreError::ReadFileSliceError(format!(
                    "spill: failed to open RocksDB at {:?}: {e}",
                    dir.path()
                ))
            })?;
            Ok(Self {
                db,
                dir,
                len: 0,
                schemas: Vec::new(),
                staging: HashMap::default(),
                index: HashMap::new(),
                next_batch_id: 0,
                cache: RefCell::new(VecDeque::new()),
            })
        }

        /// Build the bounded-memory RocksDB options (see the `ROCKSDB_*` constants).
        fn options() -> Options {
            let mut opts = Options::default();
            opts.create_if_missing(true);
            opts.set_write_buffer_size(ROCKSDB_WRITE_BUFFER_SIZE);
            opts.set_max_write_buffer_number(ROCKSDB_MAX_WRITE_BUFFERS);
            // Spill blobs are already compact Arrow IPC batches; skip compression
            // to keep spill/reload cheap on the short-lived scratch data.
            opts.set_compression_type(DBCompressionType::None);

            let cache = Cache::new_lru_cache(ROCKSDB_BLOCK_CACHE_BYTES);
            let mut bbt = BlockBasedOptions::default();
            bbt.set_block_cache(&cache);
            // Count index/filter blocks against the (tiny) cache so engine memory
            // stays bounded.
            bbt.set_cache_index_and_filter_blocks(true);
            opts.set_block_based_table_factory(&bbt);
            opts
        }

        /// `WriteOptions` with WAL disabled (the spill map is rebuildable).
        fn write_options() -> WriteOptions {
            let mut wo = WriteOptions::default();
            wo.disable_wal(true);
            wo
        }

        /// Write or overwrite the record at `key`. Data is staged, and a delete without an image
        /// goes straight to the index.
        pub fn put(&mut self, key: &str, value: &BufferedRecord) -> Result<()> {
            let was_present = self.staging.contains_key(key) || self.index.contains_key(key);
            if value.is_delete() && value.delete_image().is_none() {
                // Delete tombstone: no batch row. Drop any staged data for the key so
                // `get` sees the delete (the index Delete also shadows a flushed row).
                self.staging.remove(key);
                self.index.insert(
                    key.to_string(),
                    DiskEntry {
                        ordering_value: value.ordering_value.clone(),
                        loc: DiskLoc::Delete {
                            record_key: value.record_key.clone(),
                        },
                    },
                );
            } else {
                // Data: stage it. `get` prefers staging, and the eventual flush repoints
                // the index (overwriting any prior Data/Delete entry for this key).
                self.staging.insert(key.to_string(), value.clone());
            }
            if !was_present {
                self.len += 1;
            }
            if self.staging.len() >= SPILL_BATCH_ROWS {
                self.flush()?;
            }
            Ok(())
        }

        /// Return the schema's index in `self.schemas`, adding it if new. The list is short, so a
        /// scan is cheaper than hashing a schema.
        fn intern_schema(&mut self, schema: &SchemaRef) -> u32 {
            if let Some(i) = self.schemas.iter().position(|s| s == schema) {
                return i as u32;
            }
            self.schemas.push(schema.clone());
            (self.schemas.len() - 1) as u32
        }

        /// Write the staged records as one Arrow batch per distinct schema, and point the index
        /// at them.
        pub fn flush(&mut self) -> Result<()> {
            if self.staging.is_empty() {
                return Ok(());
            }
            let staged: Vec<(String, BufferedRecord)> = self.staging.drain().collect();
            // Group by interned schema id, preserving first-seen order.
            type StagedKey = (String, Option<OrderingValue>, bool);
            let mut groups: Vec<(u32, Vec<RecordBatch>, Vec<StagedKey>)> = Vec::new();
            for (k, rec) in staged {
                let is_delete_image = rec.is_delete();
                let batch = rec
                    .get_record()
                    .or_else(|| rec.delete_image().cloned())
                    .ok_or_else(|| {
                        CoreError::ReadFileSliceError(
                            "spill flush: staged record had no data".to_string(),
                        )
                    })?;
                let sid = self.intern_schema(&batch.schema());
                match groups.iter_mut().find(|(g, _, _)| *g == sid) {
                    Some((_, rows, keys)) => {
                        rows.push(batch);
                        keys.push((k, rec.ordering_value, is_delete_image));
                    }
                    None => groups.push((
                        sid,
                        vec![batch],
                        vec![(k, rec.ordering_value, is_delete_image)],
                    )),
                }
            }
            for (sid, rows, keys) in groups {
                let schema = rows[0].schema();
                let batch =
                    arrow_select::concat::concat_batches(&schema, rows.iter()).map_err(|e| {
                        CoreError::ReadFileSliceError(format!(
                            "spill flush: concat_batches failed: {e}"
                        ))
                    })?;
                // Body-only (decode against schema `sid`); else self-describing fallback
                // (e.g. dictionary columns), which carries its own schema so needs no id.
                let blob = match row_serde::to_binary_row_body(&batch) {
                    Some(body) => {
                        let mut v = Vec::with_capacity(1 + 4 + body.len());
                        v.push(SPILL_BATCH_TAG_BODY);
                        v.extend_from_slice(&sid.to_le_bytes());
                        v.extend_from_slice(&body);
                        v
                    }
                    None => {
                        let full = row_serde::to_binary_row(&batch.schema(), &batch);
                        let mut v = Vec::with_capacity(1 + full.len());
                        v.push(SPILL_BATCH_TAG_FULL);
                        v.extend_from_slice(&full);
                        v
                    }
                };
                let batch_id = self.next_batch_id;
                self.next_batch_id += 1;
                let mut wb = WriteBatch::default();
                wb.put(batch_id.to_le_bytes(), blob);
                self.db.write_opt(wb, &Self::write_options()).map_err(|e| {
                    CoreError::ReadFileSliceError(format!("spill: RocksDB batch write failed: {e}"))
                })?;
                for (row_idx, (k, ov, is_delete_image)) in keys.into_iter().enumerate() {
                    self.index.insert(
                        k,
                        DiskEntry {
                            ordering_value: ov,
                            loc: DiskLoc::Data {
                                batch_id,
                                row_idx: row_idx as u32,
                                is_delete_image,
                            },
                        },
                    );
                }
            }
            Ok(())
        }

        /// Decode a spilled batch blob (tag-dispatched: body-only vs self-describing).
        fn decode_batch(&self, raw: &[u8]) -> Result<RecordBatch> {
            let (tag, body) = raw.split_first().ok_or_else(|| {
                CoreError::ReadFileSliceError("spill: empty batch blob".to_string())
            })?;
            match *tag {
                SPILL_BATCH_TAG_BODY => {
                    // [schema_id: u32 LE][ipc body]
                    let id_bytes = body.get(0..4).ok_or_else(|| {
                        CoreError::ReadFileSliceError(
                            "spill: body-only batch blob too short for schema id".to_string(),
                        )
                    })?;
                    let sid = u32::from_le_bytes(id_bytes.try_into().unwrap()) as usize;
                    let schema = self.schemas.get(sid).cloned().ok_or_else(|| {
                        CoreError::ReadFileSliceError(format!(
                            "spill: body-only batch references unknown schema id {sid}"
                        ))
                    })?;
                    row_serde::from_binary_body(&body[4..], schema)
                }
                SPILL_BATCH_TAG_FULL => row_serde::from_binary(body),
                other => Err(CoreError::ReadFileSliceError(format!(
                    "spill: unknown batch tag {other:#04x}"
                ))),
            }
        }

        /// Load a spilled batch by id, via the decoded-batch cache (one RocksDB get +
        /// one decode per batch, shared across its rows).
        fn load_batch(&self, batch_id: u64) -> Result<Arc<RecordBatch>> {
            if let Some((_, b)) = self.cache.borrow().iter().find(|(id, _)| *id == batch_id) {
                return Ok(b.clone());
            }
            let raw = self
                .db
                .get(batch_id.to_le_bytes())
                .map_err(|e| {
                    CoreError::ReadFileSliceError(format!("spill: batch get failed: {e}"))
                })?
                .ok_or_else(|| {
                    CoreError::ReadFileSliceError(format!("spill: batch {batch_id} missing"))
                })?;
            let batch = Arc::new(self.decode_batch(&raw)?);
            let mut cache = self.cache.borrow_mut();
            cache.push_back((batch_id, batch.clone()));
            if cache.len() > SPILL_BATCH_CACHE {
                cache.pop_front();
            }
            Ok(batch)
        }

        /// Reconstruct the record for a flushed index entry.
        fn record_from_entry(&self, key: &str, entry: &DiskEntry) -> Result<BufferedRecord> {
            match &entry.loc {
                // The map key can be a base file position, so a delete uses its stored key.
                DiskLoc::Delete { record_key } => Ok(BufferedRecord::new_delete(
                    record_key.clone(),
                    entry.ordering_value.clone(),
                )),
                DiskLoc::Data {
                    batch_id,
                    row_idx,
                    is_delete_image,
                } => {
                    let batch = self.load_batch(*batch_id)?;
                    let row = batch.slice(*row_idx as usize, 1);
                    // Images are only retained by the key-based changelog
                    // reader, so the map key is also the original record key.
                    Ok(if *is_delete_image {
                        BufferedRecord::new_delete(key.to_owned(), entry.ordering_value.clone())
                            .with_delete_image(row)
                    } else {
                        BufferedRecord::new_data(key.to_owned(), row, entry.ordering_value.clone())
                    })
                }
            }
        }

        /// Read back the record at `key`, if present (staging tier preferred — newest).
        pub fn get(&self, key: &str) -> Result<Option<BufferedRecord>> {
            if let Some(r) = self.staging.get(key) {
                return Ok(Some(r.clone()));
            }
            match self.index.get(key) {
                Some(entry) => Ok(Some(self.record_from_entry(key, entry)?)),
                None => Ok(None),
            }
        }

        /// Remove and return the record at `key`, if present. The on-disk batch row (if
        /// any) is left as a dead row — never referenced once the index entry is gone.
        pub fn remove(&mut self, key: &str) -> Result<Option<BufferedRecord>> {
            let existing = self.get(key)?;
            if existing.is_some() {
                self.staging.remove(key);
                self.index.remove(key);
                self.len -= 1;
            }
            Ok(existing)
        }

        /// The on-disk directory this tier owns. Exposed so a test can assert
        /// the RAII cleanup actually removes it.
        #[cfg(test)]
        pub fn dir_path(&self) -> &Path {
            self.dir.path()
        }

        /// True if `key` is present in either tier.
        pub fn contains_key(&self, key: &str) -> Result<bool> {
            Ok(self.staging.contains_key(key) || self.index.contains_key(key))
        }

        /// Live entry count.
        pub fn len(&self) -> usize {
            self.len
        }

        /// True if there are no spilled entries.
        #[expect(
            dead_code,
            reason = "Java's `RocksDbDiskMap.isEmpty`; `SpillableRecordMap::is_empty` sums `len` over both tiers instead"
        )]
        pub fn is_empty(&self) -> bool {
            self.len == 0
        }

        /// Consume the disk map into a drain iterator in `(batch_id, row_idx)` order, so that
        /// each batch is read and decoded once. Tombstones come last.
        pub fn into_drain_iter(mut self) -> RocksDbDrainIter {
            let flush_err = self.flush().err();
            let mut entries: Vec<(String, DiskEntry)> = self.index.drain().collect();
            entries.sort_by_key(|(_, e)| match e.loc {
                DiskLoc::Data {
                    batch_id, row_idx, ..
                } => (batch_id, row_idx),
                DiskLoc::Delete { .. } => (u64::MAX, 0),
            });
            RocksDbDrainIter {
                order: entries.into_iter(),
                flush_err,
                // Hold the disk map (DB handle + temp dir + batch cache) alive for the
                // lifetime of the iterator.
                disk: self,
            }
        }
    }

    impl Drop for RocksDbDiskMap {
        fn drop(&mut self) {
            // The fields close the DB and remove the directory on their own drop.
            log::debug!(
                "[RocksDbDiskMap] dropping spill DB at {:?} ({} entries)",
                self.dir.path(),
                self.len
            );
        }
    }

    /// Drain iterator over the disk tier, in batch order. Keeps the disk map alive until
    /// dropped.
    pub struct RocksDbDrainIter {
        /// Flushed index entries, pre-sorted by batch location.
        order: std::vec::IntoIter<(String, DiskEntry)>,
        /// A deferred error from the final `flush()` in `into_drain_iter`, surfaced
        /// on the first `next()`.
        flush_err: Option<CoreError>,
        /// Keeps the DB handle + temp dir + batch cache alive until the drain completes.
        disk: RocksDbDiskMap,
    }

    impl Iterator for RocksDbDrainIter {
        type Item = Result<BufferedRecord>;

        fn next(&mut self) -> Option<Self::Item> {
            if let Some(e) = self.flush_err.take() {
                return Some(Err(e));
            }
            let (key, entry) = self.order.next()?;
            Some(self.disk.record_from_entry(&key, &entry))
        }
    }
}

#[cfg(feature = "spill-rocksdb")]
use rocksdb_disk_tier::{RocksDbDiskMap, RocksDbDrainIter};

/// Stand-ins for the disk tier without the `spill-rocksdb` feature. Both enums are empty, so
/// `Option<RocksDbDiskMap>` can only be `None`.
#[cfg(not(feature = "spill-rocksdb"))]
mod no_disk_tier {
    use super::*;

    pub enum RocksDbDiskMap {}

    impl RocksDbDiskMap {
        pub fn put(&mut self, _key: &str, _value: &BufferedRecord) -> Result<()> {
            match *self {}
        }
        pub fn get(&self, _key: &str) -> Result<Option<BufferedRecord>> {
            match *self {}
        }
        pub fn remove(&mut self, _key: &str) -> Result<Option<BufferedRecord>> {
            match *self {}
        }
        pub fn contains_key(&self, _key: &str) -> Result<bool> {
            match *self {}
        }
        pub fn len(&self) -> usize {
            match *self {}
        }
        pub fn flush(&mut self) -> Result<()> {
            match *self {}
        }
        pub fn into_drain_iter(self) -> RocksDbDrainIter {
            match self {}
        }
    }

    pub enum RocksDbDrainIter {}

    impl Iterator for RocksDbDrainIter {
        type Item = Result<BufferedRecord>;
        fn next(&mut self) -> Option<Self::Item> {
            match *self {}
        }
    }
}

#[cfg(not(feature = "spill-rocksdb"))]
use no_disk_tier::{RocksDbDiskMap, RocksDbDrainIter};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_group::reader_v2::buffered_record::OrderingValue;
    use arrow_array::{Int32Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("v", DataType::Int32, false),
        ]))
    }

    /// A single-row owned record of (`key`, `v`) with a Long ordering value.
    fn record(key: &str, v: i32) -> BufferedRecord {
        let batch = RecordBatch::try_new(
            schema(),
            vec![
                Arc::new(StringArray::from(vec![key])) as _,
                Arc::new(Int32Array::from(vec![v])) as _,
            ],
        )
        .unwrap();
        BufferedRecord::new_data(key.to_string(), batch, Some(OrderingValue::Long(v as i64)))
    }

    fn tuple(record: &BufferedRecord) -> (String, i32) {
        let b = record.get_record().expect("data record");
        let keys = b.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let vs = b.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        (keys.value(0).to_string(), vs.value(0))
    }

    /// A config whose budget keeps everything in memory: max_in_memory_size huge.
    fn mem_only_config() -> SpillConfig {
        SpillConfig {
            max_in_memory_size: u64::MAX,
            spill_path: std::env::temp_dir(),
            diskmap_type: DiskMapType::RocksDb,
            max_peak_in_memory_size: None,
        }
    }

    /// The hasher seed is fixed, so the same inserts drain in the same order.
    #[test]
    fn test_drain_iter_same_inserts_same_order() {
        let drain_keys = || {
            let mut map = SpillableRecordMap::with_config(mem_only_config());
            for i in 0..64 {
                let key = format!("key-{i}");
                map.insert(key.clone(), record(&key, i)).unwrap();
            }
            map.drain_iter()
                .map(|r| tuple(&r.unwrap()).0)
                .collect::<Vec<_>>()
        };
        assert_eq!(drain_keys(), drain_keys());
    }

    /// A config that forces spilling after a couple of entries.
    fn tiny_budget_config(max_in_memory_size: u64) -> SpillConfig {
        SpillConfig {
            max_in_memory_size,
            spill_path: std::env::temp_dir(),
            diskmap_type: DiskMapType::RocksDb,
            max_peak_in_memory_size: None,
        }
    }

    /// A single-column (key-only) record — a NARROW schema distinct from the
    /// 2-column `record()` fixture. Stands in for a partial-update log record.
    #[cfg(feature = "spill-rocksdb")]
    fn narrow_record(key: &str) -> BufferedRecord {
        let s = Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)]));
        let batch =
            RecordBatch::try_new(s, vec![Arc::new(StringArray::from(vec![key])) as _]).unwrap();
        BufferedRecord::new_data(key.to_string(), batch, None)
    }

    /// Each record decodes against its own schema, not one schema shared by the whole flush.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn spill_mixed_schemas_round_trip_via_schema_id_cache() {
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(0));
        map.insert("full".to_string(), record("full", 7)).unwrap();
        map.insert("part".to_string(), narrow_record("part"))
            .unwrap();

        let mut got: Vec<(String, usize)> = map
            .drain_iter()
            .map(|r| {
                let rec = r.unwrap();
                let cols = rec.get_record().unwrap().num_columns();
                (rec.record_key, cols)
            })
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![("full".to_string(), 2), ("part".to_string(), 1)],
            "full record decodes to 2 columns, narrow partial to 1 — each via its own cached schema"
        );
    }

    /// Tracked bytes of one `Owned` entry.
    fn entry_bytes(key: &str, record: &BufferedRecord) -> u64 {
        SpillableRecordMap::entry_key_overhead_bytes(key)
            + SpillableRecordMap::owned_payload_bytes(record)
    }

    // ── Config parsing ────────────────────────────────────────────────────

    #[test]
    fn bitcask_diskmap_type_aliases_to_rocksdb() {
        // BITCASK is Java's default and output-equivalent, so it is accepted as an
        // alias for the RocksDB spill backend rather than rejected (case-insensitive).
        assert_eq!(
            DiskMapType::parse(Some("BITCASK")).unwrap(),
            DiskMapType::RocksDb
        );
        assert_eq!(
            DiskMapType::parse(Some("bitcask")).unwrap(),
            DiskMapType::RocksDb
        );
    }

    #[test]
    fn unknown_diskmap_type_is_rejected_with_value_in_message() {
        let err = DiskMapType::parse(Some("LEVEL_DB")).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("LEVEL_DB"), "error must name the value: {msg}");
        assert!(matches!(err, CoreError::Unsupported(_)));
    }

    #[test]
    fn rocksdb_and_unset_diskmap_type_are_ok() {
        assert_eq!(DiskMapType::parse(None).unwrap(), DiskMapType::RocksDb);
        assert_eq!(
            DiskMapType::parse(Some("ROCKS_DB")).unwrap(),
            DiskMapType::RocksDb
        );
        assert_eq!(
            DiskMapType::parse(Some("rocks_db")).unwrap(),
            DiskMapType::RocksDb
        );
    }

    #[test]
    fn spill_config_defaults_and_budget_math() {
        let cfg = SpillConfig::from_config(&HashMap::new()).unwrap();
        // default 1 GiB → 0.8 GiB. The RocksDB reserve is charged at run time,
        // only while the disk tier is live, so it is NOT deducted here.
        let expected = (DEFAULT_MERGE_MAX_SIZE_BYTES as f64 * SPILL_TRIGGER_FRACTION) as u64;
        assert_eq!(cfg.max_in_memory_size, expected);
        assert_eq!(cfg.spill_path, PathBuf::from(DEFAULT_SPILL_PATH));
        assert_eq!(cfg.diskmap_type, DiskMapType::RocksDb);
    }

    #[test]
    fn spill_config_rejects_bad_merge_size() {
        let mut cfg = HashMap::new();
        cfg.insert(
            CONFIG_MERGE_MAX_SIZE.to_string(),
            "not-a-number".to_string(),
        );
        assert!(matches!(
            SpillConfig::from_config(&cfg),
            Err(CoreError::InvalidValue(_))
        ));
    }

    /// The RocksDB reserve is not charged before the first spill, so a budget below it still
    /// keeps entries in memory.
    #[test]
    fn spill_config_small_budget_still_has_in_memory_room_before_spilling() {
        const SIXTEEN_MIB: u64 = 16 * 1024 * 1024;
        let cfg = SpillConfig::from_parts(SIXTEEN_MIB, PathBuf::from("/tmp"), DiskMapType::RocksDb)
            .unwrap();
        // 0.8 × 16 MiB, with nothing deducted.
        assert_eq!(
            cfg.max_in_memory_size,
            (SIXTEEN_MIB as f64 * SPILL_TRIGGER_FRACTION) as u64
        );
        assert!(
            cfg.max_in_memory_size < ROCKSDB_RESERVED_BYTES,
            "this budget is below the reserve — the point of the test"
        );

        // A fresh map (no disk tier) may use all of it, and is not already over
        // budget with nothing inserted.
        let mut map = SpillableRecordMap::with_config(cfg.clone());
        assert_eq!(map.in_memory_allowance(), cfg.max_in_memory_size);
        assert!(
            !map.over_budget(),
            "an empty map must not report itself over budget"
        );
        map.insert("k0".to_string(), record("k0", 0)).unwrap();
        assert!(
            !map.spill_fired(),
            "a single small entry must not force a spill under a 12.8 MiB allowance"
        );

        // The default budget comfortably covers the reserve in both states.
        let big = SpillConfig::from_config(&HashMap::new()).unwrap();
        let big_map = SpillableRecordMap::with_config(big.clone());
        assert_eq!(big_map.in_memory_allowance(), big.max_in_memory_size);
    }

    /// RocksDB's memory comes out of the same budget once the disk tier is live.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn in_memory_allowance_charges_the_rocksdb_reserve_only_once_spilled() {
        let cfg = SpillConfig::from_config(&HashMap::new()).unwrap();
        let mut map = SpillableRecordMap::with_config(cfg.clone());
        assert_eq!(map.in_memory_allowance(), cfg.max_in_memory_size);

        map.ensure_disk().unwrap();
        assert_eq!(
            map.in_memory_allowance(),
            cfg.max_in_memory_size - ROCKSDB_RESERVED_BYTES,
            "a live disk tier must be charged against the merge budget"
        );
    }

    // ── Spill trigger + size accounting ───────────────────────────────────

    #[test]
    fn stays_in_memory_below_budget_no_spill() {
        let mut map = SpillableRecordMap::with_config(mem_only_config());
        for i in 0..50 {
            map.insert(format!("k{i}"), record(&format!("k{i}"), i))
                .unwrap();
        }
        assert_eq!(map.len(), 50);
        assert!(!map.spill_fired(), "must not spill below budget");
        assert!(map.disk.is_none());
        // Size tracking is exact: sum of per-entry estimates.
        let expected: u64 = (0..50)
            .map(|i| {
                let k = format!("k{i}");
                entry_bytes(&k, &record(&k, i))
            })
            .sum();
        assert_eq!(map.true_retained_bytes(), expected);
    }

    // Exercises the on-disk spill tier, which only exists with the backend.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn spills_at_budget_boundary() {
        // Budget = exactly 2 entries' worth. After two inserts the running size
        // equals the budget, so `over_budget` (>=) is true and the 3rd spills.
        let one = entry_bytes("k0", &record("k0", 0));
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(one * 2));

        map.insert("k0".to_string(), record("k0", 0)).unwrap();
        map.insert("k1".to_string(), record("k1", 1)).unwrap();
        assert!(!map.spill_fired(), "first two entries fit in memory");
        assert_eq!(map.in_memory.len(), 2);

        // Now over budget → next NEW key spills.
        map.insert("k2".to_string(), record("k2", 2)).unwrap();
        assert!(map.spill_fired(), "third entry must spill");
        assert_eq!(map.in_memory.len(), 2, "existing entries stay in memory");
        assert_eq!(map.len(), 3, "all three are counted across tiers");
        assert!(map.contains_key("k2").unwrap());
    }

    /// Records read back exactly on both sides of a flush at `SPILL_BATCH_ROWS`.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn spill_flush_batches_round_trip_across_boundary() {
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(0));
        const N: i32 = 1024 + 200; // one full flush batch + a partial
        for i in 0..N {
            let key = format!("k{i}");
            map.insert(key.clone(), record(&key, i)).unwrap();
        }
        assert!(map.spill_fired(), "budget 0 spills everything to disk");
        assert_eq!(map.len(), N as usize, "all N entries counted across tiers");
        // Round-trip a sample spanning the 1024-row flush boundary.
        for i in [0, 1, 1023, 1024, 1025, N - 1] {
            let key = format!("k{i}");
            assert_eq!(
                tuple(&map.get(&key).unwrap().unwrap()),
                (key.clone(), i),
                "exact round-trip across the flush boundary at {i}"
            );
        }
    }

    /// A later flush with another schema keeps its own columns, and is not decoded against the
    /// first schema.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn spill_mismatched_schema_batch_round_trips_via_full_tag() {
        use arrow_array::Int64Array;
        use arrow_schema::{DataType, Field, Schema};

        let mut map = SpillableRecordMap::with_config(tiny_budget_config(0)); // budget 0 → all spill
        // Batch 1: 1024 records of the [key: Utf8, v: Int32] schema.
        for i in 0..SPILL_BATCH_ROWS as i32 {
            let key = format!("k{i}");
            map.insert(key.clone(), record(&key, i)).unwrap();
        }
        // Batch 2: one record with a DIFFERENT schema ([key: Utf8, v: Int64,
        // extra: Int32]).
        let alt_schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("v", DataType::Int64, true),
            Field::new("extra", DataType::Int32, true),
        ]));
        let alt_batch = RecordBatch::try_new(
            alt_schema,
            vec![
                Arc::new(StringArray::from(vec!["alt"])) as _,
                Arc::new(Int64Array::from(vec![99_i64])) as _,
                Arc::new(Int32Array::from(vec![42])) as _,
            ],
        )
        .unwrap();
        map.insert(
            "alt".to_string(),
            BufferedRecord::new_data("alt".to_string(), alt_batch, Some(OrderingValue::Long(99))),
        )
        .unwrap();
        assert!(map.spill_fired(), "budget 0 spills everything");

        // Drain, because `get` would return the staged record without encoding or decoding it.
        let drained: Vec<BufferedRecord> = map.drain_iter().collect::<Result<_>>().unwrap();
        assert_eq!(
            drained.len(),
            SPILL_BATCH_ROWS + 1,
            "all records drained across both flush batches"
        );
        let alt = drained
            .iter()
            .find(|r| r.record_key == "alt")
            .expect("'alt' record drained from disk");
        let b = alt.get_record().expect("data record");
        assert_eq!(
            b.num_columns(),
            3,
            "mismatched-schema batch kept its own 3 columns (via TAG_FULL), not the cached 2"
        );
        assert_eq!(
            b.column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "alt"
        );
        assert_eq!(
            b.column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            99
        );
        assert_eq!(
            b.column(2)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(0),
            42
        );
    }

    // ── Exact-data round-trip across tiers ────────────────────────────────

    // Exercises the on-disk spill tier, which only exists with the backend.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn get_returns_exact_data_from_both_tiers() {
        let one = entry_bytes("k0", &record("k0", 0));
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(one));
        map.insert("mem".to_string(), record("mem", 10)).unwrap();
        // over budget now
        map.insert("disk".to_string(), record("disk", 20)).unwrap();
        assert!(map.spill_fired());

        assert_eq!(
            tuple(&map.get("mem").unwrap().unwrap()),
            ("mem".to_string(), 10)
        );
        assert_eq!(
            tuple(&map.get("disk").unwrap().unwrap()),
            ("disk".to_string(), 20)
        );
        assert_eq!(
            map.get("disk").unwrap().unwrap().ordering_value,
            Some(OrderingValue::Long(20))
        );
        assert!(map.get("absent").unwrap().is_none());
    }

    // Exercises the on-disk spill tier, which only exists with the backend.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn spilled_delete_tombstone_round_trips() {
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(0));
        // budget 0 → everything spills.
        map.insert(
            "del".to_string(),
            BufferedRecord::new_delete("del".to_string(), Some(OrderingValue::Long(3))),
        )
        .unwrap();
        assert!(map.spill_fired());
        let back = map.get("del").unwrap().unwrap();
        assert!(back.is_delete(), "spilled tombstone reloads as a delete");
        assert_eq!(back.ordering_value, Some(OrderingValue::Long(3)));
    }

    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn spilled_delete_preserves_original_image() -> Result<()> {
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(0));
        let image = record("del", 3).get_record().unwrap();
        map.insert(
            "del".to_owned(),
            BufferedRecord::new_delete("del".to_owned(), Some(OrderingValue::Long(3)))
                .with_delete_image(image.clone()),
        )?;
        assert!(map.spill_fired());
        let mut drained = map.drain_iter();
        let row = drained.next().unwrap()?;
        assert_eq!(row.record_key, "del");
        assert!(row.is_delete());
        assert_eq!(row.delete_image(), Some(&image));
        assert_eq!(row.ordering_value, Some(OrderingValue::Long(3)));
        assert!(drained.next().is_none());
        Ok(())
    }

    // ── Iteration order: memory first, then disk ──────────────────────────

    // Exercises the on-disk spill tier, which only exists with the backend.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn drain_iter_yields_memory_then_disk_with_all_data() {
        let one = entry_bytes("k0", &record("k0", 0));
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(one * 2));
        map.insert("m0".to_string(), record("m0", 0)).unwrap();
        map.insert("m1".to_string(), record("m1", 1)).unwrap();
        // these spill
        map.insert("d0".to_string(), record("d0", 2)).unwrap();
        map.insert("d1".to_string(), record("d1", 3)).unwrap();
        assert!(map.spill_fired());

        let drained: Vec<BufferedRecord> = map.drain_iter().collect::<Result<Vec<_>>>().unwrap();
        assert_eq!(drained.len(), 4, "all entries drained");

        // First two must be the in-memory keys (order within a tier is
        // unspecified, but the mem tier precedes the disk tier).
        let first_two: std::collections::HashSet<String> =
            drained[..2].iter().map(|r| r.record_key.clone()).collect();
        assert_eq!(
            first_two,
            std::collections::HashSet::from(["m0".to_string(), "m1".to_string()]),
            "in-memory entries come first"
        );
        let last_two: std::collections::HashSet<String> =
            drained[2..].iter().map(|r| r.record_key.clone()).collect();
        assert_eq!(
            last_two,
            std::collections::HashSet::from(["d0".to_string(), "d1".to_string()]),
            "disk entries come after"
        );

        // Full-data check: every key resolves to its exact tuple.
        let mut got: Vec<(String, i32)> = drained.iter().map(tuple).collect();
        got.sort();
        assert_eq!(
            got,
            vec![
                ("d0".to_string(), 2),
                ("d1".to_string(), 3),
                ("m0".to_string(), 0),
                ("m1".to_string(), 1),
            ]
        );
    }

    // ── Remove across both tiers ──────────────────────────────────────────

    // Exercises the on-disk spill tier, which only exists with the backend.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn remove_across_tiers_decrements_and_absents() {
        let one = entry_bytes("k0", &record("k0", 0));
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(one));
        map.insert("mem".to_string(), record("mem", 1)).unwrap();
        map.insert("disk".to_string(), record("disk", 2)).unwrap();
        assert!(map.spill_fired());

        let size_before = map.true_retained_bytes();
        let removed_mem = map.remove("mem").unwrap().unwrap();
        assert_eq!(tuple(&removed_mem), ("mem".to_string(), 1));
        assert!(
            map.true_retained_bytes() < size_before,
            "removing an in-memory entry decrements the size estimate"
        );
        assert!(!map.contains_key("mem").unwrap());

        let removed_disk = map.remove("disk").unwrap().unwrap();
        assert_eq!(tuple(&removed_disk), ("disk".to_string(), 2));
        assert!(!map.contains_key("disk").unwrap());
        assert_eq!(map.len(), 0);

        // Removing absent keys is a clean None.
        assert!(map.remove("nope").unwrap().is_none());
    }

    // ── Overwrite semantics ───────────────────────────────────────────────

    #[test]
    fn overwriting_in_memory_key_updates_in_place() {
        let mut map = SpillableRecordMap::with_config(mem_only_config());
        map.insert("k".to_string(), record("k", 1)).unwrap();
        map.insert("k".to_string(), record("k", 2)).unwrap();
        assert_eq!(map.len(), 1);
        assert_eq!(tuple(&map.get("k").unwrap().unwrap()), ("k".to_string(), 2));
    }

    // Exercises the on-disk spill tier, which only exists with the backend.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn overwriting_spilled_key_updates_on_disk() {
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(0));
        map.insert("k".to_string(), record("k", 1)).unwrap();
        map.insert("k".to_string(), record("k", 2)).unwrap();
        assert!(map.spill_fired());
        assert_eq!(map.len(), 1, "overwrite must not double-count on disk");
        assert_eq!(tuple(&map.get("k").unwrap().unwrap()), ("k".to_string(), 2));
    }

    // ── Lifecycle: temp dir removed on drop ───────────────────────────────

    /// The merge fails with an error that names the feature, and does not outgrow its budget.
    #[cfg(not(feature = "spill-rocksdb"))]
    #[test]
    fn spilling_without_a_backend_fails_loudly() {
        // A zero budget puts the very first insert over the line.
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(0));
        let err = map
            .insert("k".to_string(), record("k", 1))
            .expect_err("a spill with no backend must fail");
        let msg = err.to_string();
        assert!(
            msg.contains("spill-rocksdb"),
            "the error must name the feature to rebuild with, got: {msg}"
        );
        assert!(
            msg.contains(CONFIG_MERGE_MAX_SIZE),
            "the error must name the budget the operator can raise instead, got: {msg}"
        );
        assert!(!map.spill_fired(), "no spill can have happened");
    }

    /// The spill directory only exists when there is a spill backend to create
    /// it, so this is about the RocksDB tier specifically.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn spill_dir_is_removed_on_drop() {
        let dir_path;
        {
            let mut map = SpillableRecordMap::with_config(tiny_budget_config(0));
            map.insert("k".to_string(), record("k", 1)).unwrap();
            dir_path = map.disk.as_ref().unwrap().dir_path().to_path_buf();
            assert!(dir_path.exists(), "spill dir exists while map is alive");
        }
        assert!(
            !dir_path.exists(),
            "spill dir must be removed on drop (RAII cleanup)"
        );
    }

    // ── Pinned-bytes accounting + evict-by-source-batch ───────────────────

    /// A wide multi-row source batch of `(k{base+i}, v=base+i)` rows, interned
    /// once. `base` lets callers mint batches with disjoint data.
    fn wide_batch_from(base: usize, num_rows: usize) -> Arc<RecordBatch> {
        let keys: Vec<String> = (0..num_rows).map(|i| format!("k{:06}", base + i)).collect();
        let key_refs: Vec<&str> = keys.iter().map(|s| s.as_str()).collect();
        let vs: Vec<i32> = (0..num_rows).map(|i| (base + i) as i32).collect();
        Arc::new(
            RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(StringArray::from(key_refs)) as _,
                    Arc::new(Int32Array::from(vs)) as _,
                ],
            )
            .unwrap(),
        )
    }

    /// A wide multi-row source batch of `(k{i}, v=i)` rows, interned once.
    fn wide_batch(num_rows: usize) -> Arc<RecordBatch> {
        wide_batch_from(0, num_rows)
    }

    /// The (data key, value) tuple a source row resolves to under `wide_batch_from`.
    fn row_data(base: usize, row: usize) -> (String, i32) {
        (format!("k{:06}", base + row), (base + row) as i32)
    }

    /// The footprint computed from scratch, as independent truth for `true_retained_bytes`.
    fn true_retained_from_scratch(map: &SpillableRecordMap) -> u64 {
        let mut seen: std::collections::HashSet<usize> = std::collections::HashSet::new();
        let mut pinned = 0u64;
        let mut owned_overhead = 0u64;
        for (key, r) in map.in_memory.iter() {
            owned_overhead += key.len() as u64 + ENTRY_OVERHEAD_BYTES;
            match &r.payload {
                RecordPayload::BatchRef { batch, .. } => {
                    if seen.insert(Arc::as_ptr(batch) as usize) {
                        pinned += batch.get_array_memory_size() as u64;
                    }
                }
                RecordPayload::Owned(b) => owned_overhead += b.get_array_memory_size() as u64,
                RecordPayload::Delete | RecordPayload::DeleteWithImage(_) => {}
            }
        }
        pinned + owned_overhead
    }

    /// The tracked footprint counts whole source batches, not a per-row share of them.
    #[test]
    fn detector_1_tracked_retained_bytes_matches_truth_for_shared_batches() {
        // Budget high enough that nothing spills/compacts — we are testing the
        // accounting invariant on the pure in-memory tier.
        let mut map = SpillableRecordMap::with_config(mem_only_config());

        const M: usize = 8; // distinct source batches
        const ROWS: usize = 1024; // rows per source batch
        const LIVE_PER_BATCH: usize = 4; // spread survivors (1 in 256 → very sparse)

        let mut sources: Vec<Arc<RecordBatch>> = Vec::new();
        for b in 0..M {
            let src = wide_batch(ROWS);
            // Insert LIVE_PER_BATCH spread rows from this batch under unique keys.
            for j in 0..LIVE_PER_BATCH {
                let row = j * (ROWS / LIVE_PER_BATCH);
                let key = format!("b{b}_r{row}");
                map.insert(
                    key.clone(),
                    BufferedRecord::new_batch_ref(key, src.clone(), row, None),
                )
                .unwrap();
            }
            sources.push(src);
        }
        assert_eq!(map.in_memory.len(), M * LIVE_PER_BATCH);
        assert_eq!(map.pinned_batch_count(), M, "all M batches pinned");

        // Drop our own strong refs so ONLY the map's BatchRefs pin the batches.
        drop(sources);

        let tracked = map.true_retained_bytes();
        let truth = true_retained_from_scratch(&map);
        assert_eq!(
            tracked, truth,
            "accounting must equal the true retained heap (distinct pinned \
             Arcs + owned/overhead). tracked={tracked} truth={truth}"
        );

        // And it must reflect WHOLE batches, not a per-row share. A per-row
        // accounting would have charged only LIVE_PER_BATCH/ROWS of each batch.
        let per_row_undercount: u64 = (LIVE_PER_BATCH as u64) * M as u64; // ~rows charged
        assert!(
            map.true_retained_bytes() > per_row_undercount * 100,
            "true retained must be the whole-batch heap, far above the per-row share"
        );
    }

    /// A sparse pinned batch over budget is compacted, with no spill.
    #[test]
    fn evict_compacts_sparse_pinned_batch_no_spill() {
        let src = wide_batch(2048);
        let one_batch_bytes = src.get_array_memory_size() as u64;
        // Budget below one full source batch → over budget once it is pinned, but
        // the survivors are sparse so compaction (not spill) reclaims it.
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(one_batch_bytes / 2));

        // 8 spread survivors out of 2048 rows (0.4% live → sparse).
        let mut expected: Vec<(String, i32)> = Vec::new();
        for j in 0..8 {
            let row = j * 256;
            let key = format!("s{row}");
            map.insert(
                key.clone(),
                BufferedRecord::new_batch_ref(key.clone(), src.clone(), row, None),
            )
            .unwrap();
            expected.push(row_data(0, row));
        }
        drop(src);
        expected.sort();

        assert!(
            !map.spill_fired(),
            "sparse pins must be compacted, never spilled (no IO)"
        );
        assert!(
            map.true_retained_bytes() <= map.max_in_memory_size,
            "after compaction the tracked heap is back under budget"
        );
        // Accounting still matches truth post-compaction.
        assert_eq!(map.true_retained_bytes(), true_retained_from_scratch(&map));

        // Full-data identity across the repoint.
        let mut got: Vec<(String, i32)> = map.in_memory.values().map(tuple).collect();
        got.sort();
        assert_eq!(
            got, expected,
            "compaction must preserve every survivor's data"
        );
    }

    /// Insert the given rows of `src` as `BatchRef`s and return the data they
    /// resolve to, sorted.
    fn insert_rows(
        map: &mut SpillableRecordMap,
        src: &Arc<RecordBatch>,
        rows: impl IntoIterator<Item = usize>,
    ) -> Vec<(String, i32)> {
        insert_rows_from(map, src, 0, rows)
    }

    /// [`insert_rows`] for a batch made by `wide_batch_from(base, _)`.
    fn insert_rows_from(
        map: &mut SpillableRecordMap,
        src: &Arc<RecordBatch>,
        base: usize,
        rows: impl IntoIterator<Item = usize>,
    ) -> Vec<(String, i32)> {
        let mut expected = Vec::new();
        for row in rows {
            let (key, v) = row_data(base, row);
            map.insert(
                key.clone(),
                BufferedRecord::new_batch_ref(key.clone(), src.clone(), row, None),
            )
            .unwrap();
            expected.push((key, v));
        }
        expected.sort();
        expected
    }

    fn sorted_data(map: &SpillableRecordMap) -> Vec<(String, i32)> {
        let mut data: Vec<_> = map.in_memory.values().map(tuple).collect();
        data.sort();
        data
    }

    /// The one source batch every `BatchRef` in the map points at.
    fn only_pinned_batch(map: &SpillableRecordMap) -> Arc<RecordBatch> {
        assert_eq!(map.pinned_batch_count(), 1);
        map.in_memory
            .values()
            .find_map(|r| match &r.payload {
                RecordPayload::BatchRef { batch, .. } => Some(batch.clone()),
                _ => None,
            })
            .expect("a BatchRef entry")
    }

    #[test]
    fn compact_sparse_batches_rewrites_a_sparse_batch() {
        let mut map = SpillableRecordMap::with_config(mem_only_config());
        let src = wide_batch(512);
        let expected = insert_rows(&mut map, &src, (0..512).step_by(32));
        drop(src);
        let before = map.true_retained_bytes();

        map.compact_sparse_batches(COMPACTION_LIVE_RATIO).unwrap();

        assert_eq!(only_pinned_batch(&map).num_rows(), expected.len());
        assert_eq!(sorted_data(&map), expected);
        assert!(map.true_retained_bytes() < before);
        assert_eq!(map.true_retained_bytes(), true_retained_from_scratch(&map));
    }

    #[test]
    fn compact_sparse_batches_leaves_a_batch_at_or_above_the_ratio() {
        for live_rows in [5, 8] {
            let mut map = SpillableRecordMap::with_config(mem_only_config());
            let src = wide_batch(10);
            let expected = insert_rows(&mut map, &src, 0..live_rows);

            map.compact_sparse_batches(0.5).unwrap();

            assert!(
                Arc::ptr_eq(&only_pinned_batch(&map), &src),
                "{live_rows} of 10 rows live"
            );
            assert_eq!(sorted_data(&map), expected);
        }
    }

    #[test]
    fn compact_sparse_batches_rewrites_only_the_sparse_batch() {
        let mut map = SpillableRecordMap::with_config(mem_only_config());
        let sparse = wide_batch(256);
        let dense = wide_batch_from(1000, 10);
        let mut expected = insert_rows(&mut map, &sparse, (0..256).step_by(64));
        expected.extend(insert_rows_from(&mut map, &dense, 1000, 0..10));

        map.compact_sparse_batches(COMPACTION_LIVE_RATIO).unwrap();

        assert_eq!(map.pinned_batch_count(), 2);
        for (key, record) in &map.in_memory {
            let RecordPayload::BatchRef { batch, .. } = &record.payload else {
                panic!("{key} is not a BatchRef");
            };
            if key.as_str() >= "k001000" {
                assert!(Arc::ptr_eq(batch, &dense), "{key} left the dense batch");
            } else {
                assert_eq!(batch.num_rows(), 4, "{key} is not in the compact batch");
            }
        }
        assert_eq!(sorted_data(&map), expected);
        assert_eq!(map.true_retained_bytes(), true_retained_from_scratch(&map));
    }

    #[test]
    fn compact_sparse_batches_second_pass_changes_nothing() {
        let mut map = SpillableRecordMap::with_config(mem_only_config());
        let expected = insert_rows(&mut map, &wide_batch(256), (0..256).step_by(64));

        map.compact_sparse_batches(COMPACTION_LIVE_RATIO).unwrap();
        let compacted = only_pinned_batch(&map);
        assert_eq!(compacted.num_rows(), expected.len());
        let retained = map.true_retained_bytes();
        map.compact_sparse_batches(COMPACTION_LIVE_RATIO).unwrap();

        assert!(Arc::ptr_eq(&only_pinned_batch(&map), &compacted));
        assert_eq!(map.true_retained_bytes(), retained);
        assert_eq!(sorted_data(&map), expected);
    }

    #[test]
    fn compact_sparse_batches_keeps_deletes_and_owned_records() {
        let mut map = SpillableRecordMap::with_config(mem_only_config());
        insert_rows(&mut map, &wide_batch(128), [0, 64]);
        map.insert("del".into(), BufferedRecord::new_delete("del".into(), None))
            .unwrap();
        map.insert("own".into(), record("own", 7)).unwrap();

        map.compact_sparse_batches(COMPACTION_LIVE_RATIO).unwrap();

        assert_eq!(only_pinned_batch(&map).num_rows(), 2);
        assert!(map.in_memory["del"].is_delete());
        let own = &map.in_memory["own"];
        assert!(matches!(own.payload, RecordPayload::Owned(_)));
        assert_eq!(tuple(own), ("own".to_string(), 7));
        assert_eq!(map.true_retained_bytes(), true_retained_from_scratch(&map));
    }

    #[test]
    fn compact_sparse_batches_does_not_change_the_drained_records() {
        let drain = |compact: bool| {
            let mut map = SpillableRecordMap::with_config(mem_only_config());
            insert_rows(&mut map, &wide_batch(512), (0..512).step_by(32));
            if compact {
                map.compact_sparse_batches(COMPACTION_LIVE_RATIO).unwrap();
            }
            map.drain_iter()
                .map(|r| tuple(&r.unwrap()))
                .collect::<Vec<_>>()
        };
        assert_eq!(drain(true), drain(false));
    }

    /// A dense pinned batch over budget is spilled.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn evict_spills_dense_pinned_batch_and_bounds_memory() {
        let src = wide_batch(256);
        let one_batch_bytes = src.get_array_memory_size() as u64;
        // Two source batches will be pinned; budget ~ one of them. The first
        // (fully live → dense) must spill so the second fits.
        let mut map = SpillableRecordMap::with_config(tiny_budget_config(one_batch_bytes + 1024));

        let mut expected: Vec<(String, i32)> = Vec::new();
        // Batch 1: all 256 rows live (dense).
        for row in 0..256 {
            let key = format!("a{row}");
            map.insert(
                key.clone(),
                BufferedRecord::new_batch_ref(key, src.clone(), row, None),
            )
            .unwrap();
            expected.push(row_data(0, row));
        }
        // Batch 2: disjoint data (base 1000), all 256 rows live → forces the
        // budget over, evicting batch 1.
        let src2 = wide_batch_from(1000, 256);
        for row in 0..256 {
            let key = format!("c{row}");
            map.insert(
                key.clone(),
                BufferedRecord::new_batch_ref(key, src2.clone(), row, None),
            )
            .unwrap();
            expected.push(row_data(1000, row));
        }
        drop(src);
        drop(src2);
        expected.sort();

        assert!(map.spill_fired(), "dense over-budget batch must spill");
        assert!(
            map.true_retained_bytes() <= map.max_in_memory_size,
            "true retained heap must be bounded by the budget after eviction: {} > {}",
            map.true_retained_bytes(),
            map.max_in_memory_size
        );

        // Full-data equivalence across both tiers (drain mem-then-disk).
        let mut got: Vec<(String, i32)> = map.drain_iter().map(|r| tuple(&r.unwrap())).collect();
        got.sort();
        assert_eq!(
            got, expected,
            "spilled + in-memory entries together reproduce all data byte-exact"
        );
    }

    /// A config with a huge soft budget (spill never triggered by the budget) but
    /// an explicit HARD peak cap — isolates the [`CONFIG_MAX_PEAK_MEMORY`] path.
    #[cfg(feature = "spill-rocksdb")]
    fn capped_config(max_peak: u64) -> SpillConfig {
        SpillConfig {
            max_in_memory_size: u64::MAX,
            spill_path: std::env::temp_dir(),
            diskmap_type: DiskMapType::RocksDb,
            max_peak_in_memory_size: Some(max_peak),
        }
    }

    /// The cap is met by spilling a dense batch, and is an error only when that cannot help.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn peak_cap_spills_to_stay_under_cap_without_error() {
        let src = wide_batch(256);
        let one_batch_bytes = src.get_array_memory_size() as u64;
        // Cap ~ one batch plus slack: the second (disjoint) batch pushes over the
        // cap, so eviction must spill one dense batch to get back under it.
        let mut map = SpillableRecordMap::with_config(capped_config(one_batch_bytes + 4096));

        let mut expected: Vec<(String, i32)> = Vec::new();
        for row in 0..256 {
            let key = format!("a{row}");
            map.insert(
                key.clone(),
                BufferedRecord::new_batch_ref(key, src.clone(), row, None),
            )
            .expect("under cap so far");
            expected.push(row_data(0, row));
        }
        let src2 = wide_batch_from(1000, 256);
        for row in 0..256 {
            let key = format!("c{row}");
            // These push over the cap; the map must SPILL (not error) to comply.
            map.insert(
                key.clone(),
                BufferedRecord::new_batch_ref(key, src2.clone(), row, None),
            )
            .expect("cap satisfied by spilling a dense batch, not an error");
            expected.push(row_data(1000, row));
        }
        drop(src);
        drop(src2);
        expected.sort();

        assert!(
            map.spill_fired(),
            "the cap must be met by spilling a dense batch to disk"
        );
        assert!(
            map.current_in_memory_bytes() <= one_batch_bytes + 4096,
            "the tracked footprint must be held at or below the hard cap: {} > {}",
            map.current_in_memory_bytes(),
            one_batch_bytes + 4096
        );

        let mut got: Vec<(String, i32)> = map.drain_iter().map(|r| tuple(&r.unwrap())).collect();
        got.sort();
        assert_eq!(
            got, expected,
            "spilling to satisfy the cap must preserve every row's data byte-exact"
        );
    }

    /// The budget decides what is evicted, never the resolved data.
    #[cfg(feature = "spill-rocksdb")]
    #[test]
    fn output_is_budget_invariant_across_unbounded_mid_tiny() {
        fn build(budget: u64) -> Vec<(String, i32)> {
            let mut map = SpillableRecordMap::with_config(tiny_budget_config(budget));
            // 4 disjoint source batches, spread survivors per batch.
            for b in 0..4 {
                let src = wide_batch_from(b * 10_000, 512);
                for j in 0..64 {
                    let row = j * 8;
                    let key = format!("b{b}_{row}");
                    map.insert(
                        key.clone(),
                        BufferedRecord::new_batch_ref(key, src.clone(), row, None),
                    )
                    .unwrap();
                }
            }
            let mut out: Vec<(String, i32)> =
                map.drain_iter().map(|r| tuple(&r.unwrap())).collect();
            out.sort();
            out
        }
        let unbounded = build(u64::MAX);
        let mid = build(wide_batch(512).get_array_memory_size() as u64);
        let tiny = build(4096);
        assert_eq!(unbounded.len(), 4 * 64);
        assert_eq!(
            unbounded, mid,
            "mid-budget eviction must not change the merged data"
        );
        assert_eq!(
            unbounded, tiny,
            "tiny-budget eviction must not change the merged data"
        );
    }
}
