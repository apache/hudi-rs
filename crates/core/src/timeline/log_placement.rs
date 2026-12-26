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

//! What placing the log files of archived delta commits reads, on timeline
//! layout 2: the plans of completed compactions and the LSM history's
//! completion times, and how a plan decides a log file's slice.
//!
//! See [`TimelineView::place_archived_log_files`].
//!
//! [`TimelineView::place_archived_log_files`]: crate::timeline::view::TimelineView::place_archived_log_files

use crate::Result;
use crate::error::CoreError;
use crate::file_group::FileGroup;
use crate::file_group::log_file::LogFile;
use crate::metadata::compaction::CompactionPlan;
use crate::metadata::rollback::RollbackMetadata;
use crate::storage::Storage;
use crate::storage::error::StorageError;
use crate::timeline::instant::Instant;
use crate::timeline::loader::TimelineLoader;
use crate::timeline::lsm_tree::{
    read_archived_completed_instants_in_any_file, read_archived_completion_times,
    read_archived_rolled_back_clustering_instants, read_version,
};
use crate::util::concurrency::{TIMELINE_READ_CONCURRENCY, bounded_in_order};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::str::FromStr;
use std::sync::Arc;

/// A compaction instant and the file group, by partition and file id, whose
/// operation in that compaction's plan is asked for.
pub(crate) type PlanKey = (String, String, String);

/// One operation of a compaction plan: the instant of the slice it compacted
/// and the names of the log files it folded into the new base file.
#[derive(Debug)]
pub(crate) struct CompactedSlice {
    base_instant: Option<String>,
    log_files: HashSet<String>,
}

/// What a compaction's plan says about one file group.
#[derive(Clone, Debug)]
pub(crate) enum PlanEntry {
    /// The plan is gone, as archival removes it once the compaction is in the
    /// history.
    Gone,
    /// The plan has no operation for the file group.
    NoOperation,
    Compacted(Arc<CompactedSlice>),
}

/// What placing log files of archived delta commits has read, for the file
/// groups and instants it asked about. None of it changes once written, so a
/// table handle keeps it across timeline reloads and shares it with its
/// clones.
#[derive(Debug, Default)]
pub(crate) struct LogPlacementCache {
    /// Never [`PlanEntry::Gone`], which the history decides instead.
    plans: std::sync::Mutex<HashMap<PlanKey, PlanEntry>>,
    /// Completion times by requested time; `None` for an instant the history
    /// does not hold.
    archived: tokio::sync::Mutex<HashMap<String, Option<String>>>,
    /// Per-instant rollback match results (`clustering` or `replacecommit`) in
    /// the LSM history, keyed by the manifest version they were read from.
    archived_rolled_back: tokio::sync::Mutex<Option<(i64, HashMap<String, bool>)>>,
    /// Per-instant completed presence across every LSM history file (ignoring
    /// file-name ranges), keyed by manifest version.
    archived_completed_any: tokio::sync::Mutex<Option<(i64, HashMap<String, bool>)>>,
}

impl LogPlacementCache {
    /// Keep only what the plans of `compactions` said, the ones a listing can
    /// still ask for, so the cache stays bounded by the active timeline.
    pub(crate) fn retain_plans(&self, compactions: &HashSet<String>) {
        self.plans
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|(instant, _, _), _| compactions.contains(instant));
    }

    #[cfg(test)]
    pub(crate) fn plan_instants(&self) -> Vec<String> {
        let instants: BTreeSet<String> = self
            .plans
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .map(|(instant, _, _)| instant.clone())
            .collect();
        instants.into_iter().collect()
    }
}

/// Reads, for one timeline listing, what placing log files of archived delta
/// commits needs, through the table handle's [`LogPlacementCache`].
#[derive(Clone, Debug)]
pub(crate) struct LogPlacementReader {
    storage: Arc<Storage>,
    active_loader: TimelineLoader,
    history_dir: String,
    /// Compactions completed on the active timeline: their plans are readable.
    completed_compactions: Arc<HashSet<String>>,
    /// Rollbacks completed on the active timeline.
    active_rollbacks: Vec<Instant>,
    /// Whether the archived timeline can be trusted to hold every completed
    /// instant (`hoodie.fail.on.timeline.archiving`, default `true`).
    trust_archived_history: bool,
    cache: Arc<LogPlacementCache>,
}

impl LogPlacementReader {
    pub(crate) fn new(
        storage: Arc<Storage>,
        active_loader: TimelineLoader,
        history_dir: String,
        completed_compactions: Arc<HashSet<String>>,
        active_rollbacks: Vec<Instant>,
        trust_archived_history: bool,
        cache: Arc<LogPlacementCache>,
    ) -> Self {
        Self {
            storage,
            active_loader,
            history_dir,
            completed_compactions,
            active_rollbacks,
            trust_archived_history,
            cache,
        }
    }

    /// Whether the archived timeline can be trusted to hold every completed
    /// instant (`hoodie.fail.on.timeline.archiving`).
    pub(crate) fn trust_archived_history(&self) -> bool {
        self.trust_archived_history
    }

    /// Subset of `targets` rolled back with action `clustering` or
    /// `replacecommit` by any completed rollback on the active or archived
    /// timeline, stopping once every target has a match.
    pub(crate) async fn rolled_back_clustering_instants(
        &self,
        targets: &HashSet<String>,
    ) -> Result<HashSet<String>> {
        if targets.is_empty() {
            return Ok(HashSet::new());
        }
        let mut matched = HashSet::new();
        for instant in &self.active_rollbacks {
            let bytes = match self.active_loader.load_instant_bytes(instant).await {
                Ok(bytes) => bytes,
                Err(CoreError::Storage(StorageError::ObjectStoreError(
                    object_store::Error::NotFound { .. },
                ))) => continue,
                Err(error) => return Err(error),
            };
            // A crash can leave an empty .rollback file on the active timeline.
            if bytes.is_empty() {
                continue;
            }
            let meta = RollbackMetadata::from_avro_bytes(&bytes)?;
            for rolled_back in meta.rolled_back_clustering_instants() {
                if targets.contains(rolled_back) {
                    matched.insert(rolled_back.to_string());
                }
            }
            if matched.len() == targets.len() {
                return Ok(matched);
            }
        }

        let remaining: HashSet<String> = targets
            .iter()
            .filter(|t| !matched.contains(*t))
            .cloned()
            .collect();
        if remaining.is_empty() {
            return Ok(matched);
        }
        let version = read_version(&self.storage, &self.history_dir).await?;
        let mut cache = self.cache.archived_rolled_back.lock().await;
        if cache.as_ref().is_some_and(|(v, _)| *v != version) {
            *cache = None;
        }
        let (_, cached) = cache.get_or_insert_with(|| (version, HashMap::new()));
        let mut uncached = HashSet::new();
        for instant in &remaining {
            match cached.get(instant) {
                Some(true) => {
                    matched.insert(instant.clone());
                }
                Some(false) => {}
                None => {
                    uncached.insert(instant.clone());
                }
            }
        }
        if !uncached.is_empty() {
            let archived = read_archived_rolled_back_clustering_instants(
                &self.storage,
                &self.history_dir,
                version,
                &uncached,
            )
            .await?;
            for instant in uncached {
                let found = archived.contains(&instant);
                cached.insert(instant.clone(), found);
                if found {
                    matched.insert(instant);
                }
            }
        }
        Ok(matched)
    }

    /// Subset of `requested` that has a completed entry in any LSM history file
    /// regardless of the file's name range, cached by manifest version.
    pub(crate) async fn archived_completed_in_any_file(
        &self,
        requested: &HashSet<String>,
    ) -> Result<HashSet<String>> {
        if requested.is_empty() {
            return Ok(HashSet::new());
        }
        let version = read_version(&self.storage, &self.history_dir).await?;
        let mut cache = self.cache.archived_completed_any.lock().await;
        if cache.as_ref().is_some_and(|(v, _)| *v != version) {
            *cache = None;
        }
        let (_, cached) = cache.get_or_insert_with(|| (version, HashMap::new()));
        let mut matched = HashSet::new();
        let mut uncached = HashSet::new();
        for instant in requested {
            match cached.get(instant) {
                Some(true) => {
                    matched.insert(instant.clone());
                }
                Some(false) => {}
                None => {
                    uncached.insert(instant.clone());
                }
            }
        }
        if !uncached.is_empty() {
            let found = read_archived_completed_instants_in_any_file(
                &self.storage,
                &self.history_dir,
                version,
                &uncached,
            )
            .await?;
            for instant in uncached {
                let present = found.contains(&instant);
                cached.insert(instant.clone(), present);
                if present {
                    matched.insert(instant);
                }
            }
        }
        Ok(matched)
    }

    /// Whether `instant` is a compaction completed on the active timeline.
    pub(crate) fn is_active_compaction(&self, instant: &str) -> bool {
        self.completed_compactions.contains(instant)
    }

    /// What the plans of compactions completed on the active timeline say
    /// about the file groups `keys` name: one read of each plan per table
    /// handle and file group.
    pub(crate) async fn plan_entries(
        &self,
        keys: &BTreeSet<PlanKey>,
    ) -> Result<HashMap<PlanKey, PlanEntry>> {
        let mut found = HashMap::new();
        let mut missing: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
        {
            let plans = self.cache.plans.lock().unwrap_or_else(|p| p.into_inner());
            for key in keys {
                match plans.get(key) {
                    Some(entry) => {
                        found.insert(key.clone(), entry.clone());
                    }
                    None => missing
                        .entry(key.0.clone())
                        .or_default()
                        .push((key.1.clone(), key.2.clone())),
                }
            }
        }
        let missing: Vec<(String, Vec<(String, String)>)> = missing.into_iter().collect();
        let loaded = bounded_in_order(
            &missing,
            TIMELINE_READ_CONCURRENCY,
            |(instant, file_groups)| self.read_plan_entries(instant, file_groups),
        )
        .await?;
        let mut plans = self.cache.plans.lock().unwrap_or_else(|p| p.into_inner());
        for ((instant, file_groups), entries) in missing.into_iter().zip(loaded) {
            for (index, (partition, file_id)) in file_groups.into_iter().enumerate() {
                let key = (instant.clone(), partition, file_id);
                let entry = match &entries {
                    Some(entries) => plans
                        .entry(key.clone())
                        .or_insert_with(|| entries[index].clone())
                        .clone(),
                    None => PlanEntry::Gone,
                };
                found.insert(key, entry);
            }
        }
        Ok(found)
    }

    /// The entries of `instant`'s plan for `file_groups`, in order; `None`
    /// when the plan is gone.
    async fn read_plan_entries(
        &self,
        instant: &str,
        file_groups: &[(String, String)],
    ) -> Result<Option<Vec<PlanEntry>>> {
        let requested = Instant::from_str(&format!("{instant}.compaction.requested"))?;
        let bytes = match self.active_loader.load_instant_bytes(&requested).await {
            Ok(bytes) => bytes,
            Err(CoreError::Storage(StorageError::ObjectStoreError(
                object_store::Error::NotFound { .. },
            ))) => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(Some(entries_of_plan(
            CompactionPlan::from_avro_bytes(&bytes)?,
            file_groups,
        )))
    }

    /// The completion times of the archived instants requested at `requested`,
    /// `None` for one the history does not hold. Only the history files whose
    /// range holds an instant not asked about before are read.
    pub(crate) async fn archived_completion_times(
        &self,
        requested: &BTreeSet<String>,
    ) -> Result<HashMap<String, Option<String>>> {
        let mut cache = self.cache.archived.lock().await;
        let missing: BTreeSet<String> = requested
            .iter()
            .filter(|instant| !cache.contains_key(*instant))
            .cloned()
            .collect();
        if !missing.is_empty() {
            let mut loaded = Box::pin(read_archived_completion_times(
                &self.storage,
                &self.history_dir,
                &missing,
            ))
            .await?;
            for instant in missing {
                let completion = loaded.remove(&instant);
                cache.insert(instant, completion);
            }
        }
        Ok(requested
            .iter()
            .map(|instant| (instant.clone(), cache.get(instant).cloned().flatten()))
            .collect())
    }
}

/// What `plan` says about each of `file_groups`, by partition and file id, in
/// order.
fn entries_of_plan(plan: CompactionPlan, file_groups: &[(String, String)]) -> Vec<PlanEntry> {
    let mut operations: HashMap<(String, String), CompactedSlice> = HashMap::new();
    for operation in plan.operations.unwrap_or_default() {
        let Some(file_id) = operation.file_id else {
            continue;
        };
        let log_files = operation
            .delta_file_paths
            .unwrap_or_default()
            .iter()
            .map(|path| path.rsplit('/').next().unwrap_or(path).to_string())
            .collect();
        operations.insert(
            (operation.partition_path.unwrap_or_default(), file_id),
            CompactedSlice {
                base_instant: operation.base_instant_time,
                log_files,
            },
        );
    }
    file_groups
        .iter()
        .map(|file_group| match operations.remove(file_group) {
            Some(compacted) => PlanEntry::Compacted(Arc::new(compacted)),
            None => PlanEntry::NoOperation,
        })
        .collect()
}

/// What the compaction plans of the slices after a log file say about it.
#[derive(Debug, PartialEq)]
pub(crate) enum PlanVerdict {
    /// The slice it belongs to; `None` leaves it where its requested time put
    /// it.
    Slice(Option<String>),
    /// This plan entry is needed to decide.
    Read(PlanKey),
    /// Only the log file's completion time can place it.
    History,
}

/// Where the compaction plans of the slices with a base file after
/// `log_file` place it, walking them in order.
///
/// A plan compacts the slice before its base and lists that slice's log files
/// that completed before the compaction was requested
/// (`BaseHoodieCompactionPlanGenerator`), so a log file it does not list
/// completed later and belongs to its slice or a later one. That holds only
/// while each plan compacted the slice the walk is at: a slice that is no
/// longer listed, such as one the cleaner removed while it kept an older one,
/// breaks the chain, and the history decides. So does a base that did not come
/// from a compaction still on the active timeline.
pub(crate) fn slice_by_compaction_plans(
    file_group: &FileGroup,
    log_file: &LogFile,
    plans: &HashMap<PlanKey, PlanEntry>,
    is_active_compaction: impl Fn(&str) -> bool,
) -> PlanVerdict {
    let Some(mut at) = file_group.slice_starting_by(&log_file.delta_commit_time) else {
        return PlanVerdict::History;
    };
    let name = log_file.file_name();
    let mut slice = None;
    for instant in file_group.base_instants_after(&log_file.delta_commit_time) {
        if !is_active_compaction(instant) {
            return PlanVerdict::History;
        }
        let key = (
            instant.to_string(),
            file_group.partition_path.clone(),
            file_group.file_id.clone(),
        );
        let compacted = match plans.get(&key) {
            None => return PlanVerdict::Read(key),
            Some(PlanEntry::Compacted(compacted)) => compacted,
            Some(PlanEntry::Gone | PlanEntry::NoOperation) => return PlanVerdict::History,
        };
        if compacted.base_instant.as_deref() != Some(at) {
            return PlanVerdict::History;
        }
        if compacted.log_files.contains(&name) {
            break;
        }
        slice = Some(instant.to_string());
        at = instant;
    }
    PlanVerdict::Slice(slice)
}

#[cfg(test)]
mod tests {
    use super::*;

    const FILE_ID: &str = "7483a08a-02f1-4510-bc1d-1317924f4189-0";
    const PARTITION: &str = "city=sf";

    fn instant(millis: u32) -> String {
        format!("20260101000000{millis:03}")
    }

    fn log_file(millis: u32) -> LogFile {
        LogFile::from_str(&format!(".{FILE_ID}_{}.log.1_0-16-23", instant(millis))).unwrap()
    }

    fn compacted(base: u32, log_files: &[u32]) -> PlanEntry {
        PlanEntry::Compacted(Arc::new(CompactedSlice {
            base_instant: Some(instant(base)),
            log_files: log_files
                .iter()
                .map(|millis| log_file(*millis).file_name())
                .collect(),
        }))
    }

    fn key(millis: u32) -> PlanKey {
        (instant(millis), PARTITION.to_string(), FILE_ID.to_string())
    }

    /// A plan's operations are told apart by partition and file id, as the
    /// file groups of a bucket index share file ids across partitions.
    #[test]
    fn test_entries_of_plan_by_partition_and_file_id() {
        use crate::metadata::compaction::CompactionOperation;
        let operation = |partition: &str, base: u32, log_files: &[u32]| CompactionOperation {
            base_instant_time: Some(instant(base)),
            delta_file_paths: Some(
                log_files
                    .iter()
                    .map(|millis| format!("{partition}/{}", log_file(*millis).file_name()))
                    .collect(),
            ),
            file_id: Some(FILE_ID.to_string()),
            partition_path: Some(partition.to_string()),
            ..Default::default()
        };
        let plan = CompactionPlan {
            operations: Some(vec![
                operation("city=ny", 300, &[]),
                operation(PARTITION, 100, &[200]),
            ]),
            ..Default::default()
        };
        let file_group = |partition: &str| (partition.to_string(), FILE_ID.to_string());
        let entries = entries_of_plan(
            plan,
            &[
                file_group(PARTITION),
                file_group("city=ny"),
                file_group("city=la"),
            ],
        );
        let compacted = |entry: &PlanEntry| match entry {
            PlanEntry::Compacted(compacted) => {
                let mut log_files: Vec<String> = compacted.log_files.iter().cloned().collect();
                log_files.sort();
                Some((compacted.base_instant.clone().unwrap(), log_files))
            }
            _ => None,
        };
        assert_eq!(
            compacted(&entries[0]),
            Some((instant(100), vec![log_file(200).file_name()])),
            "log file paths are kept by name"
        );
        assert_eq!(compacted(&entries[1]), Some((instant(300), vec![])));
        assert!(matches!(entries[2], PlanEntry::NoOperation));
    }

    /// The plans of the slices after an archived log file at 200, in a file
    /// group with base files at 100, 300 and 500, decide its slice only while
    /// each compacted the slice the walk is at and names the file group.
    #[test]
    fn test_slice_by_compaction_plans() {
        let mut file_group = FileGroup::new(FILE_ID.to_string(), PARTITION.to_string());
        for millis in [100, 300, 500] {
            file_group
                .add_base_file_from_name(&format!("{FILE_ID}_0-7-24_{}.parquet", instant(millis)))
                .unwrap();
        }
        file_group.add_log_files([log_file(200)]).unwrap();
        let verdict = |plans: Vec<(u32, PlanEntry)>, active: &[u32]| {
            let plans = plans
                .into_iter()
                .map(|(millis, entry)| (key(millis), entry))
                .collect();
            let active: HashSet<String> = active.iter().map(|millis| instant(*millis)).collect();
            slice_by_compaction_plans(&file_group, &log_file(200), &plans, |i| active.contains(i))
        };
        let both = [300, 500];

        assert_eq!(verdict(vec![], &both), PlanVerdict::Read(key(300)));
        let same_file_id_elsewhere = HashMap::from([(
            (instant(300), "city=ny".to_string(), FILE_ID.to_string()),
            compacted(100, &[200]),
        )]);
        assert_eq!(
            slice_by_compaction_plans(&file_group, &log_file(200), &same_file_id_elsewhere, |_| {
                true
            }),
            PlanVerdict::Read(key(300)),
            "another partition's file group of the same id"
        );
        assert_eq!(
            verdict(vec![(300, compacted(100, &[200]))], &both),
            PlanVerdict::Slice(None),
            "listed by the first plan"
        );
        assert_eq!(
            verdict(vec![(300, compacted(100, &[]))], &both),
            PlanVerdict::Read(key(500))
        );
        assert_eq!(
            verdict(
                vec![(300, compacted(100, &[])), (500, compacted(300, &[200]))],
                &both
            ),
            PlanVerdict::Slice(Some(instant(300))),
            "listed by the second plan"
        );
        assert_eq!(
            verdict(
                vec![(300, compacted(100, &[])), (500, compacted(300, &[]))],
                &both
            ),
            PlanVerdict::Slice(Some(instant(500)))
        );

        for (plans, why) in [
            (
                vec![(300, compacted(250, &[]))],
                "a plan of a slice not listed",
            ),
            (
                vec![(300, compacted(100, &[])), (500, compacted(400, &[]))],
                "a later plan of a slice not listed",
            ),
            (vec![(300, PlanEntry::NoOperation)], "no operation"),
            (vec![(300, PlanEntry::Gone)], "a plan gone"),
        ] {
            assert_eq!(verdict(plans, &both), PlanVerdict::History, "{why}");
        }
        assert_eq!(
            verdict(vec![], &[500]),
            PlanVerdict::History,
            "a base not from an active compaction"
        );
    }

    #[tokio::test]
    async fn test_archived_rolled_back_clustering_instants_uses_cache() {
        use crate::config::HudiConfigs;
        use crate::config::table::HudiTableConfig::{
            BasePath, TimelineHistoryPath, TimelineLayoutVersion, TimelinePath,
        };
        use crate::metadata::rollback::{HoodieInstantInfo, HoodieRollbackMetadata};
        use crate::timeline::lsm_tree::lsm_instant_schema;
        use arrow_array::{ArrayRef, BinaryArray, Int32Array, RecordBatch, StringArray};
        use parquet::arrow::ArrowWriter;
        use std::sync::Arc;
        use url::Url;

        const MATCHED: &str = "20240101000000000";
        const UNMATCHED: &str = "20240102000000000";
        const RB_INSTANT: &str = "20240103000000000";

        let dir = tempfile::tempdir().unwrap();
        let history_dir = dir.path().join(".hoodie/timeline/history");
        std::fs::create_dir_all(&history_dir).unwrap();

        let rb_bytes = HoodieRollbackMetadata {
            start_rollback_time: RB_INSTANT.to_string(),
            instants_rollback: vec![HoodieInstantInfo {
                commit_time: MATCHED.to_string(),
                action: "clustering".to_string(),
            }],
            ..Default::default()
        }
        .to_avro_bytes()
        .unwrap();
        let schema = lsm_instant_schema();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![RB_INSTANT])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("20240103000001000")])),
                Arc::new(StringArray::from(vec!["rollback"])),
                Arc::new(BinaryArray::from(vec![Some(rb_bytes.as_slice())])),
                Arc::new(BinaryArray::from(vec![None::<&[u8]>])),
                Arc::new(Int32Array::from(vec![2])),
            ],
        )
        .unwrap();
        let lsm_name = format!("{MATCHED}_{RB_INSTANT}_0.parquet");
        let mut lsm_buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut lsm_buf, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let lsm_len = lsm_buf.len() as i64;
        std::fs::write(history_dir.join(&lsm_name), &lsm_buf).unwrap();
        std::fs::write(history_dir.join("_version_"), "1").unwrap();
        std::fs::write(
            history_dir.join("manifest_1"),
            format!(r#"{{"files":[{{"fileName":"{lsm_name}","fileLen":{lsm_len}}}]}}"#),
        )
        .unwrap();

        let base_url = Url::from_directory_path(dir.path()).unwrap();
        let hudi_configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), base_url.as_str()),
            (TimelineLayoutVersion.as_ref(), "2"),
            (TimelinePath.as_ref(), "timeline"),
            (TimelineHistoryPath.as_ref(), "history"),
        ]));
        let storage = Storage::new(Arc::new(HashMap::new()), hudi_configs.clone()).unwrap();
        let loader = TimelineLoader::new_layout_two_active(hudi_configs, storage.clone());
        let cache = Arc::new(LogPlacementCache::default());
        let reader = LogPlacementReader::new(
            storage,
            loader,
            ".hoodie/timeline/history".to_string(),
            Arc::new(HashSet::new()),
            Vec::new(),
            true,
            cache,
        );

        let targets = HashSet::from([MATCHED.to_string(), UNMATCHED.to_string()]);
        let expected = HashSet::from([MATCHED.to_string()]);
        assert_eq!(
            reader
                .rolled_back_clustering_instants(&targets)
                .await
                .unwrap(),
            expected
        );
        // Remove the history parquet file so a second call can only succeed from cache.
        std::fs::remove_file(history_dir.join(&lsm_name)).unwrap();
        assert_eq!(
            reader
                .rolled_back_clustering_instants(&targets)
                .await
                .unwrap(),
            expected
        );
    }
}
