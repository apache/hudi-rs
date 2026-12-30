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

//! Building a [`CompactionSnapshot`] from a table.

use std::collections::{BTreeMap, HashMap, HashSet};

use super::{
    CompactionScheduleConfig, CompactionSnapshot, IncrementalInputs, SnapshotInstant,
    plan_compaction,
};
use crate::Result;
use crate::config::table::HudiTableConfig;
use crate::error::CoreError;
use crate::metadata::clustering::ClusteringPlan;
use crate::metadata::commit::{HoodieCommitMetadata, HoodieWriteStat};
use crate::metadata::compaction::CompactionPlan;
use crate::metadata::replace_commit::{
    HoodieReplaceCommitMetadata, HoodieRequestedReplaceMetadata,
};
use crate::storage::Storage;
use crate::table::ReadOptions;
use crate::table::Table;
use crate::write::append::{generate_instant_time, is_layout_two, timeline_dir};

/// The actions a compaction plan reads from the timeline.
const PLANNED_ACTIONS: [&str; 5] = [
    "commit",
    "deltacommit",
    "replacecommit",
    "clustering",
    "compaction",
];

/// A timeline file name's instant: `(requested time, action, completed,
/// completion time)`. Layout 2 names a completed instant
/// `<requested>_<completed>.<action>`, layout 1 `<requested>.<action>`; a
/// pending one is `<requested>.<action>.requested|inflight` on both.
fn parse_timeline_file(name: &str) -> Option<(String, String, bool, Option<String>)> {
    let requested: String = name.chars().take_while(char::is_ascii_digit).collect();
    if requested.is_empty() {
        return None;
    }
    let rest = &name[requested.len()..];
    let (completion, rest) = match rest.strip_prefix('_') {
        Some(after) => {
            let completion: String = after.chars().take_while(char::is_ascii_digit).collect();
            let rest = &after[completion.len()..];
            (Some(completion), rest)
        }
        None => (None, rest),
    };
    let rest = rest.strip_prefix('.')?;
    let (action, completed) = match rest.rsplit_once('.') {
        Some((action, "requested" | "inflight")) => (action, false),
        // Layout 1 copy-on-write inflight files carry no action.
        None if rest == "inflight" => ("commit", false),
        _ => (rest, true),
    };
    PLANNED_ACTIONS
        .contains(&action)
        .then(|| (requested, action.to_string(), completed, completion))
}

/// Each instant in its latest state, ordered by requested time.
fn instants_from_listing(names: &[String]) -> Vec<SnapshotInstant> {
    let mut latest: BTreeMap<String, SnapshotInstant> = BTreeMap::new();
    for name in names {
        let Some((requested_time, action, completed, completion_time)) = parse_timeline_file(name)
        else {
            continue;
        };
        let instant = SnapshotInstant {
            requested_time: requested_time.clone(),
            action,
            completed,
            completion_time: completion_time.filter(|_| completed),
        };
        match latest.get(&requested_time) {
            Some(existing) if existing.completed || !instant.completed => {}
            _ => {
                latest.insert(requested_time, instant);
            }
        }
    }
    latest.into_values().collect()
}

/// The completed file of `instant` on the timeline, as listed.
fn completed_file_name(instant: &SnapshotInstant) -> String {
    match &instant.completion_time {
        Some(completion) => format!("{}_{completion}.{}", instant.requested_time, instant.action),
        None => format!("{}.{}", instant.requested_time, instant.action),
    }
}

async fn read_plan(storage: &Storage, dir: &str, requested_time: &str) -> Result<CompactionPlan> {
    let bytes = storage
        .get_file_data(&format!("{dir}/{requested_time}.compaction.requested"))
        .await?;
    CompactionPlan::from_avro_bytes(&bytes)
}

/// `(partition path, file id)` of the file groups a clustering plan's input
/// groups read.
fn clustering_file_groups(plan: &ClusteringPlan) -> Vec<(String, String)> {
    plan.input_groups
        .iter()
        .flatten()
        .flat_map(|group| group.slices.iter().flatten())
        .filter_map(|slice| Some((slice.partition_path.clone()?, slice.file_id.clone()?)))
        .collect()
}

/// Java `ClusteringUtils#getAllFileGroupsInPendingClusteringPlans`: a pending
/// `clustering` (layout 2) or `replacecommit` (layout 1) instant whose
/// requested file records a `CLUSTER` operation. An empty requested file, as
/// an insert overwrite may leave, reads none; one that does not parse is an
/// error, as in Java's `getClusteringPlan`.
async fn pending_clustering_file_groups(
    storage: &Storage,
    dir: &str,
    instant: &SnapshotInstant,
) -> Result<Vec<(String, String)>> {
    let path = format!(
        "{dir}/{}.{}.requested",
        instant.requested_time, instant.action
    );
    let bytes = storage.get_file_data(&path).await?;
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let metadata = HoodieRequestedReplaceMetadata::from_avro_bytes(&bytes).map_err(|e| {
        CoreError::Timeline(format!("cannot read the clustering plan in '{path}': {e}"))
    })?;
    if metadata.operation_type.as_deref() != Some("CLUSTER") {
        return Ok(Vec::new());
    }
    Ok(metadata
        .clustering_plan
        .map(|plan| clustering_file_groups(&plan))
        .unwrap_or_default())
}

fn stat_partitions<'a>(
    stats: impl Iterator<Item = (&'a String, &'a HoodieWriteStat)>,
) -> Vec<String> {
    stats
        .map(|(partition, stat)| {
            stat.partition_path
                .clone()
                .unwrap_or_else(|| partition.clone())
        })
        .collect()
}

/// Partition paths in a completed instant's write stats (Java
/// `HoodieWriteStat#getPartitionPath`).
async fn partitions_written(
    storage: &Storage,
    dir: &str,
    instant: &SnapshotInstant,
    layout_two: bool,
) -> Result<Vec<String>> {
    let bytes = storage
        .get_file_data(&format!("{dir}/{}", completed_file_name(instant)))
        .await?;
    if instant.action == "replacecommit" {
        let metadata = if layout_two {
            HoodieReplaceCommitMetadata::from_avro_bytes(&bytes)?
        } else {
            HoodieReplaceCommitMetadata::from_json_bytes(&bytes)?
        };
        let stats = metadata
            .partition_to_write_stats
            .iter()
            .flatten()
            .flat_map(|(partition, stats)| stats.iter().map(move |stat| (partition, stat)));
        return Ok(stat_partitions(stats));
    }
    let metadata = if layout_two {
        HoodieCommitMetadata::from_avro_bytes(&bytes)?
    } else {
        HoodieCommitMetadata::from_json_bytes(&bytes)?
    };
    Ok(stat_partitions(metadata.iter_write_stats()))
}

/// The inputs of the incremental partitions, or `None` when one of them
/// cannot be read: Java's `getPartitions` then falls back to every partition.
async fn incremental_inputs(
    storage: &Storage,
    dir: &str,
    instants: &[SnapshotInstant],
    layout_two: bool,
    instant_time: &str,
) -> Option<IncrementalInputs> {
    let last_compaction = instants
        .iter()
        .rev()
        .find(|instant| instant.completed && instant.action == "commit")?;
    let since = last_compaction.requested_time.as_str();
    let missing = read_plan(storage, dir, since)
        .await
        .ok()?
        .missing_schedule_partitions
        .unwrap_or_default();
    let mut written = HashMap::new();
    for instant in instants.iter().filter(|instant| {
        instant.completed
            && matches!(instant.action.as_str(), "deltacommit" | "replacecommit")
            && instant.completed_at() >= since
            && instant.completed_at() < instant_time
    }) {
        let partitions = partitions_written(storage, dir, instant, layout_two)
            .await
            .ok()?;
        written.insert(instant.requested_time.clone(), partitions);
    }
    Some(IncrementalInputs {
        partitions_written: written,
        last_compaction_missing_partitions: missing,
    })
}

impl CompactionSnapshot {
    /// The table's state as compaction planning reads it: the active
    /// timeline listed now, and the latest file slices of that listing.
    ///
    /// One listing gives both, so what another writer requests or completes
    /// meanwhile changes neither the pending file groups nor the slices. On
    /// timeline layout 1 a log is placed by the base instant in its name, so one
    /// appended after the listing can still enter a slice, as with Java's
    /// name-based filter. The plan can be out of date by the time it is stored, so a caller that
    /// schedules it holds the table lock from before this call until its
    /// requested file is stored.
    pub(crate) async fn from_table(table: &mut Table, instant_time: &str) -> Result<Self> {
        if !table.is_mor() {
            return Err(CoreError::Unsupported(format!(
                "compaction applies to MERGE_ON_READ tables; '{}' is {}",
                table.table_name(),
                table.table_type()
            )));
        }
        let table_version: isize = table
            .hudi_configs
            .get(HudiTableConfig::TableVersion)?
            .into();
        let layout_two = is_layout_two(table);
        let storage = table.file_system_view.storage.clone();
        let dir = timeline_dir(table);
        let listed = table.timeline.list_active_timeline().await?;
        let names: Vec<String> = listed.files.iter().map(|file| file.name.clone()).collect();
        let instants = instants_from_listing(&names);

        table
            .timeline
            .reload_completed_commits_from(Some(listed))
            .await?;
        table.clear_read_caches();
        let file_slices = table.plan_file_slices(&ReadOptions::new()).await?;

        let mut pending_file_groups = HashSet::new();
        for instant in instants.iter().filter(|instant| !instant.completed) {
            match instant.action.as_str() {
                "compaction" => {
                    let plan = read_plan(&storage, &dir, &instant.requested_time).await?;
                    pending_file_groups.extend(plan.operations.into_iter().flatten().filter_map(
                        |operation| Some((operation.partition_path?, operation.file_id?)),
                    ));
                }
                "clustering" | "replacecommit" => pending_file_groups
                    .extend(pending_clustering_file_groups(&storage, &dir, instant).await?),
                _ => {}
            }
        }
        let incremental =
            incremental_inputs(&storage, &dir, &instants, layout_two, instant_time).await;
        Ok(Self {
            table_version,
            instants,
            file_slices,
            pending_file_groups,
            incremental,
        })
    }
}

impl Table {
    /// The compaction plan Java would schedule for this merge-on-read table
    /// now, without writing it: `None` when Java would schedule nothing.
    ///
    /// The plan follows Java's `ScheduleCompactionActionExecutor` with the
    /// table's options: the trigger (`hoodie.compact.inline.trigger.strategy`,
    /// `hoodie.compact.inline.max.delta.commits`,
    /// `hoodie.compact.inline.max.delta.seconds`), incremental partitions
    /// (`hoodie.table.services.incremental.enabled`), file groups under a
    /// pending compaction or clustering left out, and the strategy
    /// (`hoodie.compaction.strategy`: `LogFileSizeBasedCompactionStrategy`,
    /// the default, `LogFileNumBasedCompactionStrategy`,
    /// `BoundedIOCompactionStrategy` or `UnBoundedCompactionStrategy`, with
    /// `hoodie.compaction.target.io` and the log file thresholds). Serialize
    /// it with [`CompactionPlan::to_avro_bytes`] for the bytes of a
    /// `.compaction.requested` instant.
    ///
    /// `instant_time` is the compaction instant to plan for; `None` mints one
    /// in the table's timeline timezone. This reloads the table's timeline.
    ///
    /// # Errors
    ///
    /// [`CoreError::Unsupported`] on a copy-on-write table, for an
    /// unsupported trigger or strategy, and for a METADATA_ONLY bootstrap
    /// skeleton; [`CoreError::InvalidValue`] for an option that does not
    /// parse; [`CoreError::FileGroup`] for a file whose size is not known;
    /// [`CoreError::TimestampParsingError`] for an instant time a time
    /// trigger cannot read; and errors reading the timeline, a pending
    /// compaction or clustering plan, or the file slices.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # async fn example() -> hudi_core::error::Result<()> {
    /// use hudi_core::table::Table;
    ///
    /// let mut table = Table::new("/tmp/hudi_mor_table").await?;
    /// if let Some(plan) = table.plan_compaction(None).await? {
    ///     for operation in plan.operations.unwrap_or_default() {
    ///         println!("{:?} {:?}", operation.partition_path, operation.file_id);
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn plan_compaction(
        &mut self,
        instant_time: Option<&str>,
    ) -> Result<Option<CompactionPlan>> {
        let config = CompactionScheduleConfig::from_options(&self.hudi_configs.as_options())?;
        let instant_time = match instant_time {
            Some(instant_time) => instant_time.to_string(),
            None => {
                generate_instant_time(&crate::write::metadata::timeline_timezone(
                    &self.hudi_configs,
                ))
                .await
            }
        };
        let snapshot = CompactionSnapshot::from_table(self, &instant_time).await?;
        plan_compaction(&snapshot, &instant_time, &config, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::config::table::TableTypeValue;
    use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn batch(rows: &[(&str, &str, i64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("ts", DataType::Int64, false),
        ]));
        let column = |f: for<'a> fn(&'a (&'a str, &'a str, i64)) -> &'a str| -> ArrayRef {
            Arc::new(StringArray::from(rows.iter().map(f).collect::<Vec<_>>()))
        };
        RecordBatch::try_new(
            schema,
            vec![
                column(|r| r.0),
                column(|r| r.1),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    fn planned_groups(plan: &CompactionPlan) -> Vec<(String, usize)> {
        let mut groups: Vec<(String, usize)> = plan
            .operations
            .iter()
            .flatten()
            .map(|op| {
                (
                    op.partition_path.clone().unwrap(),
                    op.delta_file_paths.as_ref().map_or(0, Vec::len),
                )
            })
            .collect();
        groups.sort();
        groups
    }

    /// On a table this crate wrote: the plan covers both partitions before
    /// any compaction, only the partition written since after one, and
    /// leaves out a group under a pending plan.
    #[tokio::test]
    async fn test_plan_compaction_on_a_written_table() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_option("hoodie.compact.inline.max.delta.commits", "2")
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[("a", "sf", 1), ("b", "ny", 1)])])
            .await
            .unwrap();
        assert_eq!(table.plan_compaction(None).await.unwrap(), None);
        table
            .upsert([batch(&[("a", "sf", 2), ("b", "ny", 2)])])
            .await
            .unwrap();
        let plan = table.plan_compaction(None).await.unwrap().unwrap();
        assert_eq!(
            planned_groups(&plan),
            [("city=ny".to_string(), 1), ("city=sf".to_string(), 1)]
        );
        // The plan reads back from the bytes of a requested instant.
        let bytes = plan.to_avro_bytes().unwrap();
        assert_eq!(CompactionPlan::from_avro_bytes(&bytes).unwrap(), plan);

        table.compact().await.unwrap();
        for ts in [3, 4] {
            table.upsert([batch(&[("a", "sf", ts)])]).await.unwrap();
        }
        let plan = table.plan_compaction(None).await.unwrap().unwrap();
        assert_eq!(planned_groups(&plan), [("city=sf".to_string(), 2)]);

        // A pending plan's file group is left out.
        let pending = "20990101000000000";
        let storage = table.file_system_view.storage.clone();
        storage
            .put_file(
                &format!("{}/{pending}.compaction.requested", timeline_dir(&table)),
                plan.to_avro_bytes().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(table.plan_compaction(None).await.unwrap(), None);
        storage
            .delete_file(&format!(
                "{}/{pending}.compaction.requested",
                timeline_dir(&table)
            ))
            .await
            .unwrap();

        // An empty requested clustering file reads no file group; one that
        // does not parse fails the plan, as in Java.
        let clustering = format!("{}/{pending}.clustering.requested", timeline_dir(&table));
        storage.put_file(&clustering, Vec::new()).await.unwrap();
        assert!(table.plan_compaction(None).await.unwrap().is_some());
        storage
            .put_file(&clustering, b"not avro".to_vec())
            .await
            .unwrap();
        assert!(matches!(
            table.plan_compaction(None).await,
            Err(CoreError::Timeline(_))
        ));
    }

    /// A compaction requested and a delta commit completed right after the
    /// planner lists the timeline are in neither the pending set nor the
    /// slices: the plan is the one of the table as listed. The next plan
    /// leaves the requested file group out.
    #[tokio::test]
    async fn test_plan_compaction_reads_one_listing_while_another_writer_moves_on() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap().to_string();
        let mut table = Table::create(&uri)
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_metadata_table_enabled(false)
            .with_option("hoodie.compact.inline.max.delta.commits", "2")
            .create()
            .await
            .unwrap();
        for ts in [1, 2] {
            table.upsert([batch(&[("a", "sf", ts)])]).await.unwrap();
        }
        let at = "20990101000000000";
        let options = [("hoodie.compact.inline.max.delta.commits", "2")];
        let mut other = Table::new_with_options(&uri, options).await.unwrap();
        let listed_plan = other.plan_compaction(Some(at)).await.unwrap().unwrap();
        assert_eq!(planned_groups(&listed_plan), [("city=sf".to_string(), 1)]);

        // Counts the planner's LISTs once it starts; the second is the first
        // after its timeline listing.
        let lists = Arc::new(std::sync::Mutex::new(None));
        let requested = listed_plan.to_avro_bytes().unwrap();
        let store = crate::storage::fault::BeforeRequestStore::before_list(
            Arc::new(object_store::local::LocalFileSystem::new()),
            {
                let lists = lists.clone();
                move |_| match lists.lock().unwrap().as_mut() {
                    Some(count) => {
                        *count += 1;
                        *count == 2
                    }
                    None => false,
                }
            },
            Box::pin(async move {
                let instant = generate_instant_time("local").await;
                let path = format!("{}/{instant}.compaction.requested", timeline_dir(&other));
                let storage = other.file_system_view.storage.clone();
                storage.put_file(&path, requested).await.unwrap();
                other.upsert([batch(&[("a", "sf", 3)])]).await.unwrap();
            }),
        );
        let mut planner = crate::table::builder::TableBuilder::from_base_uri(&uri)
            .with_options(options)
            .with_object_store(store.clone())
            .build()
            .await
            .unwrap();
        *lists.lock().unwrap() = Some(0);
        let plan = planner.plan_compaction(Some(at)).await.unwrap();
        assert!(!store.is_armed());
        assert_eq!(plan, Some(listed_plan));

        assert_eq!(planner.plan_compaction(Some(at)).await.unwrap(), None);
    }

    #[test]
    fn test_parse_timeline_file_reads_every_state_of_both_layouts() {
        let parse = |name: &str| parse_timeline_file(name);
        assert_eq!(
            parse("20250101000000000_20250101000001000.deltacommit"),
            Some((
                "20250101000000000".into(),
                "deltacommit".into(),
                true,
                Some("20250101000001000".into())
            ))
        );
        assert_eq!(
            parse("20250101000000000.deltacommit"),
            Some(("20250101000000000".into(), "deltacommit".into(), true, None))
        );
        assert_eq!(
            parse("20250101000000000.compaction.requested"),
            Some(("20250101000000000".into(), "compaction".into(), false, None))
        );
        assert_eq!(
            parse("20250101000000000.inflight"),
            Some(("20250101000000000".into(), "commit".into(), false, None))
        );
        assert_eq!(parse("20250101000000000.clean"), None);
        assert_eq!(parse("hoodie.properties"), None);
        assert_eq!(parse("history"), None);
    }

    #[test]
    fn test_instants_from_listing_keeps_the_latest_state() {
        let names: Vec<String> = [
            "2.compaction.requested",
            "2.compaction.inflight",
            "2_3.commit",
            "1.deltacommit.requested",
            "4.deltacommit.inflight",
            "4.deltacommit.requested",
        ]
        .map(String::from)
        .to_vec();
        let instants = instants_from_listing(&names);
        let summary: Vec<(&str, &str, bool)> = instants
            .iter()
            .map(|i| (i.requested_time.as_str(), i.action.as_str(), i.completed))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("1", "deltacommit", false),
                ("2", "commit", true),
                ("4", "deltacommit", false)
            ]
        );
        assert_eq!(instants[1].completion_time.as_deref(), Some("3"));
    }

    #[test]
    fn test_clustering_file_groups_reads_input_slices() {
        use crate::metadata::clustering::{ClusteringGroup, ClusteringSliceInfo};
        let slice = |partition: &str, file_id: &str| ClusteringSliceInfo {
            partition_path: Some(partition.to_string()),
            file_id: Some(file_id.to_string()),
            ..Default::default()
        };
        let group = |slices| ClusteringGroup {
            slices: Some(slices),
            ..Default::default()
        };
        let plan = ClusteringPlan {
            input_groups: Some(vec![
                group(vec![slice("p1", "f1"), slice("p1", "f2")]),
                group(vec![slice("p2", "f3")]),
            ]),
            ..Default::default()
        };
        assert_eq!(
            clustering_file_groups(&plan),
            vec![
                ("p1".to_string(), "f1".to_string()),
                ("p1".to_string(), "f2".to_string()),
                ("p2".to_string(), "f3".to_string())
            ]
        );
        assert!(clustering_file_groups(&ClusteringPlan::default()).is_empty());
    }
}
