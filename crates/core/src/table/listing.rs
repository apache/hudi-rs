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
use crate::config::error::ConfigError;
use crate::config::plan::HudiPlanConfig::ListingParallelism;
use crate::config::table::BaseFileFormatValue;
use crate::error::CoreError;
use crate::file_group::FileGroup;
use crate::file_group::base_file::BaseFile;
use crate::file_group::builder::{assemble_file_groups, includes_file_id};
use crate::file_group::log_file::LogFile;
use crate::metadata::HUDI_METADATA_DIR;
use crate::metadata::LAKE_FORMAT_METADATA_DIRS;
use crate::statistics::estimator::FileStatsEstimator;
use crate::storage::Storage;
use crate::storage::file_metadata::FileMetadata;
use crate::storage::util::join_path_segments;
use crate::table::partition::{
    EMPTY_PARTITION_PATH, PARTITION_METAFIELD_PREFIX, PartitionPruner, is_table_partitioned,
};
use crate::timeline::completion_time::CompletionTimeView;
use crate::timeline::view::TimelineView;
use dashmap::DashMap;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, stream};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Semaphore;

#[derive(Clone, Debug)]
pub struct FileLister {
    hudi_configs: Arc<HudiConfigs>,
    storage: Arc<Storage>,
    partition_pruner: PartitionPruner,
}

impl FileLister {
    pub fn new(
        hudi_configs: Arc<HudiConfigs>,
        storage: Arc<Storage>,
        partition_pruner: PartitionPruner,
    ) -> Self {
        Self {
            hudi_configs,
            storage,
            partition_pruner,
        }
    }

    fn is_partition_marker(file_name: &str) -> bool {
        file_name.starts_with(PARTITION_METAFIELD_PREFIX)
    }

    /// List file groups for a partition, setting completion timestamps from the view.
    ///
    /// # Arguments
    /// * `partition_path` - The partition path to list files from
    /// * `completion_time_view` - View to look up completion timestamps.
    ///
    /// Files whose commit timestamps are not found in the completion time view
    /// (i.e., uncommitted files) will have `completion_time = None`.
    pub(crate) async fn list_file_groups_for_partition(
        &self,
        partition_path: &str,
        completion_time_view: &TimelineView,
        estimator: Option<&FileStatsEstimator>,
    ) -> Result<Vec<FileGroup>> {
        let listed_file_metadata = self.storage.list_files(Some(partition_path)).await?;
        self.file_groups_from_listing(
            partition_path,
            listed_file_metadata,
            completion_time_view,
            estimator,
        )
    }

    /// [`Self::list_file_groups_for_partition`] from a listing of the partition
    /// already taken.
    pub(crate) fn file_groups_from_listing(
        &self,
        partition_path: &str,
        listed_file_metadata: Vec<FileMetadata>,
        completion_time_view: &TimelineView,
        estimator: Option<&FileStatsEstimator>,
    ) -> Result<Vec<FileGroup>> {
        let configured_base_file_format = BaseFileFormatValue::from_configs(&self.hudi_configs)?;
        let touched = if let Some(groups) = &completion_time_view.touched_file_groups {
            let Some(ids) = groups.get(partition_path) else {
                return Ok(Vec::new());
            };
            // Incremental reads bypass partitions_from. Check its marker rule
            // against the existing listing, before parsing any foreign files.
            if partition_path
                .split('/')
                .next()
                .is_some_and(|root| LAKE_FORMAT_METADATA_DIRS.contains(&root))
                && !listed_file_metadata
                    .iter()
                    .any(|file| Self::is_partition_marker(&file.name))
            {
                return Ok(Vec::new());
            }
            Some(ids)
        } else {
            None
        };

        let mut file_id_to_base_files: HashMap<String, Vec<BaseFile>> = HashMap::new();
        let mut file_id_to_log_files: HashMap<String, Vec<LogFile>> = HashMap::new();

        for file_metadata in listed_file_metadata {
            if Self::is_partition_marker(&file_metadata.name) {
                continue;
            }

            let is_base_file = configured_base_file_format.as_ref().map_or_else(
                || BaseFileFormatValue::from_extension(&file_metadata.name).is_some(),
                |format| format.matches_extension(&file_metadata.name),
            );
            if is_base_file {
                // After excluding the unintended files,
                // we expect a file that has the base file extension to be a valid base file.
                let mut base_file = BaseFile::try_from(file_metadata)?;
                if !includes_file_id(touched, &base_file.file_id) {
                    continue;
                }

                // Look up completion timestamp, and skip the file outright if the
                // commit that wrote it never completed.
                base_file.set_completion_time(completion_time_view);
                if !completion_time_view.is_committed(&base_file.commit_time) {
                    continue;
                }
                if let Some(metadata) = base_file.file_metadata.as_mut() {
                    // Populate estimated stats for storage-listing paths so
                    // snapshot/time-travel metadata matches MDT-backed paths.
                    if metadata.size > 0 {
                        let (byte_size, num_records) = estimator
                            .map(|e| e.estimate(metadata.size))
                            .unwrap_or((0, 0));
                        metadata.byte_size = byte_size;
                        metadata.num_records = num_records;
                    }
                }

                let file_id = &base_file.file_id;
                file_id_to_base_files
                    .entry(file_id.to_owned())
                    .or_default()
                    .push(base_file);
            } else {
                match LogFile::try_from(file_metadata) {
                    Ok(mut log_file) => {
                        if !includes_file_id(touched, &log_file.file_id) {
                            continue;
                        }
                        // Look up completion timestamp, and skip the file outright
                        // if its instant does not let it be read.
                        log_file.set_completion_time(completion_time_view);
                        if !log_file.is_readable(completion_time_view) {
                            continue;
                        }

                        let file_id = &log_file.file_id;
                        file_id_to_log_files
                            .entry(file_id.to_owned())
                            .or_default()
                            .push(log_file);
                    }
                    Err(e) => {
                        // We don't support cdc log files yet, hence skipping error when parsing
                        // fails. However, once we support all data files, we should return error
                        // here because we expect all files to be either base files or log files,
                        // after excluding the unintended files.
                        log::warn!("Failed to create a log file: {e}");
                        continue;
                    }
                }
            }
        }

        assemble_file_groups(partition_path, file_id_to_base_files, file_id_to_log_files)
    }

    async fn partition_paths_for_view(&self, view: &TimelineView) -> Result<Vec<String>> {
        let Some(paths) = self.partition_pruner.touched_partitions(view) else {
            return self.list_relevant_partition_paths().await;
        };
        // Only .hoodie is always reserved. A partition marker can distinguish
        // a data partition named metadata or _delta_log from a foreign directory.
        Ok(paths
            .filter(|path| {
                path.is_empty()
                    || path.split('/').enumerate().all(|(i, part)| {
                        !matches!(part, "" | "." | "..") && (i != 0 || part != HUDI_METADATA_DIR)
                    })
            })
            .map(str::to_owned)
            .collect())
    }

    pub(crate) async fn list_relevant_partition_paths(&self) -> Result<Vec<String>> {
        if !is_table_partitioned(&self.hudi_configs)? {
            return Ok(vec![EMPTY_PARTITION_PATH.to_string()]);
        }

        let top_level_dirs: Vec<String> = self
            .storage
            .list_dirs(None)
            .await?
            .into_iter()
            // `.hoodie` is always Hudi's own directory. `_delta_log` and
            // `metadata` can also be partition names, so keep them here and
            // let `partitions_from` require a partition metadata file inside.
            .filter(|dir| dir != HUDI_METADATA_DIR)
            .collect();

        // One limit for the whole walk: the top level and every level below
        // it share the same semaphore, rather than each top-level folder
        // getting a separate allowance that multiplies in-flight listings.
        // Clamped because `Semaphore::new` panics above `MAX_PERMITS`, and
        // a huge configured value meaning "no limit" must not panic.
        let parallelism: usize = self.hudi_configs.get_or_default(ListingParallelism).into();
        let parallelism = parallelism.clamp(1, Semaphore::MAX_PERMITS);
        let semaphore = Arc::new(Semaphore::new(parallelism));
        // `buffer_unordered` with an index, sorted after collecting, keeps
        // the order without hiding an error behind every folder before it:
        // a denied listing fails the read at once, not after its
        // predecessors are fully listed.
        let mut partition_paths: Vec<(usize, Vec<String>)> =
            stream::iter(top_level_dirs.into_iter().enumerate())
                .map(|(index, dir)| {
                    let semaphore = semaphore.clone();
                    let inside_lake_format_metadata_dir =
                        LAKE_FORMAT_METADATA_DIRS.contains(&dir.as_str());
                    async move {
                        self.partitions_from(
                            dir,
                            false,
                            inside_lake_format_metadata_dir,
                            semaphore,
                            parallelism,
                        )
                        .await
                        .map(|paths| (index, paths))
                    }
                })
                .buffer_unordered(parallelism)
                .try_collect()
                .await?;
        partition_paths.sort_by_key(|(index, _)| *index);
        let partition_paths: Vec<String> = partition_paths
            .into_iter()
            .flat_map(|(_, paths)| paths)
            .collect();

        if partition_paths.is_empty() || self.partition_pruner.is_empty() {
            return Ok(partition_paths);
        }

        Ok(partition_paths
            .into_iter()
            .filter(|path_str| self.partition_pruner.should_include(path_str))
            .collect())
    }

    /// `dir` if it is a partition, and the partitions below it. A directory is
    /// one if it holds a partition metadata file, or if it has no
    /// subdirectories and is not inside a partition or a lake-format metadata
    /// directory. Lake-format metadata directory names (`_delta_log` and
    /// `metadata`) can still be partitions when they hold that file.
    ///
    /// Java requires that file, and does not look below a partition
    /// (`FileSystemBackedTableMetadata`), so it misses `2024/01` if `2024` is a
    /// partition too.
    fn partitions_from<'a>(
        &'a self,
        dir: String,
        inside_partition: bool,
        inside_lake_format_metadata_dir: bool,
        semaphore: Arc<Semaphore>,
        parallelism: usize,
    ) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async move {
            // Hold a permit only around the listing itself, and release it
            // before going into the children, so a parent waiting on its
            // children holds no budget its children need.
            let permit = match semaphore.clone().acquire_owned().await {
                Ok(permit) => permit,
                // The semaphore is private to this walk and is never closed,
                // so acquiring a permit can only wait, never fail.
                Err(_) => unreachable!("partition listing semaphore is owned by the walk"),
            };
            let (child_dirs, files) = self.storage.list_dir_and_file_names(&dir).await?;
            drop(permit);

            let has_metadata_file = files.iter().any(|file| Self::is_partition_marker(file));
            let mut partitions = Vec::new();
            if has_metadata_file
                || (child_dirs.is_empty() && !inside_partition && !inside_lake_format_metadata_dir)
            {
                partitions.push(dir.clone());
            }
            let inside_partition = inside_partition || has_metadata_file;
            // `buffer_unordered` with an index, sorted after collecting,
            // keeps child order — a directory still comes before its
            // children — without hiding an error behind earlier siblings;
            // the semaphore, not this width, caps listings in flight.
            let mut per_child: Vec<(usize, Vec<String>)> =
                stream::iter(child_dirs.into_iter().enumerate())
                    .map(|(index, child)| {
                        let child = join_path_segments(&dir, &child);
                        let semaphore = semaphore.clone();
                        async move {
                            self.partitions_from(
                                child,
                                inside_partition,
                                inside_lake_format_metadata_dir,
                                semaphore,
                                parallelism,
                            )
                            .await
                            .map(|paths| (index, paths))
                        }
                    })
                    .buffer_unordered(parallelism)
                    .try_collect()
                    .await?;
            per_child.sort_by_key(|(index, _)| *index);
            partitions.extend(per_child.into_iter().flat_map(|(_, paths)| paths));
            Ok(partitions)
        })
    }

    fn listing_parallelism(&self) -> Result<usize> {
        self.hudi_configs
            .try_get(ListingParallelism)?
            .map(Into::into)
            .ok_or_else(|| {
                ConfigError::InvalidValue(format!(
                    "{} must define a positive default",
                    ListingParallelism.as_ref()
                ))
                .into()
            })
    }

    /// List file groups for all relevant partitions.
    ///
    /// # Arguments
    /// * `completion_time_view` - View to look up completion timestamps.
    pub async fn list_file_groups_for_relevant_partitions(
        &self,
        completion_time_view: &TimelineView,
        estimator: Option<&FileStatsEstimator>,
    ) -> Result<DashMap<String, Vec<FileGroup>>> {
        if completion_time_view.touched_file_groups.is_none()
            && !is_table_partitioned(&self.hudi_configs)?
        {
            let file_groups = self
                .list_file_groups_for_partition(
                    EMPTY_PARTITION_PATH,
                    completion_time_view,
                    estimator,
                )
                .await?;
            let file_groups_map = DashMap::with_capacity(1);
            file_groups_map.insert(EMPTY_PARTITION_PATH.to_string(), file_groups);
            return Ok(file_groups_map);
        }

        let pruned_partition_paths = self.partition_paths_for_view(completion_time_view).await?;
        let file_groups_map = DashMap::with_capacity(pruned_partition_paths.len());
        let parallelism = self.listing_parallelism()?;
        stream::iter(pruned_partition_paths)
            .map(|p| async move {
                let file_groups = self
                    .list_file_groups_for_partition(&p, completion_time_view, estimator)
                    .await?;
                Ok::<_, CoreError>((p, file_groups))
            })
            .buffer_unordered(parallelism)
            .try_for_each(|(p, file_groups)| {
                file_groups_map.insert(p, file_groups);
                futures::future::ready(Ok(()))
            })
            .await?;

        Ok(file_groups_map)
    }

    /// Stream file groups one partition at a time.
    ///
    /// Nothing is listed until the returned stream is polled. The first poll
    /// finds all relevant partitions, as
    /// [`Self::list_file_groups_for_relevant_partitions`] does. At most
    /// `hoodie.plan.listing.parallelism` partition listings are then in flight,
    /// so callers can consume completed partitions without retaining every
    /// table file group or slice in memory.
    pub async fn list_file_groups_for_relevant_partitions_stream(
        &self,
        completion_time_view: Arc<TimelineView>,
        estimator: Option<FileStatsEstimator>,
    ) -> Result<BoxStream<'static, Result<(String, Vec<FileGroup>)>>> {
        let parallelism = self.listing_parallelism()?;
        let lister = self.clone();
        let view = completion_time_view.clone();
        let partition_paths = stream::once(async move {
            let paths = lister.partition_paths_for_view(&view).await?;
            Ok::<_, CoreError>(stream::iter(paths.into_iter().map(Ok)))
        })
        .try_flatten()
        .boxed();
        Ok(self.file_groups_from_partition_paths(
            partition_paths,
            completion_time_view,
            estimator,
            parallelism,
        ))
    }

    fn file_groups_from_partition_paths(
        &self,
        partition_paths: BoxStream<'static, Result<String>>,
        completion_time_view: Arc<TimelineView>,
        estimator: Option<FileStatsEstimator>,
        parallelism: usize,
    ) -> BoxStream<'static, Result<(String, Vec<FileGroup>)>> {
        let lister = self.clone();

        partition_paths
            .map_ok(move |partition_path| {
                let lister = lister.clone();
                let completion_time_view = completion_time_view.clone();
                let estimator = estimator.clone();
                async move {
                    let file_groups = lister
                        .list_file_groups_for_partition(
                            &partition_path,
                            completion_time_view.as_ref(),
                            estimator.as_ref(),
                        )
                        .await?;
                    Ok::<_, CoreError>((partition_path, file_groups))
                }
            })
            .try_buffer_unordered(parallelism)
            .boxed()
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::config::table::HudiTableConfig::{BasePath, PartitionFields};
    use crate::table::Table;
    use crate::timeline::view::TimelineView;
    use hudi_test::SampleTable;
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use tempfile::tempdir;
    use url::Url;

    /// A view that admits every file, so these tests stay about extension
    /// handling rather than commit visibility: the far-future archival boundary
    /// puts every instant below it, i.e. archived and therefore committed.
    /// Commit visibility is covered in `timeline::view`.
    fn layout_v1_view() -> TimelineView {
        TimelineView::new_with_archival_boundary(
            "99999999999999999".to_string(),
            None,
            &[],
            HashSet::new(),
            &Arc::new(HudiConfigs::new([("hoodie.timeline.layout.version", "1")])),
            Some("99999999999999999".to_string()),
        )
    }

    #[tokio::test]
    async fn test_incremental_listing_requires_markers_under_metadata_directories() -> Result<()> {
        use crate::storage::counting::CountingObjectStore;

        let dir = tempdir().unwrap();
        let marked = ["metadata", "_delta_log", "metadata/2025"];
        let unmarked = "_delta_log/_sidecars";
        let mut touched = HashSet::new();
        for partition in marked.into_iter().chain([unmarked]) {
            let path = dir.path().join(partition);
            std::fs::create_dir_all(&path).unwrap();
            if partition != unmarked {
                std::fs::write(path.join(".hoodie_partition_metadata"), []).unwrap();
            }
            std::fs::write(path.join("a_0-7-24_20250101120000000.parquet"), []).unwrap();
            touched.insert(FileGroup::new("a".into(), partition.into()));
        }
        let url = Url::from_directory_path(dir.path()).unwrap();
        let configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), url.as_str()),
            (PartitionFields.as_ref(), "partition"),
        ]));
        let mut storage = Storage::new(Arc::new(HashMap::new()), configs.clone())?;
        let (store, counts) = CountingObjectStore::new(storage.object_store.clone());
        Arc::get_mut(&mut storage).unwrap().object_store = store;
        let pruner = PartitionPruner::new(&[], &arrow_schema::Schema::empty(), &configs)?;
        let lister = FileLister::new(configs, storage, pruner);
        let view = layout_v1_view().with_touched_file_groups(touched);
        let eager = lister
            .list_file_groups_for_relevant_partitions(&view, None)
            .await?;
        let streamed = lister
            .list_file_groups_for_relevant_partitions_stream(Arc::new(view), None)
            .await?
            .try_collect::<Vec<_>>()
            .await?;
        for groups in [eager.into_iter().collect::<Vec<_>>(), streamed] {
            let listed = groups
                .into_iter()
                .filter(|(_, files)| !files.is_empty())
                .map(|(path, _)| path)
                .collect::<HashSet<_>>();
            assert_eq!(listed, HashSet::from(marked.map(str::to_owned)));
        }
        // Each planner can check the marker in its one listing per touched path.
        assert_eq!(counts.lists(), 2 * (marked.len() + 1));
        assert_eq!((counts.heads(), counts.gets()), (0, 0));
        Ok(())
    }

    #[tokio::test]
    async fn test_incremental_listing_scopes_file_ids_to_each_partition() -> Result<()> {
        let dir = tempdir().unwrap();
        for partition in ["2025/01", "2025/02"] {
            let path = dir.path().join(partition);
            std::fs::create_dir_all(&path).unwrap();
            for id in ["a", "b"] {
                std::fs::write(
                    path.join(format!("{id}_0-7-24_20250101120000000.parquet")),
                    [],
                )
                .unwrap();
            }
        }
        let url = Url::from_directory_path(dir.path()).unwrap();
        let configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), url.as_str()),
            (PartitionFields.as_ref(), "year,month"),
        ]));
        let storage = Storage::new(Arc::new(HashMap::new()), configs.clone())?;
        let pruner = PartitionPruner::new(&[], &arrow_schema::Schema::empty(), &configs)?;
        let lister = FileLister::new(configs, storage, pruner);
        let view = layout_v1_view().with_touched_file_groups(HashSet::from([
            FileGroup::new("a".into(), "2025/01".into()),
            FileGroup::new("b".into(), "2025/02".into()),
            FileGroup::new("a".into(), ".hoodie/metadata".into()),
            FileGroup::new("b".into(), "2025/../2025/01".into()),
        ]));
        let listed = lister
            .list_file_groups_for_relevant_partitions(&view, None)
            .await?;
        assert_eq!(listed.len(), 2);
        for (path, id) in [("2025/01", "a"), ("2025/02", "b")] {
            let groups = listed.get(path).unwrap();
            assert_eq!(groups.len(), 1);
            assert_eq!(groups[0].file_id, id);
        }
        Ok(())
    }

    #[tokio::test]
    async fn list_partition_paths_for_nonpartitioned_table() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let lister = FileLister::new(
            hudi_table.hudi_configs.clone(),
            hudi_table.file_system_view.storage.clone(),
            PartitionPruner::empty(),
        );
        let partition_paths = lister.list_relevant_partition_paths().await.unwrap();
        let partition_path_set: HashSet<&str> =
            HashSet::from_iter(partition_paths.iter().map(|p| p.as_str()));
        assert_eq!(partition_path_set, HashSet::from([""]))
    }

    #[tokio::test]
    async fn list_partition_paths_for_complexkeygen_table() {
        let base_url = SampleTable::V6ComplexkeygenHivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let fs_view = &hudi_table.file_system_view;
        let lister = FileLister::new(
            fs_view.hudi_configs.clone(),
            fs_view.storage.clone(),
            PartitionPruner::empty(),
        );
        let partition_paths = lister.list_relevant_partition_paths().await.unwrap();
        let partition_path_set: HashSet<&str> =
            HashSet::from_iter(partition_paths.iter().map(|p| p.as_str()));
        assert_eq!(
            partition_path_set,
            HashSet::from_iter(vec![
                "byteField=10/shortField=300",
                "byteField=20/shortField=100",
                "byteField=30/shortField=100"
            ])
        )
    }

    /// A partition is found by its metadata file when it has subdirectories,
    /// with one listing per directory as without the file. A subdirectory is
    /// itself a partition only with that file.
    #[tokio::test]
    async fn partitions_with_subdirectories_are_listed() {
        use crate::storage::counting::CountingObjectStore;

        let temp_dir = tempdir().unwrap();
        for file in [
            "2024/.hoodie_partition_metadata",
            "2024/_temporary/0/part.parquet",
            "2024/01/.hoodie_partition_metadata.parquet",
            "2025/01/.hoodie_partition_metadata",
            "2026/01/file-without-a-marker-beside-it",
        ] {
            let file = temp_dir.path().join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, []).unwrap();
        }
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), base_url.as_str()),
            (PartitionFields.as_ref(), "partition"),
        ]));
        let mut storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        let (store, counts) = CountingObjectStore::new(storage.object_store.clone());
        Arc::get_mut(&mut storage).unwrap().object_store = store;
        let lister = FileLister::new(configs, storage, PartitionPruner::empty());

        let mut partitions = lister.list_relevant_partition_paths().await.unwrap();
        partitions.sort();
        assert_eq!(partitions, ["2024", "2024/01", "2025/01", "2026/01"]);
        assert_eq!(counts.delimiter_lists(), 9, "the root and 8 directories");
    }

    /// With a limit of 3, listings overlap below the top level: main, which
    /// only overlaps the two top-level folders, reaches 2 in flight, while
    /// this walk reaches 3 — and a separate limit per folder would reach
    /// up to 6, so 3 also proves the limit is shared.
    #[tokio::test]
    async fn partition_listing_overlaps_below_top_level_within_one_limit() {
        use crate::storage::recording::{RequestKind, record_storage_requests};

        let temp_dir = tempdir().unwrap();
        for top in ["2024", "2025"] {
            for child in ["01", "02", "03", "04"] {
                let file = temp_dir
                    .path()
                    .join(top)
                    .join(child)
                    .join(".hoodie_partition_metadata");
                std::fs::create_dir_all(file.parent().unwrap()).unwrap();
                std::fs::write(file, []).unwrap();
            }
        }
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), base_url.as_str()),
            (PartitionFields.as_ref(), "partition"),
            (ListingParallelism.as_ref(), "3"),
        ]));

        let recording = record_storage_requests(std::time::Duration::from_millis(20), false);
        let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        let lister = FileLister::new(configs, storage, PartitionPruner::empty());
        let mut partitions = lister.list_relevant_partition_paths().await.unwrap();
        partitions.sort();
        assert_eq!(
            partitions,
            [
                "2024/01", "2024/02", "2024/03", "2024/04", "2025/01", "2025/02", "2025/03",
                "2025/04"
            ]
        );

        let lists: Vec<_> = recording
            .log
            .requests()
            .into_iter()
            .filter(|r| r.kind == RequestKind::List)
            .collect();
        let mut events: Vec<_> = lists
            .iter()
            .flat_map(|r| [(r.end, -1), (r.start, 1)])
            .collect();
        events.sort();
        let (mut in_flight, mut most) = (0, 0);
        for (_, change) in events {
            in_flight += change;
            most = most.max(in_flight);
        }
        assert_eq!(
            most, 3,
            "listings must overlap below the top level but never exceed the one limit: {lists:#?}"
        );
    }

    #[tokio::test]
    async fn partitions_named_metadata_and_delta_log_are_listed_with_marker() {
        let temp_dir = tempdir().unwrap();
        for file in [
            ".hoodie/entry",
            "metadata/.hoodie_partition_metadata",
            "_delta_log/.hoodie_partition_metadata",
        ] {
            let file = temp_dir.path().join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, []).unwrap();
        }
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), base_url.as_str()),
            (PartitionFields.as_ref(), "partition"),
        ]));
        let storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        let lister = FileLister::new(configs, storage, PartitionPruner::empty());

        let mut partitions = lister.list_relevant_partition_paths().await.unwrap();
        partitions.sort();
        assert_eq!(partitions, ["_delta_log", "metadata"]);
    }

    #[tokio::test]
    async fn streamed_listing_is_lazy_and_skips_folders_inside_partitions() {
        use crate::storage::counting::CountingObjectStore;

        let temp_dir = tempdir().unwrap();
        for file in [
            ".hoodie/metadata/entry",
            "_delta_log/entry",
            "_delta_log/_sidecars/part.parquet",
            "metadata/entry",
            "2025/12/.hoodie_partition_metadata",
            "2026/10/.hoodie_partition_metadata",
            "2026/10/backup/not-a-hudi-name.parquet",
        ] {
            let file = temp_dir.path().join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, []).unwrap();
        }
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), base_url.as_str()),
            (PartitionFields.as_ref(), "partition"),
        ]));
        let mut storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        let (store, counts) = CountingObjectStore::new(storage.object_store.clone());
        Arc::get_mut(&mut storage).unwrap().object_store = store;
        let lister = FileLister::new(configs, storage, PartitionPruner::empty());

        let groups = lister
            .list_file_groups_for_relevant_partitions_stream(Arc::new(layout_v1_view()), None)
            .await
            .unwrap();
        assert_eq!(counts.lists(), 0, "listing must be lazy");
        let groups: Vec<_> = groups.try_collect().await.unwrap();
        let mut streamed: Vec<_> = groups.into_iter().map(|(partition, _)| partition).collect();
        streamed.sort();
        assert_eq!(streamed, ["2025/12", "2026/10"]);
    }

    #[tokio::test]
    async fn partitions_of_metadata_only_and_nonpartitioned_tables() {
        use crate::storage::counting::CountingObjectStore;

        let temp_dir = tempdir().unwrap();
        std::fs::create_dir(temp_dir.path().join(".hoodie")).unwrap();
        std::fs::write(temp_dir.path().join(".hoodie/entry"), []).unwrap();
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        for (fields, expected, lists) in [
            ("partition", vec![], 1),
            ("", vec![EMPTY_PARTITION_PATH], 0),
        ] {
            let configs = Arc::new(HudiConfigs::new([
                (BasePath.as_ref(), base_url.as_str()),
                (PartitionFields.as_ref(), fields),
            ]));
            let mut storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
            let (store, counts) = CountingObjectStore::new(storage.object_store.clone());
            Arc::get_mut(&mut storage).unwrap().object_store = store;
            let lister = FileLister::new(configs, storage, PartitionPruner::empty());
            let paths = lister.list_relevant_partition_paths().await.unwrap();
            assert_eq!(paths, expected);
            assert_eq!(counts.lists(), lists);
        }
    }

    #[tokio::test]
    async fn streamed_listing_propagates_partition_errors_in_fixed_input_order() {
        use crate::storage::counting::CountingObjectStore;

        let temp_dir = tempdir().unwrap();
        for (partition, file) in [
            ("good", "file-id_0-7-24_20240418173200000.parquet"),
            ("bad", "not-a-hudi-name.parquet"),
        ] {
            std::fs::create_dir(temp_dir.path().join(partition)).unwrap();
            std::fs::write(temp_dir.path().join(partition).join(file), []).unwrap();
        }
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let configs = Arc::new(HudiConfigs::new([(BasePath.as_ref(), base_url.as_str())]));
        let mut storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        let (store, counts) = CountingObjectStore::new(storage.object_store.clone());
        Arc::get_mut(&mut storage).unwrap().object_store = store;
        let lister = FileLister::new(configs, storage, PartitionPruner::empty());

        for order in [["good", "bad"], ["bad", "good"]] {
            let before = counts.delimiter_lists();
            let paths = stream::iter(order.map(|p| Ok(p.to_string()))).boxed();
            let mut groups =
                lister.file_groups_from_partition_paths(paths, Arc::new(layout_v1_view()), None, 1);
            assert_eq!(counts.delimiter_lists(), before, "listing must be lazy");
            if order[0] == "good" {
                let (partition, files) = groups.try_next().await.unwrap().unwrap();
                assert_eq!(partition, "good");
                assert_eq!(files.len(), 1);
                assert_eq!(counts.delimiter_lists(), before + 1);
            }
            let error = groups.try_next().await.unwrap_err();
            assert!(error.to_string().contains("not-a-hudi-name.parquet"));
            drop(groups);
            assert_eq!(
                counts.delimiter_lists(),
                before + if order[0] == "good" { 2 } else { 1 }
            );
        }
    }

    #[tokio::test]
    async fn streamed_listing_rejects_zero_parallelism_before_buffering() {
        let temp_dir = tempdir().unwrap();
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let hudi_configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), base_url.as_str()),
            (PartitionFields.as_ref(), "partition"),
            (ListingParallelism.as_ref(), "0"),
        ]));
        let storage = Storage::new(Arc::new(HashMap::new()), hudi_configs.clone()).unwrap();
        let lister = FileLister::new(hudi_configs, storage, PartitionPruner::empty());

        let result = lister
            .list_file_groups_for_relevant_partitions_stream(Arc::new(layout_v1_view()), None)
            .await;
        let error = match result {
            Ok(_) => panic!("zero parallelism must fail before a stream is constructed"),
            Err(error) => error,
        };

        assert!(matches!(
            error,
            CoreError::Config(ConfigError::InvalidValue(message))
                if message.contains("must be > 0")
        ));
    }

    #[tokio::test]
    async fn list_file_groups_uses_extension_fallback_when_format_config_is_absent() {
        let temp_dir = tempdir().unwrap();
        std::fs::write(
            temp_dir
                .path()
                .join("file-id-0_0-7-24_20240418173200000.lance"),
            [],
        )
        .unwrap();
        std::fs::write(
            temp_dir
                .path()
                .join("file-id-1_0-8-25_20240418173210000.parquet"),
            [],
        )
        .unwrap();
        std::fs::write(temp_dir.path().join("ignored.txt"), []).unwrap();

        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let hudi_configs = Arc::new(HudiConfigs::new([(BasePath.as_ref(), base_url.as_str())]));
        let storage = Storage::new(Arc::new(HashMap::new()), hudi_configs.clone()).unwrap();
        let lister = FileLister::new(hudi_configs, storage, PartitionPruner::empty());
        let view = layout_v1_view();

        let file_groups = lister
            .list_file_groups_for_partition(EMPTY_PARTITION_PATH, &view, None)
            .await
            .unwrap();
        let extensions: HashSet<_> = file_groups
            .iter()
            .flat_map(|fg| fg.file_slices.values())
            .map(|slice| slice.base_file.as_ref().unwrap().extension.as_str())
            .collect();

        assert_eq!(extensions, HashSet::from(["lance", "parquet"]));
    }
}
