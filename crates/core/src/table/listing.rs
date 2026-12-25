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
use crate::file_group::builder::assemble_file_groups;
use crate::file_group::log_file::LogFile;
use crate::metadata::LAKE_FORMAT_METADATA_DIRS;
use crate::statistics::estimator::FileStatsEstimator;
use crate::storage::Storage;
use crate::storage::file_metadata::FileMetadata;
use crate::storage::util::join_path_segments;
use crate::table::partition::{
    EMPTY_PARTITION_PATH, PARTITION_METAFIELD_PREFIX, PartitionPruner, is_table_partitioned,
};
use crate::timeline::completion_time::CompletionTimeView;
use dashmap::DashMap;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt, stream};
use std::collections::{HashMap, HashSet};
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

    fn should_exclude_for_listing(file_name: &str) -> bool {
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
    pub(crate) async fn list_file_groups_for_partition<V: CompletionTimeView>(
        &self,
        partition_path: &str,
        completion_time_view: &V,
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
    pub(crate) fn file_groups_from_listing<V: CompletionTimeView>(
        &self,
        partition_path: &str,
        listed_file_metadata: Vec<FileMetadata>,
        completion_time_view: &V,
        estimator: Option<&FileStatsEstimator>,
    ) -> Result<Vec<FileGroup>> {
        let configured_base_file_format = BaseFileFormatValue::from_configs(&self.hudi_configs)?;

        let mut file_id_to_base_files: HashMap<String, Vec<BaseFile>> = HashMap::new();
        let mut file_id_to_log_files: HashMap<String, Vec<LogFile>> = HashMap::new();

        for file_metadata in listed_file_metadata {
            if FileLister::should_exclude_for_listing(&file_metadata.name) {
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

    pub(crate) async fn list_relevant_partition_paths(&self) -> Result<Vec<String>> {
        if !is_table_partitioned(&self.hudi_configs)? {
            return Ok(vec![EMPTY_PARTITION_PATH.to_string()]);
        }

        let top_level_dirs: Vec<String> = self
            .storage
            .list_dirs(None)
            .await?
            .into_iter()
            .filter(|dir| !LAKE_FORMAT_METADATA_DIRS.contains(&dir.as_str()))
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
                    async move {
                        self.partitions_from(dir, false, semaphore, parallelism)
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
    /// subdirectories and is not inside a partition.
    ///
    /// Java requires that file, and does not look below a partition
    /// (`FileSystemBackedTableMetadata`), so it misses `2024/01` if `2024` is a
    /// partition too.
    fn partitions_from<'a>(
        &'a self,
        dir: String,
        inside_partition: bool,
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

            let has_metadata_file = files
                .iter()
                .any(|file| file.starts_with(PARTITION_METAFIELD_PREFIX));
            let mut partitions = Vec::new();
            if has_metadata_file || (child_dirs.is_empty() && !inside_partition) {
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
                            self.partitions_from(child, inside_partition, semaphore, parallelism)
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

    fn relevant_partition_paths_from_objects(
        paths: BoxStream<'static, Result<String>>,
        partition_pruner: PartitionPruner,
    ) -> BoxStream<'static, Result<String>> {
        stream::try_unfold((paths, HashSet::new()), move |(mut paths, mut seen)| {
            let partition_pruner = partition_pruner.clone();
            async move {
                while let Some(relative_path) = paths.try_next().await? {
                    let first_segment = relative_path.split('/').next().unwrap_or_default();
                    if LAKE_FORMAT_METADATA_DIRS.contains(&first_segment) {
                        continue;
                    }

                    let Some((partition_path, _)) = relative_path.rsplit_once('/') else {
                        continue;
                    };
                    if (!partition_pruner.is_empty()
                        && !partition_pruner.should_include(partition_path))
                        || seen.contains(partition_path)
                    {
                        continue;
                    }
                    let partition_path = partition_path.to_string();
                    seen.insert(partition_path.clone());
                    return Ok(Some((partition_path, (paths, seen))));
                }
                Ok(None)
            }
        })
        .boxed()
    }

    /// List root directories once to exclude metadata subtrees before starting
    /// the object store's paginated recursive listing of each data subtree.
    ///
    /// Object order is not guaranteed, so exact-once emission retains previously
    /// emitted partition paths for the lifetime of the stream.
    fn list_relevant_partition_paths_stream(&self) -> Result<BoxStream<'static, Result<String>>> {
        if !is_table_partitioned(&self.hudi_configs)? {
            return Ok(stream::once(async { Ok(EMPTY_PARTITION_PATH.to_string()) }).boxed());
        }

        let storage = self.storage.clone();
        let paths = stream::once(async move {
            let dirs = storage.list_dirs(None).await?;
            let paths = stream::iter(
                dirs.into_iter()
                    .filter(|dir| !LAKE_FORMAT_METADATA_DIRS.contains(&dir.as_str())),
            )
            .map(move |dir| {
                storage
                    .list_relative_paths_stream(Some(&dir))
                    .map(|paths| paths.map_err(CoreError::from))
                    .map_err(CoreError::from)
            })
            .try_flatten();
            Ok::<_, CoreError>(paths)
        })
        .try_flatten()
        .boxed();
        let partition_pruner = self.partition_pruner.clone();
        Ok(Self::relevant_partition_paths_from_objects(
            paths,
            partition_pruner,
        ))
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
    pub async fn list_file_groups_for_relevant_partitions<V: CompletionTimeView + Sync>(
        &self,
        completion_time_view: &V,
        estimator: Option<&FileStatsEstimator>,
    ) -> Result<DashMap<String, Vec<FileGroup>>> {
        if !is_table_partitioned(&self.hudi_configs)? {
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

        let pruned_partition_paths = self.list_relevant_partition_paths().await?;
        let file_groups_map = Arc::new(DashMap::with_capacity(pruned_partition_paths.len()));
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
                let file_groups_map = file_groups_map.clone();
                async move {
                    file_groups_map.insert(p, file_groups);
                    Ok(())
                }
            })
            .await?;

        Ok(file_groups_map.as_ref().to_owned())
    }

    /// Stream file groups one partition at a time.
    ///
    /// Partition discovery and per-partition file listing are both deferred
    /// until the returned stream is polled. The recursive discovery listing
    /// intentionally does not reuse its individual file entries: object stores
    /// do not guarantee per-partition contiguity, so doing so correctly would
    /// retain incomplete file groups for the whole table. Each newly discovered
    /// partition therefore gets one delimiter listing to obtain its complete
    /// file set. At most
    /// `hoodie.plan.listing.parallelism` partition listings are in flight, so
    /// callers can consume completed partitions without retaining every table
    /// file group or slice in memory.
    pub async fn list_file_groups_for_relevant_partitions_stream<
        V: CompletionTimeView + Send + Sync + 'static,
    >(
        &self,
        completion_time_view: Arc<V>,
        estimator: Option<FileStatsEstimator>,
    ) -> Result<BoxStream<'static, Result<(String, Vec<FileGroup>)>>> {
        let parallelism = self.listing_parallelism()?;
        let partition_paths = self.list_relevant_partition_paths_stream()?;
        Ok(self.file_groups_from_partition_paths(
            partition_paths,
            completion_time_view,
            estimator,
            parallelism,
        ))
    }

    fn file_groups_from_partition_paths<V: CompletionTimeView + Send + Sync + 'static>(
        &self,
        partition_paths: BoxStream<'static, Result<String>>,
        completion_time_view: Arc<V>,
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
    async fn list_partition_paths_for_nonpartitioned_table() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.path()).await.unwrap();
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
        let hudi_table = Table::new(base_url.path()).await.unwrap();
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
    async fn streamed_discovery_skips_metadata_subtrees() {
        use crate::storage::counting::CountingObjectStore;
        use object_store::path::Path as ObjPath;

        let temp_dir = tempdir().unwrap();
        for dir in [
            ".hoodie/metadata",
            "_delta_log",
            "metadata",
            "year=2026/month=10",
            "year=2025/month=12",
        ] {
            std::fs::create_dir_all(temp_dir.path().join(dir)).unwrap();
            std::fs::write(temp_dir.path().join(dir).join("entry"), []).unwrap();
        }
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), base_url.as_str()),
            (PartitionFields.as_ref(), "year,month"),
        ]));
        let mut storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
        let (store, counts) = CountingObjectStore::new(storage.object_store.clone());
        Arc::get_mut(&mut storage).unwrap().object_store = store;
        let lister = FileLister::new(configs, storage, PartitionPruner::empty());
        let mut paths = lister.list_relevant_partition_paths_stream().unwrap();
        assert_eq!(counts.delimiter_lists(), 0);
        assert!(counts.recursive_prefixes().is_empty());
        let first = paths.try_next().await.unwrap().unwrap();
        assert_eq!(
            counts.recursive_prefixes().len(),
            1,
            "later subtrees stay lazy"
        );
        let mut partitions: HashSet<_> = paths.try_collect().await.unwrap();
        partitions.insert(first);
        assert_eq!(
            partitions,
            HashSet::from([
                "year=2026/month=10".to_string(),
                "year=2025/month=12".to_string()
            ])
        );
        let prefixes = counts.recursive_prefixes();
        assert_eq!(prefixes.len(), 2);
        for dir in ["year=2026", "year=2025"] {
            let expected = ObjPath::from_url_path(format!("{}{dir}", base_url.path())).unwrap();
            assert!(prefixes.contains(&Some(expected)));
        }
        assert_eq!(counts.delimiter_lists(), 1);
    }

    #[tokio::test]
    async fn streamed_discovery_handles_metadata_only_and_nonpartitioned_tables() {
        use crate::storage::counting::CountingObjectStore;

        let temp_dir = tempdir().unwrap();
        std::fs::create_dir(temp_dir.path().join(".hoodie")).unwrap();
        std::fs::write(temp_dir.path().join(".hoodie/entry"), []).unwrap();
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        for fields in ["partition", ""] {
            let configs = Arc::new(HudiConfigs::new([
                (BasePath.as_ref(), base_url.as_str()),
                (PartitionFields.as_ref(), fields),
            ]));
            let mut storage = Storage::new(Arc::new(HashMap::new()), configs.clone()).unwrap();
            let (store, counts) = CountingObjectStore::new(storage.object_store.clone());
            Arc::get_mut(&mut storage).unwrap().object_store = store;
            let lister = FileLister::new(configs, storage, PartitionPruner::empty());
            let paths: Vec<_> = lister
                .list_relevant_partition_paths_stream()
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            if fields.is_empty() {
                assert_eq!(paths, [EMPTY_PARTITION_PATH]);
                assert_eq!(counts.delimiter_lists(), 0);
            } else {
                assert!(paths.is_empty());
                assert_eq!(counts.delimiter_lists(), 1);
            }
            assert!(counts.recursive_prefixes().is_empty());
        }
    }

    #[tokio::test]
    async fn streamed_partition_discovery_deduplicates_unordered_paths() {
        let object_paths = stream::iter([
            Ok(".hoodie/metadata/ignored".to_string()),
            Ok("partition=0000/first.parquet".to_string()),
            Ok("partition=0001/first.parquet".to_string()),
            Ok("partition=0000/second.parquet".to_string()),
            Ok("partition=0002/first.parquet".to_string()),
        ])
        .boxed();
        let mut partitions = FileLister::relevant_partition_paths_from_objects(
            object_paths,
            PartitionPruner::empty(),
        );

        assert_eq!(
            partitions.try_next().await.unwrap().as_deref(),
            Some("partition=0000")
        );
        assert_eq!(
            partitions.try_next().await.unwrap().as_deref(),
            Some("partition=0001")
        );
        assert_eq!(
            partitions.try_next().await.unwrap().as_deref(),
            Some("partition=0002")
        );
        assert!(partitions.try_next().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn streamed_partition_discovery_propagates_later_errors() {
        let objects = stream::iter([
            Ok("partition=0000/first.parquet".to_string()),
            Err(CoreError::FileGroup("discovery failed".to_string())),
        ])
        .boxed();
        let mut partitions =
            FileLister::relevant_partition_paths_from_objects(objects, PartitionPruner::empty());
        assert_eq!(
            partitions.try_next().await.unwrap().as_deref(),
            Some("partition=0000")
        );
        assert!(
            partitions
                .try_next()
                .await
                .unwrap_err()
                .to_string()
                .contains("discovery failed")
        );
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
