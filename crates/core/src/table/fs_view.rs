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

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_schema::Schema;
use futures::{StreamExt, stream};

use crate::Result;
use crate::config::HudiConfigs;
use crate::config::plan::HudiPlanConfig::ListingParallelism;
use crate::config::table::BaseFileFormatValue;
use crate::error::CoreError;
use crate::file_group::FileGroup;
use crate::file_group::base_file::parquet::ParquetBaseFileReader;
use crate::file_group::builder::file_groups_from_files_partition_records;
use crate::file_group::file_slice::FileSlice;
use crate::metadata::table::records::FilesPartitionRecord;
use crate::statistics::estimator::FileStatsEstimator;
use crate::storage::Storage;
use crate::storage::file_metadata::FileMetadata;
use crate::table::Table;
use crate::table::file_pruner::FilePruner;
use crate::table::listing::FileLister;
use crate::table::partition::PartitionPruner;
use crate::timeline::PendingFileGroups;
use crate::timeline::view::TimelineView;
use crate::write::metadata::ColumnStatsSource;
use futures::TryStreamExt;
use futures::stream::BoxStream;

/// A view of the Hudi table's data files (files stored outside the `.hoodie/` directory) in the file system. It provides APIs to load and
/// access the file groups and file slices.
#[derive(Clone, Debug)]
pub struct FileSystemView {
    pub(crate) hudi_configs: Arc<HudiConfigs>,
    pub(crate) storage: Arc<Storage>,
}

/// A metadata table together with the instants whose log blocks it may read.
///
/// One parameter rather than two, because the two are only ever meaningful
/// together. Passed separately, a metadata table with no valid-instant set fell
/// back to an empty one -- which admits *no* metadata log blocks, the strongest
/// filtering there is, reached through an argument that reads as "no filtering".
/// That state now cannot be written down.
///
/// The set is built by the data table, which holds both timelines, and handed in
/// because this view holds only the metadata one. The data table reads the
/// `files` partition records with that set too, and the `column_stats`
/// partition when the plan prunes with it.
#[derive(Clone, Copy)]
pub(crate) struct MetadataListing<'a> {
    pub table: &'a Table,
    pub valid_instants: &'a std::collections::HashSet<String>,
    pub files: &'a HashMap<String, FilesPartitionRecord>,
    pub column_stats: Option<&'a Result<ColumnStatsSource>>,
}

impl FileSystemView {
    pub(crate) fn configured_base_file_format(&self) -> Result<Option<BaseFileFormatValue>> {
        Ok(BaseFileFormatValue::from_configs(&self.hudi_configs)?)
    }

    pub(crate) fn new(hudi_configs: Arc<HudiConfigs>, storage: Arc<Storage>) -> Self {
        FileSystemView {
            hudi_configs,
            storage,
        }
    }

    /// Load file groups from the appropriate source (storage or metadata table records)
    /// and apply stats-based pruning, returning the retained file groups per partition.
    ///
    /// # File Listing Source
    /// - If `files_partition_records` is Some: Uses pre-fetched metadata table records
    /// - If `files_partition_records` is None: Uses storage listing via FileLister
    ///
    /// # Stats Pruning Source (for non-empty file_pruner)
    /// - Currently: Always extracts stats from Parquet file footers
    /// - TODO: Use metadata table partitions when available:
    ///   - partition_stats: Enhance PartitionPruner to prune partitions before file listing
    ///   - column_stats: Prune files without reading Parquet footers
    ///
    /// # Arguments
    /// * `partition_pruner` - Filters which partitions to include
    /// * `file_pruner` - Filters files based on column statistics
    /// * `table_schema` - Table schema for statistics extraction
    /// * `timeline_view` - The timeline view providing query timestamp and completion time lookups
    /// * `files_partition_records` - Optional pre-fetched metadata table records
    /// * `estimator` - Optional estimator used to populate `byte_size` and
    ///   `num_records` on base-file metadata for both MDT and storage-listing paths
    #[allow(clippy::too_many_arguments)]
    async fn load_file_groups(
        &self,
        partition_pruner: &PartitionPruner,
        file_pruner: &FilePruner,
        table_schema: &Schema,
        timeline_view: &TimelineView,
        files_partition_records: Option<&HashMap<String, FilesPartitionRecord>>,
        metadata_table: Option<MetadataListing<'_>>,
        estimator: Option<&FileStatsEstimator>,
    ) -> Result<Vec<(String, Vec<FileGroup>)>> {
        let configured_base_file_format = self.configured_base_file_format()?;

        let file_groups_map = if let Some(records) = files_partition_records {
            file_groups_from_files_partition_records(
                records,
                configured_base_file_format.as_ref(),
                timeline_view,
                estimator,
            )?
        } else {
            let lister = FileLister::new(
                self.hudi_configs.clone(),
                self.storage.clone(),
                partition_pruner.to_owned(),
            );
            lister
                .list_file_groups_for_relevant_partitions(timeline_view, estimator)
                .await?
        };

        // Apply partition pruning (for metadata table path) first.
        let mut pruned_map: Vec<(String, Vec<FileGroup>)> = file_groups_map
            .into_iter()
            .filter(|(partition_path, _)| {
                files_partition_records.is_none()
                    || partition_pruner.is_empty()
                    || partition_pruner.should_include(partition_path)
            })
            .collect();
        // The listing maps iterate in hash order; sort so that every read
        // plans its partitions in the same order.
        pruned_map.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));

        // MDT column_stats pruning: one bulk point lookup for every candidate
        // base file x filter column, instead of a parquet footer read per file.
        // Files without an MDT stats record fall back to the footer path below.
        let mdt_pruned = self
            .apply_stats_pruning_from_mdt_column_stats(
                &mut pruned_map,
                file_pruner,
                table_schema,
                timeline_view.as_of_timestamp(),
                configured_base_file_format.as_ref(),
                metadata_table,
            )
            .await;

        let mut partition_to_file_groups = Vec::with_capacity(pruned_map.len());
        for (partition_path, file_groups) in pruned_map {
            let retained = if mdt_pruned {
                file_groups
            } else {
                self.apply_stats_pruning_from_footers(
                    file_groups,
                    file_pruner,
                    table_schema,
                    timeline_view.as_of_timestamp(),
                    configured_base_file_format.as_ref(),
                )
                .await
            };
            partition_to_file_groups.push((partition_path, retained));
        }

        Ok(partition_to_file_groups)
    }

    /// Whether a plan whose file-pruning filters reference `filter_columns`
    /// prunes its base files with the metadata table's `column_stats`: it needs
    /// a filter column, Parquet base files, and the partition enabled.
    pub(crate) fn prunes_with_mdt_column_stats<'a>(
        &self,
        mut filter_columns: impl Iterator<Item = &'a str>,
        configured_base_file_format: Option<&BaseFileFormatValue>,
    ) -> bool {
        use crate::metadata::table::records::MetadataPartitionType;

        if filter_columns.next().is_none() {
            return false;
        }
        if configured_base_file_format.is_some_and(|f| !matches!(f, BaseFileFormatValue::Parquet)) {
            return false;
        }
        let metadata_partitions: Vec<String> = self
            .hudi_configs
            .get_or_default(crate::config::table::HudiTableConfig::MetadataTablePartitions)
            .into();
        metadata_partitions
            .iter()
            .any(|p| p == MetadataPartitionType::ColumnStats.partition_name())
    }

    /// Prune file groups with MDT `column_stats` ranges when the partition is
    /// enabled, avoiding a parquet-footer read per candidate file.
    ///
    /// Returns `true` when MDT-based pruning ran (the caller skips footer
    /// pruning). Files with no MDT stats record for some filter column are
    /// kept (conservative), matching the footer path's missing-stats behavior.
    /// Float filters are left to the row filter (see
    /// [`FilePruner::without_float_filters`]), matching the footer path.
    async fn apply_stats_pruning_from_mdt_column_stats(
        &self,
        partitions: &mut [(String, Vec<FileGroup>)],
        file_pruner: &FilePruner,
        table_schema: &Schema,
        as_of_timestamp: &str,
        configured_base_file_format: Option<&BaseFileFormatValue>,
        metadata_table: Option<MetadataListing<'_>>,
    ) -> bool {
        // Without the metadata table and its valid-instant set (storage-listed
        // view) the stats logs cannot be fenced; fall back to footers rather
        // than read unfenced.
        let Some(metadata_table) = metadata_table else {
            return false;
        };
        let mdt_pruner = file_pruner.without_float_filters();
        if !self.prunes_with_mdt_column_stats(
            mdt_pruner.referenced_columns(),
            configured_base_file_format,
        ) {
            return false;
        }

        let filter_columns: Vec<String> = {
            let mut cols: Vec<String> = mdt_pruner
                .referenced_columns()
                .map(str::to_string)
                .collect();
            cols.sort();
            cols.dedup();
            cols
        };

        // key -> (file name, column) for every candidate base file x column.
        let mut wanted: std::collections::HashMap<String, (String, String)> =
            std::collections::HashMap::new();
        for (partition_path, file_groups) in partitions.iter() {
            for fg in file_groups.iter() {
                let Some(fsl) = fg.get_file_slice_as_of(as_of_timestamp) else {
                    continue;
                };
                let Some(base_file) = fsl.base_file.as_ref() else {
                    continue;
                };
                let file_name = base_file.file_name();
                for column in &filter_columns {
                    wanted.insert(
                        crate::metadata::table::hash::column_stats_index_key(
                            partition_path,
                            &file_name,
                            column,
                        ),
                        (file_name.clone(), column.clone()),
                    );
                }
            }
        }
        if wanted.is_empty() {
            return false;
        }

        let stats = match metadata_table.column_stats {
            Some(Ok(source)) => source.lookup(&wanted),
            Some(Err(e)) => Err(CoreError::MetadataTable(e.to_string())),
            None => {
                crate::write::metadata::load_column_stats_records(
                    self.storage.clone(),
                    self.hudi_configs.clone(),
                    &wanted,
                    metadata_table.valid_instants,
                    Some(&metadata_table.table.timeline),
                    self.hudi_configs.get_or_default(ListingParallelism).into(),
                )
                .await
            }
        };
        let stats = match stats {
            Ok(stats) => stats,
            Err(e) => {
                log::warn!("MDT column_stats load failed, falling back to footers: {e}");
                return false;
            }
        };
        if stats.is_empty() {
            // Partition enabled but nothing indexed (e.g. older data): let the
            // footer path decide.
            return false;
        }

        for (partition_path, file_groups) in partitions.iter_mut() {
            file_groups.retain_mut(|fg| {
                let Some(fsl) = fg.get_file_slice_mut_as_of(as_of_timestamp) else {
                    return true;
                };
                let Some(base_file) = fsl.base_file.as_ref() else {
                    return true;
                };
                let file_name = base_file.file_name();
                let mut container = crate::statistics::StatisticsContainer {
                    granularity: crate::statistics::StatsGranularity::File,
                    num_rows: None,
                    columns: std::collections::HashMap::new(),
                };
                for column in &filter_columns {
                    let key = crate::metadata::table::hash::column_stats_index_key(
                        partition_path,
                        &file_name,
                        column,
                    );
                    let Some(meta) = stats.get(&key).filter(|m| !m.is_deleted) else {
                        continue;
                    };
                    let Ok(field) = table_schema.field_with_name(column) else {
                        continue;
                    };
                    let min = meta.min_value.as_ref().and_then(|v| {
                        crate::metadata::table::column_stats::stat_value_to_array(
                            v,
                            field.data_type(),
                        )
                    });
                    let max = meta.max_value.as_ref().and_then(|v| {
                        crate::metadata::table::column_stats::stat_value_to_array(
                            v,
                            field.data_type(),
                        )
                    });
                    container.columns.insert(
                        column.clone(),
                        crate::statistics::ColumnStatistics {
                            column_name: column.clone(),
                            data_type: field.data_type().clone(),
                            min_value: min,
                            max_value: max,
                        },
                    );
                }
                mdt_pruner.should_include(&container)
            });
        }
        true
    }

    /// Apply file-level stats pruning using Parquet file footers.
    ///
    /// Returns the filtered list of file groups that pass the pruning check.
    /// Files are included (not pruned) if:
    /// - The pruner has no non-float filters (float columns are left to the row
    ///   filter because Parquet statistics omit NaN from their ranges)
    /// - The table's base file format does not support footer stats
    /// - The file does not match the configured base file extension
    /// - Column stats cannot be loaded (conservative behavior)
    /// - The file's stats indicate it might contain matching rows
    async fn apply_stats_pruning_from_footers(
        &self,
        file_groups: Vec<FileGroup>,
        file_pruner: &FilePruner,
        table_schema: &Schema,
        as_of_timestamp: &str,
        configured_base_file_format: Option<&BaseFileFormatValue>,
    ) -> Vec<FileGroup> {
        let footer_pruner = file_pruner.without_float_filters();
        if footer_pruner.is_empty() {
            return file_groups;
        }

        // Footer-based column-stats pruning only applies to Parquet base files.
        // (Separate concern from the FileStatsEstimator parquet check, which lives
        // on Table::get_or_init_estimator.)
        if configured_base_file_format.is_some_and(|f| !matches!(f, BaseFileFormatValue::Parquet)) {
            return file_groups;
        }

        let parquet_reader = ParquetBaseFileReader::new(self.storage.clone());

        // Each footer is a round trip and the file groups are independent, so
        // the reads go out together, bounded by the listing's parallelism.
        // `buffered` keeps the input order.
        let parallelism: usize = self.hudi_configs.get_or_default(ListingParallelism).into();
        let retained: Vec<FileGroup> = stream::iter(file_groups)
            .map(|mut fg| {
                let parquet_reader = &parquet_reader;
                let footer_pruner = &footer_pruner;
                async move {
                    let Some(fsl) = fg.get_file_slice_mut_as_of(as_of_timestamp) else {
                        // No file slice as of timestamp, include the file group
                        // (it will be filtered out later in collect_file_slices)
                        return Some(fg);
                    };
                    let relative_path = match fsl.base_file_relative_path() {
                        // No base file means no parquet footer to prune on; the
                        // slice's records are all in its log files.
                        Ok(None) => return Some(fg),
                        Ok(Some(path)) => path,
                        Err(e) => {
                            log::warn!(
                                "Cannot get base file path for pruning: {e}. Including file group."
                            );
                            return Some(fg);
                        }
                    };

                    if !BaseFileFormatValue::Parquet.matches_extension(&relative_path) {
                        return Some(fg);
                    }

                    let known_file_size = fsl
                        .base_file
                        .as_ref()
                        .and_then(|base_file| base_file.file_metadata.as_ref())
                        .map(|metadata| metadata.size);
                    let (file_metadata, col_stats) = match parquet_reader
                        .get_metadata_and_stats_with_size(
                            &relative_path,
                            table_schema,
                            known_file_size,
                        )
                        .await
                    {
                        Ok(result) => result,
                        Err(e) => {
                            log::warn!(
                                "Failed to load file stats for {relative_path}: {e}. Including file."
                            );
                            return Some(fg);
                        }
                    };

                    if footer_pruner.should_include(&col_stats) {
                        if let Some(base_file) = fsl.base_file.as_mut() {
                            base_file.file_metadata = Some(file_metadata);
                        }
                        fsl.base_file_column_stats = Some(col_stats);
                        Some(fg)
                    } else {
                        log::debug!("Pruned file {relative_path} based on column stats");
                        None
                    }
                }
            })
            .buffered(parallelism.max(1))
            .filter_map(std::future::ready)
            .collect()
            .await;

        retained
    }

    /// Select, from file groups returned by [`Self::load_file_groups`], each
    /// group's file slice as of the timeline view.
    fn collect_file_slices(
        partition_to_file_groups: &[(String, Vec<FileGroup>)],
        timeline_view: &TimelineView,
    ) -> Vec<FileSlice> {
        let timestamp = timeline_view.as_of_timestamp();
        let excluding_file_groups = timeline_view.excluding_file_groups();

        let mut file_slices: Vec<FileSlice> = partition_to_file_groups
            .iter()
            .flat_map(|(_, file_groups)| file_groups)
            .filter(|fg| !excluding_file_groups.contains(*fg))
            .filter_map(|fg| fg.get_file_slice_as_of(timestamp).cloned())
            .collect();
        // A partition's file groups come out of the listing in hash order, so
        // sort to give every read of the same table the same slice order.
        file_slices.sort_unstable_by(|a, b| {
            (a.partition_path.as_str(), a.file_id()).cmp(&(b.partition_path.as_str(), b.file_id()))
        });
        file_slices
    }

    /// Get file slices using a [`TimelineView`].
    ///
    /// This is the main API for retrieving file slices for snapshot or time-travel queries.
    /// It loads file groups from metadata table (if enabled) or storage listing,
    /// then select file slices based on the timeline view.
    ///
    /// The [`TimelineView`] encapsulates:
    /// - The "as of" timestamp for the query
    /// - File groups to exclude (from replace commits for example)
    /// - Completion time mappings (if needed)
    ///
    /// # Arguments
    /// * `partition_pruner` - Filters which partitions to include
    /// * `file_pruner` - Filters files based on column statistics
    /// * `table_schema` - Table schema for statistics extraction
    /// * `timeline_view` - The timeline view containing query context
    /// * `metadata_table` - Metadata table listing to load from, or [`None`] to
    ///   list from storage
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn get_file_slices(
        &self,
        partition_pruner: &PartitionPruner,
        file_pruner: &FilePruner,
        table_schema: &Schema,
        timeline_view: &TimelineView,
        metadata_table: Option<MetadataListing<'_>>,
        estimator: Option<&FileStatsEstimator>,
        base_file_only: bool,
    ) -> Result<Vec<FileSlice>> {
        let file_groups = self
            .load_file_groups(
                partition_pruner,
                file_pruner,
                table_schema,
                timeline_view,
                metadata_table.map(|listing| listing.files),
                metadata_table,
                estimator,
            )
            .await?;
        Self::file_slices_of(file_groups, timeline_view, base_file_only).await
    }

    /// Stream storage-backed file slices as each partition becomes available,
    /// with each partition's archived log files placed as
    /// [`Self::get_file_slices`] places them.
    pub(crate) async fn get_file_slices_stream(
        &self,
        partition_pruner: PartitionPruner,
        file_pruner: FilePruner,
        table_schema: Schema,
        timeline_view: Arc<TimelineView>,
        estimator: Option<FileStatsEstimator>,
        base_file_only: bool,
    ) -> Result<BoxStream<'static, Result<FileSlice>>> {
        let format = self.configured_base_file_format()?;
        let lister = FileLister::new(
            self.hudi_configs.clone(),
            self.storage.clone(),
            partition_pruner,
        );
        let groups = lister
            .list_file_groups_for_relevant_partitions_stream(timeline_view.clone(), estimator)
            .await?;
        let view = self.clone();
        Ok(groups
            .and_then(move |(partition, groups)| {
                let view = view.clone();
                let pruner = file_pruner.clone();
                let schema = table_schema.clone();
                let timeline = timeline_view.clone();
                let format = format.clone();
                async move {
                    let retained = view
                        .apply_stats_pruning_from_footers(
                            groups,
                            &pruner,
                            &schema,
                            timeline.as_of_timestamp(),
                            format.as_ref(),
                        )
                        .await;
                    let slices = Self::file_slices_of(
                        vec![(partition, retained)],
                        &timeline,
                        base_file_only,
                    )
                    .await?;
                    Ok(stream::iter(slices.into_iter().map(Ok)))
                }
            })
            .try_flatten()
            .boxed())
    }

    /// The file slices of the partition at `partition_path`, from `listed` or
    /// else listed from storage, without first discovering the table's
    /// partitions: one listing where discovery takes three. A metadata table's
    /// partition path is its partition name.
    pub(crate) async fn get_file_slices_of_partition(
        &self,
        partition_path: &str,
        timeline_view: &TimelineView,
        listed: Option<Vec<FileMetadata>>,
    ) -> Result<Vec<FileSlice>> {
        let lister = FileLister::new(
            self.hudi_configs.clone(),
            self.storage.clone(),
            PartitionPruner::empty(),
        );
        let file_groups = match listed {
            Some(listed) => {
                lister.file_groups_from_listing(partition_path, listed, timeline_view, None)?
            }
            None => {
                lister
                    .list_file_groups_for_partition(partition_path, timeline_view, None)
                    .await?
            }
        };
        Self::file_slices_of(
            vec![(partition_path.to_string(), file_groups)],
            timeline_view,
            false,
        )
        .await
    }

    /// Every file group the timeline view sees, with all of its file slices,
    /// in the partition at `partition_path` or in every partition: from
    /// `files_partition_records`, which hold only the partitions asked for, or
    /// else listed from storage. The file groups the view excludes, such as
    /// those a replace commit replaced, are kept. A file group in
    /// `pending_compactions` gets a slice at the compaction's instant before
    /// the log files of archived delta commits are placed, so one that
    /// completed after the compaction was scheduled lands in it. With an
    /// `estimator`, base files get estimated `byte_size` and `num_records`.
    pub(crate) async fn get_file_groups(
        &self,
        partition_path: Option<&str>,
        timeline_view: &TimelineView,
        files_partition_records: Option<&HashMap<String, FilesPartitionRecord>>,
        pending_compactions: &PendingFileGroups,
        estimator: Option<&FileStatsEstimator>,
    ) -> Result<Vec<FileGroup>> {
        let mut file_groups: Vec<FileGroup> = match files_partition_records {
            Some(records) => file_groups_from_files_partition_records(
                records,
                self.configured_base_file_format()?.as_ref(),
                timeline_view,
                estimator,
            )?
            .into_iter()
            .flat_map(|(_, file_groups)| file_groups)
            .collect(),
            None => {
                let lister = FileLister::new(
                    self.hudi_configs.clone(),
                    self.storage.clone(),
                    PartitionPruner::empty(),
                );
                match partition_path {
                    Some(partition_path) => {
                        lister
                            .list_file_groups_for_partition(
                                partition_path,
                                timeline_view,
                                estimator,
                            )
                            .await?
                    }
                    None => lister
                        .list_file_groups_for_relevant_partitions(timeline_view, estimator)
                        .await?
                        .into_iter()
                        .flat_map(|(_, file_groups)| file_groups)
                        .collect(),
                }
            }
        };
        for file_group in &mut file_groups {
            let key = (
                file_group.partition_path.clone(),
                file_group.file_id.clone(),
            );
            if let Some(instant) = pending_compactions.get(&key) {
                file_group.add_pending_compaction_slice(instant);
            }
        }
        timeline_view
            .place_archived_log_files(file_groups.iter_mut())
            .await?;
        file_groups.sort_unstable_by(|a, b| {
            (&a.partition_path, &a.file_id).cmp(&(&b.partition_path, &b.file_id))
        });
        Ok(file_groups)
    }

    /// Whether the snapshot of `timeline_view` has a file slice for each of
    /// `file_groups` (partition path and file id), by the listing in `files`.
    pub(crate) fn lists_file_groups(
        &self,
        files: &HashMap<String, FilesPartitionRecord>,
        timeline_view: &TimelineView,
        file_groups: &[(&str, &str)],
    ) -> Result<bool> {
        let mut ids_by_partition: HashMap<&str, HashSet<&str>> = HashMap::new();
        for (partition, file_id) in file_groups {
            ids_by_partition
                .entry(partition)
                .or_default()
                .insert(file_id);
        }
        // Only the files of these groups, rather than whole partitions.
        let mut records: HashMap<String, FilesPartitionRecord> = HashMap::new();
        for (partition, file_ids) in ids_by_partition {
            let Some(listed) = files.get(partition) else {
                return Ok(false);
            };
            // `{file id}_...` for a base file, `.{file id}_...` for a log file.
            let of_groups = listed.files.iter().filter(|(name, _)| {
                name.trim_start_matches('.')
                    .split_once('_')
                    .is_some_and(|(file_id, _)| file_ids.contains(file_id))
            });
            records.insert(
                partition.to_string(),
                FilesPartitionRecord {
                    key: listed.key.clone(),
                    record_type: listed.record_type,
                    files: of_groups
                        .map(|(name, info)| (name.clone(), info.clone()))
                        .collect(),
                },
            );
        }
        let listed: Vec<(String, Vec<FileGroup>)> = file_groups_from_files_partition_records(
            &records,
            self.configured_base_file_format()?.as_ref(),
            timeline_view,
            None,
        )?
        .into_iter()
        .collect();
        let slices = Self::collect_file_slices(&listed, timeline_view);
        Ok(file_groups.iter().all(|(partition, file_id)| {
            slices
                .iter()
                .any(|slice| slice.partition_path == *partition && slice.file_id() == *file_id)
        }))
    }

    /// Each listed file group's file slice as of the timeline view, after
    /// placing the log files of archived delta commits, which a read of base
    /// files alone does not need.
    async fn file_slices_of(
        mut partition_to_file_groups: Vec<(String, Vec<FileGroup>)>,
        timeline_view: &TimelineView,
        base_file_only: bool,
    ) -> Result<Vec<FileSlice>> {
        if !base_file_only {
            timeline_view
                .place_archived_log_files(
                    partition_to_file_groups
                        .iter_mut()
                        .flat_map(|(_, file_groups)| file_groups),
                )
                .await?;
        }
        Ok(Self::collect_file_slices(
            &partition_to_file_groups,
            timeline_view,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;
    use crate::config::HudiConfigs;
    use crate::config::table::BaseFileFormatValue;
    use crate::config::table::HudiTableConfig::{BaseFileFormat, BasePath};
    use crate::expr::filter::Filter;
    use crate::file_group::FileGroup;
    use crate::metadata::table::records::{
        FilesPartitionRecord, HoodieMetadataFileInfo, MetadataRecordType,
    };
    use crate::table::Table;
    use arrow_schema::Schema;
    use tempfile::tempdir;
    use url::Url;

    use hudi_test::{QuickstartTripsTable, SampleTable};

    async fn file_slices_as_of(hudi_table: &Table, timestamp: &str) -> Vec<FileSlice> {
        let fs_view = &hudi_table.file_system_view;
        let timeline_view = hudi_table
            .timeline
            .create_view_as_of(timestamp)
            .await
            .unwrap();
        let partition_pruner = PartitionPruner::empty();
        let file_pruner = FilePruner::empty();
        let table_schema = hudi_table.get_schema().await.unwrap();
        fs_view
            .get_file_slices(
                &partition_pruner,
                &file_pruner,
                &table_schema,
                &timeline_view,
                None,
                None,
                false,
            )
            .await
            .unwrap()
    }

    async fn partition_counts_as_of(
        hudi_table: &Table,
        timestamp: &str,
    ) -> BTreeMap<String, usize> {
        let file_slices = file_slices_as_of(hudi_table, timestamp).await;

        let mut partition_counts = BTreeMap::new();
        for file_slice in file_slices {
            *partition_counts
                .entry(file_slice.partition_path.clone())
                .or_insert(0usize) += 1;
        }
        partition_counts
    }

    async fn new_fs_view_with_base_path_and_format(
        base_url: &Url,
        base_file_format: &str,
    ) -> FileSystemView {
        let hudi_configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), base_url.as_str()),
            (BaseFileFormat.as_ref(), base_file_format),
        ]));
        let storage = Storage::new(Arc::new(HashMap::new()), hudi_configs.clone()).unwrap();
        FileSystemView::new(hudi_configs, storage)
    }

    fn create_files_partition_record(
        partition_key: &str,
        file_name: &str,
        file_size: i64,
    ) -> (String, FilesPartitionRecord) {
        let mut files = HashMap::new();
        files.insert(
            file_name.to_string(),
            HoodieMetadataFileInfo::new(file_name.to_string(), file_size, false),
        );
        (
            partition_key.to_string(),
            FilesPartitionRecord {
                key: partition_key.to_string(),
                record_type: MetadataRecordType::Files,
                files,
            },
        )
    }

    async fn build_file_pruning_context(
        filter: (&str, &str, &str),
    ) -> (Table, Schema, FilePruner, String) {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let table_schema = hudi_table.get_schema().await.unwrap();
        let partition_schema = hudi_table.get_partition_schema().await.unwrap();
        let filters = vec![Filter::try_from(filter).unwrap()];
        let file_pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        let as_of = hudi_table.timeline.get_latest_commit_time().unwrap();
        (hudi_table, table_schema, file_pruner, as_of)
    }

    #[tokio::test]
    async fn fs_view_get_latest_file_slices() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();
        let fs_view = &hudi_table.file_system_view;

        let timeline_view = hudi_table
            .timeline
            .create_view_as_of(&latest_timestamp)
            .await
            .unwrap();
        let partition_pruner = PartitionPruner::empty();
        let file_pruner = FilePruner::empty();
        let table_schema = hudi_table.get_schema().await.unwrap();

        let file_slices = fs_view
            .get_file_slices(
                &partition_pruner,
                &file_pruner,
                &table_schema,
                &timeline_view,
                None,
                None,
                false,
            )
            .await
            .unwrap();

        assert_eq!(file_slices.len(), 1);
        let file_ids = file_slices
            .iter()
            .map(|fsl| fsl.file_id())
            .collect::<Vec<_>>();
        assert_eq!(file_ids, vec!["a079bdb3-731c-4894-b855-abfcd6921007-0"]);
        for fsl in file_slices.iter() {
            let metadata = fsl
                .base_file
                .as_ref()
                .unwrap()
                .file_metadata
                .as_ref()
                .unwrap();
            assert!(metadata.size > 0);
        }
    }

    #[tokio::test]
    async fn fs_view_get_latest_file_slices_with_estimator_populates_estimated_metadata() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();
        let fs_view = &hudi_table.file_system_view;

        let timeline_view = hudi_table
            .timeline
            .create_view_as_of(&latest_timestamp)
            .await
            .unwrap();
        let partition_pruner = PartitionPruner::empty();
        let file_pruner = FilePruner::empty();
        let table_schema = hudi_table.get_schema().await.unwrap();
        let estimator = hudi_table.get_or_init_estimator(&latest_timestamp).await;
        assert!(
            estimator.is_some(),
            "Expected estimator for parquet sample table"
        );

        let file_slices = fs_view
            .get_file_slices(
                &partition_pruner,
                &file_pruner,
                &table_schema,
                &timeline_view,
                None,
                estimator,
                false,
            )
            .await
            .unwrap();

        assert!(!file_slices.is_empty());
        for fsl in file_slices.iter() {
            let metadata = fsl
                .base_file
                .as_ref()
                .unwrap()
                .file_metadata
                .as_ref()
                .unwrap();
            assert!(metadata.size > 0);
            assert!(metadata.byte_size > 0);
            assert!(metadata.num_records > 0);
        }
    }

    #[tokio::test]
    async fn fs_view_get_latest_file_slices_with_replace_commit() {
        let base_url = SampleTable::V6SimplekeygenNonhivestyleOverwritetable.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();

        let partition_counts = partition_counts_as_of(&hudi_table, &latest_timestamp).await;
        assert_eq!(
            partition_counts.values().sum::<usize>(),
            1,
            "Latest snapshot should have one surviving file slice after replacecommit pruning"
        );
        let file_slices = file_slices_as_of(&hudi_table, &latest_timestamp).await;

        assert_eq!(file_slices.len(), 1);
        let file_ids = file_slices
            .iter()
            .map(|fsl| fsl.file_id())
            .collect::<Vec<_>>();
        assert_eq!(file_ids, vec!["ebcb261d-62d3-4895-90ec-5b3c9622dff4-0"]);
        for fsl in file_slices.iter() {
            let metadata = fsl
                .base_file
                .as_ref()
                .unwrap()
                .file_metadata
                .as_ref()
                .unwrap();
            assert!(metadata.size > 0);
        }
    }

    #[tokio::test]
    async fn fs_view_get_file_slices_with_v9_replace_commit() {
        let base_url = SampleTable::V9TxnsSimpleOverwrite.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();
        let latest_counts = partition_counts_as_of(&hudi_table, &latest_timestamp).await;
        assert_eq!(
            latest_counts,
            BTreeMap::from([
                ("apac".to_string(), 1usize),
                ("eu".to_string(), 1usize),
                ("us".to_string(), 1usize),
            ])
        );

        let commits = hudi_table
            .timeline
            .get_completed_commits(false)
            .await
            .unwrap();
        assert_eq!(commits.len(), 2);
        let partition_counts =
            partition_counts_as_of(&hudi_table, &commits[1].requested_time).await;
        assert_eq!(
            partition_counts,
            BTreeMap::from([
                ("apac".to_string(), 1usize),
                ("eu".to_string(), 2usize),
                ("us".to_string(), 2usize),
            ])
        );

        let replacecommits = hudi_table
            .timeline
            .get_completed_replacecommits(false)
            .await
            .unwrap();
        assert_eq!(replacecommits.len(), 1);
        let replace_counts =
            partition_counts_as_of(&hudi_table, &replacecommits[0].requested_time).await;
        assert_eq!(replace_counts, latest_counts);
    }

    #[tokio::test]
    async fn fs_view_load_file_groups_from_metadata_records() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();
        let timeline_view = hudi_table
            .timeline
            .create_view_as_of(&latest_timestamp)
            .await
            .unwrap();
        let partition_pruner = PartitionPruner::empty();
        let file_pruner = FilePruner::empty();
        let table_schema = hudi_table.get_schema().await.unwrap();
        let file_name =
            "a079bdb3-731c-4894-b855-abfcd6921007-0_0-203-274_20240418173551906.parquet";
        let records = HashMap::from([create_files_partition_record("", file_name, 1024)]);

        let file_groups = hudi_table
            .file_system_view
            .load_file_groups(
                &partition_pruner,
                &file_pruner,
                &table_schema,
                &timeline_view,
                Some(&records),
                None,
                None,
            )
            .await
            .unwrap();

        assert_eq!(file_groups.len(), 1);
        assert_eq!(file_groups[0].1.len(), 1);
    }

    #[tokio::test]
    async fn fs_view_apply_stats_pruning_returns_early_for_non_parquet_base_format() {
        let temp_dir = tempdir().unwrap();
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let fs_view =
            new_fs_view_with_base_path_and_format(&base_url, BaseFileFormatValue::HFile.as_ref())
                .await;

        let table_base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let table = Table::new(table_base_url.as_str()).await.unwrap();
        let table_schema = table.get_schema().await.unwrap();
        let partition_schema = table.get_partition_schema().await.unwrap();
        let filters = vec![Filter::try_from(("intField", ">=", "0")).unwrap()];
        let file_pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        assert!(!file_pruner.is_empty());
        let as_of = table.timeline.get_latest_commit_time().unwrap();

        let file_group =
            FileGroup::new_with_base_file_name("fileid_0-0-1_20240418173551906.parquet", "")
                .unwrap();
        let retained = fs_view
            .apply_stats_pruning_from_footers(
                vec![file_group],
                &file_pruner,
                &table_schema,
                &as_of,
                Some(&BaseFileFormatValue::HFile),
            )
            .await;

        assert_eq!(retained.len(), 1);
    }

    #[tokio::test]
    async fn fs_view_apply_stats_pruning_keeps_non_matching_extension_files() {
        let (table, table_schema, file_pruner, as_of) =
            build_file_pruning_context(("intField", ">=", "0")).await;

        let file_group =
            FileGroup::new_with_base_file_name("fileid_0-0-1_20240418173551906.hfile", "").unwrap();
        let retained = table
            .file_system_view
            .apply_stats_pruning_from_footers(
                vec![file_group],
                &file_pruner,
                &table_schema,
                &as_of,
                None,
            )
            .await;

        assert_eq!(retained.len(), 1);
    }

    #[tokio::test]
    async fn fs_view_get_file_slices_with_non_empty_file_pruner() {
        use crate::storage::counting::CountingObjectStore;

        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let mut hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();
        let timeline_view = hudi_table
            .timeline
            .create_view_as_of(&latest_timestamp)
            .await
            .unwrap();
        let partition_schema = hudi_table.get_partition_schema().await.unwrap();
        let table_schema = hudi_table.get_schema().await.unwrap();
        let filters = vec![Filter::try_from(("intField", ">=", "0")).unwrap()];
        let partition_pruner = PartitionPruner::new(
            &filters,
            &partition_schema,
            hudi_table.hudi_configs.as_ref(),
        )
        .unwrap();
        let file_pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        assert!(!file_pruner.is_empty());

        let storage = &mut hudi_table.file_system_view.storage;
        let (store, counts) = CountingObjectStore::new(storage.object_store.clone());
        *storage = Storage::new_with_object_store(
            storage.base_url.as_ref().clone(),
            store,
            storage.hudi_configs.clone(),
        );

        let file_slices = hudi_table
            .file_system_view
            .get_file_slices(
                &partition_pruner,
                &file_pruner,
                &table_schema,
                &timeline_view,
                None,
                None,
                false,
            )
            .await
            .unwrap();

        assert_eq!(file_slices.len(), 1);
        let slice = &file_slices[0];
        assert_eq!(slice.file_id(), "a079bdb3-731c-4894-b855-abfcd6921007-0");
        assert!(slice.base_file_column_stats.is_some());
        let (heads, gets) = counts.requests_to(".parquet");
        assert_eq!(heads, 0, "the listing already gave the file size");
        assert!(gets > 0, "the footer must still be read");
    }

    #[tokio::test]
    async fn fs_view_get_latest_file_slices_with_partition_filters() {
        let base_url = SampleTable::V6ComplexkeygenHivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();
        let fs_view = &hudi_table.file_system_view;

        let timeline_view = hudi_table
            .timeline
            .create_view_as_of(&latest_timestamp)
            .await
            .unwrap();
        let partition_schema = hudi_table.get_partition_schema().await.unwrap();
        let table_schema = hudi_table.get_schema().await.unwrap();

        let filter_lt_20 = Filter::try_from(("byteField", "<", "20")).unwrap();
        let filter_eq_300 = Filter::try_from(("shortField", "=", "300")).unwrap();
        let partition_pruner = PartitionPruner::new(
            &[filter_lt_20, filter_eq_300],
            &partition_schema,
            hudi_table.hudi_configs.as_ref(),
        )
        .unwrap();

        let file_pruner = FilePruner::empty();

        let file_slices = fs_view
            .get_file_slices(
                &partition_pruner,
                &file_pruner,
                &table_schema,
                &timeline_view,
                None,
                None,
                false,
            )
            .await
            .unwrap();

        assert_eq!(file_slices.len(), 1);

        let file_ids = file_slices
            .iter()
            .map(|fsl| fsl.file_id())
            .collect::<Vec<_>>();
        assert_eq!(file_ids, vec!["a22e8257-e249-45e9-ba46-115bc85adcba-0"]);
        for fsl in file_slices.iter() {
            let metadata = fsl
                .base_file
                .as_ref()
                .unwrap()
                .file_metadata
                .as_ref()
                .unwrap();
            assert!(metadata.size > 0);
        }
    }

    #[tokio::test]
    async fn fs_view_load_file_groups_from_metadata_records_respects_partition_pruner() {
        let base_url = SampleTable::V6SimplekeygenNonhivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();
        let timeline_view = hudi_table
            .timeline
            .create_view_as_of(&latest_timestamp)
            .await
            .unwrap();
        let partition_schema = hudi_table.get_partition_schema().await.unwrap();
        let table_schema = hudi_table.get_schema().await.unwrap();
        let partition_filters = vec![Filter::try_from(("byteField", "=", "10")).unwrap()];
        let partition_pruner = PartitionPruner::new(
            &partition_filters,
            &partition_schema,
            hudi_table.hudi_configs.as_ref(),
        )
        .unwrap();
        let file_pruner = FilePruner::empty();

        let file_name_10 =
            "97de74b1-2a8e-4bb7-874c-0a74e1f42a77-0_0-119-166_20240418172804498.parquet";
        let file_name_20 =
            "76e0556b-390d-4249-b7ad-9059e2bc2cbd-0_0-98-141_20240418172802262.parquet";
        let records = HashMap::from([
            create_files_partition_record("10", file_name_10, 1024),
            create_files_partition_record("20", file_name_20, 1024),
        ]);

        let file_groups = hudi_table
            .file_system_view
            .load_file_groups(
                &partition_pruner,
                &file_pruner,
                &table_schema,
                &timeline_view,
                Some(&records),
                None,
                None,
            )
            .await
            .unwrap();

        let partitions: Vec<&str> = file_groups.iter().map(|(p, _)| p.as_str()).collect();
        assert_eq!(partitions, vec!["10"]);
    }

    #[tokio::test]
    async fn fs_view_apply_stats_pruning_keeps_file_when_footer_stats_fail_to_load() {
        let (hudi_table, table_schema, file_pruner, as_of) =
            build_file_pruning_context(("intField", ">=", "0")).await;

        let missing_file_group = FileGroup::new_with_base_file_name(
            "a079bdb3-731c-4894-b855-abfcd6921007-0_0-999-999_20240418173551906.parquet",
            "",
        )
        .unwrap();
        let retained = hudi_table
            .file_system_view
            .apply_stats_pruning_from_footers(
                vec![missing_file_group],
                &file_pruner,
                &table_schema,
                &as_of,
                Some(&BaseFileFormatValue::Parquet),
            )
            .await;

        assert_eq!(retained.len(), 1);
    }

    #[tokio::test]
    async fn fs_view_apply_stats_pruning_falls_back_to_head_for_missing_or_stale_size() {
        use crate::storage::counting::CountingObjectStore;

        const FILE_NAME: &str =
            "a079bdb3-731c-4894-b855-abfcd6921007-0_0-203-274_20240418173551906.parquet";
        let (mut hudi_table, table_schema, file_pruner, as_of) =
            build_file_pruning_context(("intField", ">", "1000000")).await;
        let fs_view = &mut hudi_table.file_system_view;
        let (store, counts) = CountingObjectStore::new(fs_view.storage.object_store.clone());
        fs_view.storage = Storage::new_with_object_store(
            fs_view.storage.base_url.as_ref().clone(),
            store,
            fs_view.hudi_configs.clone(),
        );

        for known_size in [None, Some(0), Some(1)] {
            let mut file_group = FileGroup::new_with_base_file_name(FILE_NAME, "").unwrap();
            let base_file = file_group
                .get_file_slice_mut_as_of(&as_of)
                .unwrap()
                .base_file
                .as_mut()
                .unwrap();
            base_file.file_metadata = known_size.map(|size| FileMetadata::new(FILE_NAME, size));

            let heads_before = counts.requests_to(FILE_NAME).0;
            let retained = fs_view
                .apply_stats_pruning_from_footers(
                    vec![file_group],
                    &file_pruner,
                    &table_schema,
                    &as_of,
                    Some(&BaseFileFormatValue::Parquet),
                )
                .await;

            assert!(retained.is_empty(), "listed size: {known_size:?}");
            assert_eq!(counts.requests_to(FILE_NAME).0 - heads_before, 1);
        }
    }

    #[tokio::test]
    async fn fs_view_apply_stats_pruning_reads_footers_concurrently() {
        use crate::storage::counting::CountingObjectStore;

        let (mut hudi_table, table_schema, file_pruner, as_of) =
            build_file_pruning_context(("intField", ">", "0")).await;
        let fs_view = &mut hudi_table.file_system_view;
        let (store, counts) = CountingObjectStore::new(fs_view.storage.object_store.clone());
        fs_view.storage = Storage::new_with_object_store(
            fs_view.storage.base_url.as_ref().clone(),
            store,
            fs_view.hudi_configs.clone(),
        );

        let file_groups: Vec<FileGroup> = (0..4)
            .map(|_| {
                FileGroup::new_with_base_file_name(
                    "a079bdb3-731c-4894-b855-abfcd6921007-0_0-203-274_20240418173551906.parquet",
                    "",
                )
                .unwrap()
            })
            .collect();
        let retained = fs_view
            .apply_stats_pruning_from_footers(
                file_groups,
                &file_pruner,
                &table_schema,
                &as_of,
                Some(&BaseFileFormatValue::Parquet),
            )
            .await;

        assert_eq!(retained.len(), 4);
        assert!(
            counts.max_in_flight() > 1,
            "footer reads should overlap, but at most {} was in flight",
            counts.max_in_flight()
        );
    }

    #[tokio::test]
    async fn fs_view_apply_stats_pruning_keeps_file_group_without_slice_as_of_timestamp() {
        let (hudi_table, table_schema, file_pruner, _) =
            build_file_pruning_context(("intField", ">", "1000000")).await;

        let file_group = FileGroup::new_with_base_file_name(
            "a079bdb3-731c-4894-b855-abfcd6921007-0_0-203-274_20240418173551906.parquet",
            "",
        )
        .unwrap();
        let retained = hudi_table
            .file_system_view
            .apply_stats_pruning_from_footers(
                vec![file_group],
                &file_pruner,
                &table_schema,
                "19700101000000",
                Some(&BaseFileFormatValue::Parquet),
            )
            .await;

        assert_eq!(retained.len(), 1);
    }

    #[test]
    fn fs_view_collect_file_slices_orders_by_partition_then_file_id() {
        let file_group = |file_id: &str, partition: &str| {
            FileGroup::new_with_base_file_name(
                &format!("{file_id}_0-1-1_20240101000000000.parquet"),
                partition,
            )
            .unwrap()
        };
        // Listed out of order, as a hash-ordered listing hands them over.
        let listed = vec![
            (
                "p2".to_string(),
                vec![file_group("fg-b-0", "p2"), file_group("fg-a-0", "p2")],
            ),
            (
                "p1".to_string(),
                vec![file_group("fg-c-0", "p1"), file_group("fg-a-0", "p1")],
            ),
        ];
        let timeline_view = TimelineView::new(
            "99999999999999999".to_string(),
            None,
            &[],
            std::collections::HashSet::new(),
            &Arc::new(HudiConfigs::empty()),
        );

        let slices = FileSystemView::collect_file_slices(&listed, &timeline_view);

        let order: Vec<(&str, &str)> = slices
            .iter()
            .map(|s| (s.partition_path.as_str(), s.file_id()))
            .collect();
        assert_eq!(
            order,
            vec![
                ("p1", "fg-a-0"),
                ("p1", "fg-c-0"),
                ("p2", "fg-a-0"),
                ("p2", "fg-b-0")
            ]
        );
    }

    #[tokio::test]
    async fn fs_view_get_file_slices_with_metadata_table() {
        let table_path = QuickstartTripsTable::V8Trips8I3U1D.path_to_mor_avro();
        let hudi_table = Table::new(&table_path).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();
        let timeline_view = hudi_table
            .timeline
            .create_view_as_of(&latest_timestamp)
            .await
            .unwrap();
        let partition_schema = hudi_table.get_partition_schema().await.unwrap();
        let partition_pruner =
            PartitionPruner::new(&[], &partition_schema, hudi_table.hudi_configs.as_ref()).unwrap();
        let file_pruner = FilePruner::empty();
        let table_schema = hudi_table.get_schema().await.unwrap();
        let metadata_table = hudi_table.get_or_init_metadata_table().await.unwrap();
        // The real set, not an empty one. Passing no set used to be possible and
        // meant "admit no metadata log blocks", so this test could pass while
        // reading a metadata table it had filtered down to nothing.
        let valid_instants = hudi_table
            .valid_instant_timestamps(metadata_table)
            .await
            .unwrap();
        assert!(
            !valid_instants.is_empty(),
            "the fixture must yield a non-empty valid-instant set, or this reads nothing"
        );
        let files = metadata_table
            .fetch_files_partition_records(&partition_pruner, &valid_instants)
            .await
            .unwrap();

        let file_slices = hudi_table
            .file_system_view
            .get_file_slices(
                &partition_pruner,
                &file_pruner,
                &table_schema,
                &timeline_view,
                Some(MetadataListing {
                    table: metadata_table,
                    valid_instants: &valid_instants,
                    files: &files,
                    column_stats: None,
                }),
                None,
                false,
            )
            .await
            .unwrap();

        assert!(!file_slices.is_empty());
    }

    /// The `column_stats` lookup of a filtered plan lists the partition and then
    /// only GETs: no HEAD before a whole-file read, and no listing of the
    /// metadata timeline, whose loaded copy on the planner's metadata table
    /// handle fences the base files instead. The pruned plan matches footer
    /// pruning over a storage listing.
    ///
    /// Only the data table's storage is counted, which is where the lookup
    /// reads; the metadata table handle reads through its own.
    #[tokio::test]
    async fn fs_view_mdt_column_stats_pruning_reads_without_head_or_timeline_listing() {
        use crate::config::read_options::ReadOptions;
        use crate::storage::counting::CountingObjectStore;

        fn base_file_names(file_slices: Vec<FileSlice>) -> Vec<String> {
            let mut names: Vec<String> = file_slices
                .iter()
                .filter_map(|fs| fs.base_file.as_ref().map(|b| b.file_name()))
                .collect();
            names.sort();
            names
        }

        let base_url = SampleTable::V9TxnsSimpleMeta.url_to_cow();
        let options = ReadOptions::new()
            .with_filters([("txn_ts", ">=", "1700800000000")])
            .unwrap();

        let footer_table =
            Table::new_with_options(base_url.as_str(), [("hoodie.metadata.enable", "false")])
                .await
                .unwrap();
        let expected = base_file_names(footer_table.get_file_slices(&options).await.unwrap());
        let unfiltered = base_file_names(
            footer_table
                .get_file_slices(&ReadOptions::new())
                .await
                .unwrap(),
        );
        assert!(
            !expected.is_empty() && expected.len() < unfiltered.len(),
            "the filter must prune some files but not all: {expected:?} of {unfiltered:?}"
        );

        let mut table = Table::new(base_url.as_str()).await.unwrap();
        assert!(table.is_metadata_table_enabled());
        // Warm the per-table caches (metadata table handle, footer-sampled
        // estimator), so the requests counted below are the column_stats lookup.
        table.get_file_slices(&ReadOptions::new()).await.unwrap();
        let storage = table.file_system_view.storage.clone();
        let (store, counts) = CountingObjectStore::new(storage.object_store.clone());
        table.file_system_view.storage = Storage::new_with_object_store(
            storage.base_url.as_ref().clone(),
            store,
            storage.hudi_configs.clone(),
        );

        let actual = base_file_names(table.get_file_slices(&options).await.unwrap());
        assert_eq!(actual, expected);

        let listed = counts.listed_prefixes();
        assert!(
            listed
                .iter()
                .any(|prefix| prefix.ends_with(".hoodie/metadata/column_stats")),
            "the column_stats partition must be listed: {listed:?}"
        );
        assert!(
            !listed
                .iter()
                .any(|prefix| prefix.contains(".hoodie/metadata/.hoodie")),
            "the column_stats lookup must not list the metadata timeline: {listed:?}"
        );
        assert_eq!(counts.heads(), 0, "no HEAD before a whole-file read");
        assert!(counts.gets() > 0);
    }

    /// Base files of the same name in two partitions, as caller-assigned file
    /// ids produce, are each pruned by their own partition's column_stats.
    #[tokio::test]
    async fn fs_view_mdt_column_stats_pruning_matches_files_by_partition() {
        use crate::config::read_options::ReadOptions;
        use crate::metadata::commit::HoodieWriteStat;
        use crate::timeline::instant::Action;
        use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field};

        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        assert!(
            table
                .get_metadata_table_partitions()
                .contains(&"column_stats".to_string())
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));

        // One commit writes file group `group-0` to both partitions.
        let storage = table.file_system_view.storage.clone();
        let instant = crate::write::append::generate_instant_time(
            &crate::write::metadata::timeline_timezone(&table.hudi_configs),
        )
        .await;
        crate::write::fence_timeline_instant(
            storage.as_ref(),
            &crate::write::append::timeline_dir(&table),
            &instant,
            Action::Commit,
            Vec::new(),
            crate::write::inflight_commit_metadata_bytes("INSERT", true).unwrap(),
        )
        .await
        .unwrap();
        let file_name = format!("group-0_0-1-0_{instant}.parquet");
        let mut updates = crate::write::MetadataTableUpdates::default();
        let mut write_stats = Vec::new();
        for (id, city, value) in [("a", "sf", 1), ("b", "nyc", 2)] {
            let partition = format!("city={city}");
            let rows = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec![id])),
                    Arc::new(StringArray::from(vec![city])),
                    Arc::new(Int64Array::from(vec![value])),
                ],
            )
            .unwrap();
            let prepared = crate::write::append::prepare_batches_for_write(
                &table.hudi_configs,
                &[rows],
                &instant,
                &file_name,
            )
            .unwrap();
            crate::write::ensure_partition_metadata(storage.as_ref(), &partition, &instant)
                .await
                .unwrap();
            let path = format!("{partition}/{file_name}");
            let output = crate::write::parquet_file_task(
                storage.clone(),
                parquet::file::properties::WriterProperties::default(),
                None,
                move || Ok(prepared),
                path.clone(),
                true,
                None,
            )
            .await
            .unwrap();
            updates
                .column_stats
                .push(crate::write::metadata::StatsFileUpdate {
                    partition_path: partition.clone(),
                    file_name: file_name.clone(),
                    ranges: output.ranges.unwrap(),
                });
            updates
                .files
                .push((partition.clone(), file_name.clone(), output.size, false));
            write_stats.push(HoodieWriteStat {
                file_id: Some("group-0".to_string()),
                path: Some(path),
                base_file: Some(file_name.clone()),
                prev_commit: Some("null".to_string()),
                num_writes: Some(1),
                num_inserts: Some(1),
                total_write_bytes: Some(output.size),
                file_size_in_bytes: Some(output.size),
                partition_path: Some(partition),
                ..Default::default()
            });
        }
        let commit_bytes = crate::write::commit_metadata_bytes(
            &table,
            "INSERT",
            crate::write::stats_by_partition(write_stats),
            None,
            schema.as_ref(),
        )
        .unwrap();
        crate::write::complete_write(
            &mut table,
            &instant,
            Action::Commit,
            commit_bytes,
            schema.as_ref(),
            updates,
            &[],
        )
        .await
        .unwrap();

        let ids = |batches: Vec<RecordBatch>| -> Vec<String> {
            let mut ids: Vec<String> = batches
                .iter()
                .flat_map(|batch| {
                    let column = batch.column_by_name("id").unwrap();
                    let column = column.as_any().downcast_ref::<StringArray>().unwrap();
                    (0..column.len())
                        .map(|row| column.value(row).to_string())
                        .collect::<Vec<_>>()
                })
                .collect();
            ids.sort();
            ids
        };
        let base_path = dir.path().to_str().unwrap();
        assert_eq!(
            ids(Table::new(base_path)
                .await
                .unwrap()
                .read(&ReadOptions::new())
                .await
                .unwrap()),
            ["a", "b"]
        );
        // Repeated with fresh handles, since hash map order varies per read.
        for _ in 0..10 {
            for (value, expected) in [("1", "a"), ("2", "b")] {
                let table = Table::new(base_path).await.unwrap();
                let options = ReadOptions::new()
                    .with_filters([("value", "=", value)])
                    .unwrap();
                assert_eq!(
                    ids(table.read(&options).await.unwrap()),
                    [expected],
                    "value = {value}"
                );
            }
        }
    }

    #[tokio::test]
    async fn fs_view_get_file_slices_without_metadata_table_lists_storage() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();
        let timeline_view = hudi_table
            .timeline
            .create_view_as_of(&latest_timestamp)
            .await
            .unwrap();
        let partition_pruner = PartitionPruner::empty();
        let file_pruner = FilePruner::empty();
        let table_schema = hudi_table.get_schema().await.unwrap();

        let file_slices = hudi_table
            .file_system_view
            .get_file_slices(
                &partition_pruner,
                &file_pruner,
                &table_schema,
                &timeline_view,
                None,
                None,
                false,
            )
            .await
            .unwrap();

        assert_eq!(file_slices.len(), 1);
    }

    #[tokio::test]
    async fn fs_view_apply_stats_pruning_populates_metadata_for_retained_files() {
        let (hudi_table, table_schema, file_pruner, as_of) =
            build_file_pruning_context(("intField", ">=", "0")).await;

        let file_group = FileGroup::new_with_base_file_name(
            "a079bdb3-731c-4894-b855-abfcd6921007-0_0-203-274_20240418173551906.parquet",
            "",
        )
        .unwrap();
        let retained = hudi_table
            .file_system_view
            .apply_stats_pruning_from_footers(
                vec![file_group],
                &file_pruner,
                &table_schema,
                &as_of,
                None,
            )
            .await;

        assert_eq!(retained.len(), 1);
        let fsl = retained[0].get_file_slice_as_of(&as_of).unwrap();
        let file_metadata = fsl
            .base_file
            .as_ref()
            .unwrap()
            .file_metadata
            .as_ref()
            .unwrap();
        assert!(file_metadata.size > 0);
        assert!(file_metadata.num_records > 0);
        assert!(fsl.base_file_column_stats.is_some());
    }

    #[tokio::test]
    async fn fs_view_load_file_groups_returns_error_for_invalid_base_file_format() {
        let base_url = SampleTable::V6Nonpartitioned.url_to_cow();
        let hudi_configs = Arc::new(HudiConfigs::new([
            (BasePath.as_ref(), base_url.as_str()),
            (BaseFileFormat.as_ref(), "orc"),
        ]));
        let storage = Storage::new(Arc::new(HashMap::new()), hudi_configs.clone()).unwrap();
        let fs_view = FileSystemView::new(hudi_configs, storage);

        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();
        let timeline_view = hudi_table
            .timeline
            .create_view_as_of(&latest_timestamp)
            .await
            .unwrap();
        let partition_pruner = PartitionPruner::empty();
        let file_pruner = FilePruner::empty();
        let table_schema = hudi_table.get_schema().await.unwrap();

        let result = fs_view
            .load_file_groups(
                &partition_pruner,
                &file_pruner,
                &table_schema,
                &timeline_view,
                None,
                None,
                None,
            )
            .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn fs_view_get_file_slices_excludes_partitions_outside_pruner() {
        let base_url = SampleTable::V6SimplekeygenNonhivestyle.url_to_cow();
        let hudi_table = Table::new(base_url.as_str()).await.unwrap();
        let latest_timestamp = hudi_table.timeline.get_latest_commit_time().unwrap();
        let timeline_view = hudi_table
            .timeline
            .create_view_as_of(&latest_timestamp)
            .await
            .unwrap();
        let partition_schema = hudi_table.get_partition_schema().await.unwrap();
        let table_schema = hudi_table.get_schema().await.unwrap();

        let all_slices = hudi_table
            .file_system_view
            .get_file_slices(
                &PartitionPruner::empty(),
                &FilePruner::empty(),
                &table_schema,
                &timeline_view,
                None,
                None,
                false,
            )
            .await
            .unwrap();
        let all_partitions: std::collections::HashSet<_> =
            all_slices.iter().map(|fsl| &fsl.partition_path).collect();
        assert!(all_partitions.len() > 1);

        let partition_filters = vec![Filter::try_from(("byteField", "=", "10")).unwrap()];
        let partition_pruner = PartitionPruner::new(
            &partition_filters,
            &partition_schema,
            hudi_table.hudi_configs.as_ref(),
        )
        .unwrap();
        let file_slices = hudi_table
            .file_system_view
            .get_file_slices(
                &partition_pruner,
                &FilePruner::empty(),
                &table_schema,
                &timeline_view,
                None,
                None,
                false,
            )
            .await
            .unwrap();

        let returned_partitions: std::collections::HashSet<_> =
            file_slices.iter().map(|fsl| &fsl.partition_path).collect();
        assert_eq!(returned_partitions.len(), 1);
        assert!(returned_partitions.contains(&"10".to_string()));
    }

    /// Parquet footer and MDT `column_stats` bounds can omit NaN from float
    /// min/max ranges, so both file-pruning paths must keep files with NaN rows
    /// for float predicates while still pruning on non-float predicates in
    /// mixed filters.
    #[tokio::test]
    async fn fs_view_stats_pruning_keeps_files_holding_nan_in_float_columns() {
        use crate::config::read_options::ReadOptions;
        use crate::config::util::empty_options;
        use crate::storage::counting::CountingObjectStore;
        use crate::storage::recording::{RequestKind, record_storage_requests};
        use arrow_array::{Array, Float32Array, Float64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field};

        let collect_ids = |batches: Vec<RecordBatch>| -> Vec<String> {
            let mut ids: Vec<String> = batches
                .iter()
                .flat_map(|batch| {
                    let col = batch
                        .column_by_name("id")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    (0..col.len())
                        .map(|i| col.value(i).to_string())
                        .collect::<Vec<_>>()
                })
                .collect();
            ids.sort();
            ids
        };

        for column_stats_enabled in [false, true] {
            let dir = tempdir().unwrap();
            let base_path = dir.path().to_str().unwrap();
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("f32_col", DataType::Float32, false),
                Field::new("f64_col", DataType::Float64, false),
            ]));

            let mut writer = Table::create(base_path)
                .with_table_name("nan_floats")
                .with_record_key_fields(["id"])
                .with_column_stats_enabled(column_stats_enabled)
                .with_option("hoodie.parquet.small.file.limit", "0")
                .create()
                .await
                .unwrap();

            let batch_pos_nan = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec!["a1", "a2", "a3"])),
                    Arc::new(Float32Array::from(vec![1.0_f32, f32::NAN, 10.0])),
                    Arc::new(Float64Array::from(vec![1.0_f64, f64::NAN, 10.0])),
                ],
            )
            .unwrap();
            let batch_neg_nan = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec!["b1", "b2", "b3"])),
                    Arc::new(Float32Array::from(vec![1.0_f32, -f32::NAN, 10.0])),
                    Arc::new(Float64Array::from(vec![1.0_f64, -f64::NAN, 10.0])),
                ],
            )
            .unwrap();
            writer.append([batch_pos_nan]).await.unwrap();
            writer.append([batch_neg_nan]).await.unwrap();

            let mut table = Table::new(base_path).await.unwrap();
            assert_eq!(
                table
                    .get_metadata_table_partitions()
                    .contains(&"column_stats".to_string()),
                column_stats_enabled
            );
            let all_slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
            assert_eq!(all_slices.len(), 2, "expected two separate base files");

            let read_unpruned = |options: ReadOptions| {
                let table = &table;
                let all_slices = &all_slices;
                async move {
                    let reader = table
                        .create_file_group_reader_with_options(Some(&options), empty_options())
                        .await
                        .unwrap();
                    let mut batches = Vec::new();
                    for slice in all_slices {
                        batches.push(reader.read_file_slice(slice, &options).await.unwrap());
                    }
                    collect_ids(batches)
                }
            };

            for (filters, expected_ids, expected_slices) in [
                (vec![("f64_col", ">", "50")], vec!["a2"], 2usize),
                (vec![("f64_col", "<", "0")], vec!["b2"], 2usize),
                (vec![("f32_col", ">", "50")], vec!["a2"], 2usize),
                (vec![("f32_col", "<", "0")], vec!["b2"], 2usize),
                (
                    vec![("id", ">=", "b1"), ("f64_col", "<", "0")],
                    vec!["b2"],
                    1usize,
                ),
            ] {
                let options = ReadOptions::new().with_filters(filters.clone()).unwrap();
                let pruned_ids = collect_ids(table.read(&options).await.unwrap());
                let unpruned_ids = read_unpruned(options.clone()).await;
                assert_eq!(
                    pruned_ids, expected_ids,
                    "column_stats={column_stats_enabled}, filters {filters:?}"
                );
                assert_eq!(
                    pruned_ids, unpruned_ids,
                    "column_stats={column_stats_enabled}, filters {filters:?}"
                );
                let planned_slices = table.get_file_slices(&options).await.unwrap();
                assert_eq!(
                    planned_slices.len(),
                    expected_slices,
                    "column_stats={column_stats_enabled}, filters {filters:?}"
                );
            }

            // Warm-table check: float-only filters skip Parquet footer reads on
            // both paths and skip MDT column_stats lookups when enabled.
            let storage = table.file_system_view.storage.clone();
            let (store, counts) = CountingObjectStore::new(storage.object_store.clone());
            table.file_system_view.storage = Storage::new_with_object_store(
                storage.base_url.as_ref().clone(),
                store,
                storage.hudi_configs.clone(),
            );

            let float_only = ReadOptions::new()
                .with_filters([("f64_col", "<", "0")])
                .unwrap();
            let float_only_slices = table.get_file_slices(&float_only).await.unwrap();
            assert_eq!(
                float_only_slices.len(),
                2,
                "column_stats={column_stats_enabled}"
            );
            assert!(
                float_only_slices
                    .iter()
                    .all(|slice| slice.base_file_column_stats.is_none()),
                "column_stats={column_stats_enabled}: float-only filters should not populate footer stats"
            );
            assert_eq!(
                counts.requests_to(".parquet"),
                (0, 0),
                "column_stats={column_stats_enabled}: float-only filters should not fetch Parquet footers"
            );

            if column_stats_enabled {
                assert_eq!(counts.gets(), 0);
                assert_eq!(counts.heads(), 0);
                assert!(
                    !counts
                        .listed_prefixes()
                        .iter()
                        .any(|p| p.contains("column_stats")),
                    "float-only filters should not list column_stats: {:?}",
                    counts.listed_prefixes()
                );

                let mixed = ReadOptions::new()
                    .with_filters([("id", ">=", "b1"), ("f64_col", "<", "0")])
                    .unwrap();
                assert_eq!(table.get_file_slices(&mixed).await.unwrap().len(), 1);
                assert!(
                    counts
                        .listed_prefixes()
                        .iter()
                        .any(|p| p.ends_with(".hoodie/metadata/column_stats")),
                    "mixed filters should prune via MDT column_stats: {:?}",
                    counts.listed_prefixes()
                );
                assert!(counts.gets() > 0);
                assert_eq!(
                    counts.requests_to(".parquet"),
                    (0, 0),
                    "mixed filters should not fall back to Parquet footers"
                );

                // Cold-table check: read_metadata_snapshot skips reading
                // column_stats files for float-only filters.
                let recording = record_storage_requests(std::time::Duration::ZERO, false);
                let cold_table = Table::new(base_path).await.unwrap();
                assert_eq!(
                    cold_table.get_file_slices(&float_only).await.unwrap().len(),
                    2
                );
                let column_stats_gets: Vec<_> = recording
                    .log
                    .requests()
                    .into_iter()
                    .filter(|r| {
                        r.kind == RequestKind::Get
                            && r.path.contains("/.hoodie/metadata/column_stats/")
                    })
                    .collect();
                drop(recording);
                assert!(
                    column_stats_gets.is_empty(),
                    "cold float-only plan should not read column_stats files: {column_stats_gets:#?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn test_lists_file_groups_of_the_snapshot() {
        let table = Table::new(SampleTable::V6Nonpartitioned.url_to_cow().as_str())
            .await
            .unwrap();
        let as_of = table.timeline.get_latest_commit_time().unwrap();
        let slices = file_slices_as_of(&table, &as_of).await;
        let file_id = slices[0].file_id();
        let listed = |names: Vec<String>| {
            let info = |name: String| (name.clone(), HoodieMetadataFileInfo::new(name, 1, false));
            HashMap::from([(
                String::new(),
                FilesPartitionRecord {
                    key: String::new(),
                    record_type: MetadataRecordType::Files,
                    files: names.into_iter().map(info).collect(),
                },
            )])
        };
        let file = slices[0].base_file.as_ref().unwrap().file_name();
        let lists = |files: &HashMap<String, FilesPartitionRecord>, group, replaced| {
            let excluded = if replaced {
                std::collections::HashSet::from([FileGroup::new(
                    file_id.to_string(),
                    String::new(),
                )])
            } else {
                Default::default()
            };
            let view = TimelineView::new(
                as_of.clone(),
                None,
                &table.timeline.completed_commits,
                excluded,
                &table.hudi_configs,
            );
            table
                .file_system_view
                .lists_file_groups(files, &view, &[group])
                .unwrap()
        };
        let files = listed(vec![file.clone()]);
        assert!(lists(&files, ("", file_id), false));
        // Replaced, of another partition, or not listed at all.
        assert!(!lists(&files, ("", file_id), true));
        assert!(!lists(&files, ("p", file_id), false));
        assert!(!lists(&listed(vec![]), ("", file_id), false));
        // An id is matched whole.
        assert!(!lists(&files, ("", &file_id[..8]), false));
    }
}
