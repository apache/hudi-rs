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

//! `Table::get_file_groups` and `Table::get_file_group`: every retained file
//! slice, compared with what Java's `show fsview all` lists for the same
//! fixtures.

use hudi_core::error::Result;
use hudi_core::file_group::FileGroup;
use hudi_core::metadata::compaction::CompactionPlan;
use hudi_core::table::{ReadOptions, Table};
use hudi_test::{FreshTable, QuickstartTripsTable, SampleTable, TableFormat};
use std::path::Path;

/// One slice as `(base instant, base file name or "", sorted log file names)`.
type Slice = (String, String, Vec<String>);

fn slices(file_group: &FileGroup) -> Vec<Slice> {
    file_group
        .file_slices
        .values()
        .map(|slice| {
            let mut logs: Vec<String> = slice.log_files.iter().map(|l| l.file_name()).collect();
            logs.sort();
            (
                slice.base_instant_time().to_string(),
                slice
                    .base_file
                    .as_ref()
                    .map(|b| b.file_name())
                    .unwrap_or_default(),
                logs,
            )
        })
        .collect()
}

fn slice(instant: &str, base_file: &str, logs: &[&str]) -> Slice {
    (
        instant.to_string(),
        base_file.to_string(),
        logs.iter().map(|l| l.to_string()).collect(),
    )
}

/// Opens the table at `path`, listing through its metadata table or, with
/// `metadata_table` false, from storage as `hoodie.metadata.enable=false` asks.
async fn open(path: &str, metadata_table: bool) -> Result<Table> {
    Table::new_with_options(
        path,
        [("hoodie.metadata.enable", metadata_table.to_string())],
    )
    .await
}

/// Each file group's id and slices; [`FileGroup`]'s equality compares the id only.
fn listing(file_groups: &[FileGroup]) -> Vec<(String, String, Vec<Slice>)> {
    file_groups
        .iter()
        .map(|fg| (fg.partition_path.clone(), fg.file_id.clone(), slices(fg)))
        .collect()
}

fn group<'a>(file_groups: &'a [FileGroup], partition: &str, file_id: &str) -> &'a FileGroup {
    file_groups
        .iter()
        .find(|fg| fg.partition_path == partition && fg.file_id == file_id)
        .unwrap_or_else(|| panic!("no file group {partition}/{file_id}"))
}

/// The flags of every file group that has one, keyed by `partition/file id`.
fn flags(file_groups: &[FileGroup]) -> Vec<(String, [Option<&str>; 3])> {
    file_groups
        .iter()
        .map(|fg| {
            (
                format!("{}/{}", fg.partition_path, fg.file_id),
                [
                    fg.pending_compaction_instant.as_deref(),
                    fg.pending_clustering_instant.as_deref(),
                    fg.replaced_instant.as_deref(),
                ],
            )
        })
        .filter(|(_, flags)| flags.iter().any(Option::is_some))
        .collect()
}

/// A fresh copy of the merge-on-read `v9_txns_simple_meta` fixture with the
/// completed file of `instant_file` removed from its data timeline, which
/// leaves that table service pending.
fn v9_txns_simple_meta_without(instant_file: &str) -> FreshTable {
    let path = SampleTable::V9TxnsSimpleMeta.path_fresh(TableFormat::MorAvro);
    std::fs::remove_file(Path::new(&path).join(".hoodie/timeline").join(instant_file)).unwrap();
    path
}

const PENDING_COMPACTION_V6_FILE_ID: &str = "e8e01f4f-a736-41ea-af11-257ac36d86b7-0";

/// Java's `show fsview all --includeInflight true`: a slice at the pending
/// compaction's instant with the logs named for it, and the log named for the
/// base instant left with the base file (timeline layout 1 places by name).
#[tokio::test]
async fn test_get_file_groups_starts_a_slice_at_a_pending_compaction() -> Result<()> {
    let path = QuickstartTripsTable::MorPendingCompactionV6.path_to_mor_avro();
    let table = Table::new(&path).await?;
    let file_groups = table.get_file_groups(None).await?;
    assert_eq!(file_groups.len(), 1);
    let fg = &file_groups[0];
    let id = PENDING_COMPACTION_V6_FILE_ID;
    assert_eq!(
        slices(fg),
        [
            slice(
                "20261107230645098",
                &format!("{id}_0-16-19_20261107230645098.parquet"),
                &[&format!(".{id}_20261107230645098.log.1_0-31-42")],
            ),
            slice(
                "20261107230653491",
                "",
                &[
                    &format!(".{id}_20261107230653491.log.1_0-46-68"),
                    &format!(".{id}_20261107230653491.log.2_0-46-68"),
                ],
            ),
        ]
    );
    assert_eq!(
        fg.pending_compaction_instant.as_deref(),
        Some("20261107230653491")
    );
    assert_eq!(fg.pending_clustering_instant, None);

    // The latest-slice API keeps merging the pending compaction's logs into
    // the slice before it.
    let latest = table.get_file_slices(&ReadOptions::new()).await?;
    assert_eq!(latest.len(), 1);
    assert_eq!(latest[0].base_instant_time(), "20261107230645098");
    assert_eq!(latest[0].log_files.len(), 3);
    Ok(())
}

/// Older slices, and file groups a clustering or an insert overwrite replaced,
/// are listed as Java's `show fsview all` lists them, with the metadata table
/// on and off.
#[tokio::test]
async fn test_get_file_groups_lists_older_and_replaced_slices() -> Result<()> {
    let path = SampleTable::V9TxnsSimpleMeta.path_fresh(TableFormat::MorAvro);
    for metadata_table in [true, false] {
        let file_groups = open(&path, metadata_table)
            .await?
            .get_file_groups(None)
            .await?;
        let slice_count: usize = file_groups.iter().map(|fg| fg.file_slices.len()).sum();
        assert_eq!(slice_count, 14, "metadata table {metadata_table}");
        assert_eq!(
            slices(group(
                &file_groups,
                "region=apac",
                "c3b646cc-8602-47c5-b010-3fe002241298-0"
            )),
            [
                slice(
                    "20260307162557587",
                    "c3b646cc-8602-47c5-b010-3fe002241298-0_2-26-56_20260307162557587.parquet",
                    &[".c3b646cc-8602-47c5-b010-3fe002241298-0_20260307162611195.log.1_0-157-346"],
                ),
                slice(
                    "20260307162618152",
                    "c3b646cc-8602-47c5-b010-3fe002241298-0_1-236-591_20260307162618152.parquet",
                    &[],
                ),
            ]
        );
        let replaced: Vec<(String, &str)> = flags(&file_groups)
            .into_iter()
            .map(|(id, [compaction, clustering, replaced])| {
                assert_eq!((compaction, clustering), (None, None), "{id}");
                (
                    id[..id.find('/').unwrap() + 9].to_string(),
                    replaced.unwrap(),
                )
            })
            .collect();
        assert_eq!(
            replaced,
            [
                ("region=apac/4961954a".to_string(), "20260307162619269"),
                ("region=apac/c3b646cc".to_string(), "20260307162619269"),
                ("region=eu/5fa27133".to_string(), "20260307162614221"),
                ("region=eu/c86b1f8f".to_string(), "20260307162619269"),
                ("region=eu/c923cb31".to_string(), "20260307162614221"),
                ("region=us/3e93c8a9".to_string(), "20260307162619269"),
                ("region=us/9041822d".to_string(), "20260307162619269"),
            ],
            "metadata table {metadata_table}"
        );
    }
    Ok(())
}

/// A pending compaction whose base files are written but not committed: the
/// files are not listed, and its slice has no base file.
#[tokio::test]
async fn test_get_file_groups_flags_a_pending_compaction() -> Result<()> {
    let path = v9_txns_simple_meta_without("20260307162618152_20260307162619230.commit");
    for metadata_table in [true, false] {
        let file_groups = open(&path, metadata_table)
            .await?
            .get_file_groups(None)
            .await?;
        for (partition, file_id, base_file, log_file) in [
            (
                "region=apac",
                "c3b646cc-8602-47c5-b010-3fe002241298-0",
                "c3b646cc-8602-47c5-b010-3fe002241298-0_2-26-56_20260307162557587.parquet",
                ".c3b646cc-8602-47c5-b010-3fe002241298-0_20260307162611195.log.1_0-157-346",
            ),
            (
                "region=us",
                "3e93c8a9-fda0-4e8a-91dc-b4ade7dab76d-0",
                "3e93c8a9-fda0-4e8a-91dc-b4ade7dab76d-0_1-27-53_20260307162557587.parquet",
                ".3e93c8a9-fda0-4e8a-91dc-b4ade7dab76d-0_20260307162604102.log.1_0-52-126",
            ),
        ] {
            let fg = group(&file_groups, partition, file_id);
            assert_eq!(
                fg.pending_compaction_instant.as_deref(),
                Some("20260307162618152")
            );
            let listed = slices(fg);
            assert_eq!(listed.len(), 2, "{file_id}: {listed:?}");
            assert_eq!(listed[0].0, "20260307162557587");
            assert_eq!(listed[0].1, base_file);
            assert!(listed[0].2.contains(&log_file.to_string()));
            assert_eq!(listed[1], slice("20260307162618152", "", &[]));
        }
        assert_eq!(
            file_groups
                .iter()
                .filter(|fg| fg.pending_compaction_instant.is_some())
                .count(),
            2
        );
    }
    Ok(())
}

/// A pending clustering flags the file groups its plan reads, which are no
/// longer replaced, and lists none of the files it has written. The plan is a
/// `clustering.requested` file, or a `replacecommit.requested` one as timeline
/// layout 1 and writers before it write it.
#[tokio::test]
async fn test_get_file_groups_flags_a_pending_clustering() -> Result<()> {
    for action in ["clustering", "replacecommit"] {
        let path = v9_txns_simple_meta_without("20260307162619269_20260307162620442.replacecommit");
        let timeline = Path::new(&path).join(".hoodie/timeline");
        for state in ["requested", "inflight"] {
            std::fs::rename(
                timeline.join(format!("20260307162619269.clustering.{state}")),
                timeline.join(format!("20260307162619269.{action}.{state}")),
            )
            .unwrap();
        }
        for metadata_table in [true, false] {
            pending_clustering_case(&path, metadata_table).await?;
        }
    }
    Ok(())
}

async fn pending_clustering_case(path: &str, metadata_table: bool) -> Result<()> {
    {
        let file_groups = open(path, metadata_table)
            .await?
            .get_file_groups(None)
            .await?;
        let mut clustered: Vec<&str> = file_groups
            .iter()
            .filter(|fg| fg.pending_clustering_instant.as_deref() == Some("20260307162619269"))
            .map(|fg| {
                assert_eq!(fg.replaced_instant, None);
                &fg.file_id[..8]
            })
            .collect();
        clustered.sort();
        assert_eq!(
            clustered,
            ["3e93c8a9", "4961954a", "9041822d", "c3b646cc", "c86b1f8f"],
            "{path} metadata table {metadata_table}"
        );
        // The clustering's own file groups hold only uncommitted base files.
        for file_id in [
            "e5de8884-c15f-4225-8adf-4f15b351534b-0",
            "00667125-fd40-47a4-9aef-e5f065e3f29e-0",
            "4b63f708-eab3-4bdf-ba38-ce90f356fce2-0",
        ] {
            assert!(file_groups.iter().all(|fg| fg.file_id != file_id));
        }
        let slice_count: usize = file_groups.iter().map(|fg| fg.file_slices.len()).sum();
        assert_eq!(slice_count, 11, "{path} metadata table {metadata_table}");
    }
    Ok(())
}

/// A log file of a delta commit that never completed is in no slice when the
/// listing comes from storage, where Java's `show fsview all` keeps it.
#[tokio::test]
async fn test_get_file_groups_leaves_out_uncommitted_log_files() -> Result<()> {
    let path = QuickstartTripsTable::MorUncommittedLogV9.path_to_mor_avro();
    let file_groups = Table::new(&path).await?.get_file_groups(None).await?;
    let id = "cdd4ece5-4741-4a50-b2bf-fc67b019852f-0";
    assert_eq!(
        slices(group(&file_groups, "", id)),
        [slice(
            "20260815174513688",
            &format!("{id}_0-19-25_20260815174513688.parquet"),
            &[&format!(".{id}_20260815174516261.log.1_0-29-35")],
        )]
    );
    Ok(())
}

/// A partition, or one file group, is the same as the whole table's listing
/// narrowed to it; an unknown file group is `None`; a table with no commits
/// has no file groups.
#[tokio::test]
async fn test_get_file_groups_of_a_partition_and_one_file_group() -> Result<()> {
    let path = SampleTable::V6CleanKeepLatestCommits.path_to_cow();
    let table = Table::new(&path).await?;
    let all = table.get_file_groups(None).await?;
    let partition = table.get_file_groups(Some("byteField=10")).await?;
    let mut expected = listing(&all);
    expected.retain(|(partition, _, _)| partition == "byteField=10");
    assert_eq!(listing(&partition), expected);
    assert_eq!(partition.len(), 1);
    let fg = table
        .get_file_group("byteField=10", &partition[0].file_id)
        .await?
        .unwrap();
    assert_eq!(listing(std::slice::from_ref(&fg)), expected);
    let instants: Vec<String> = slices(&fg).into_iter().map(|s| s.0).collect();
    assert_eq!(instants, ["20261108073558818", "20261108073600657"]);
    assert!(
        table
            .get_file_group("byteField=20", &fg.file_id)
            .await?
            .is_none()
    );
    assert!(
        table
            .get_file_group("byteField=10", "missing-0")
            .await?
            .is_none()
    );
    assert!(
        table
            .get_file_groups(Some("byteField=99"))
            .await?
            .is_empty()
    );

    let empty = Table::new(&SampleTable::V8Empty.path_to_cow()).await?;
    assert!(empty.get_file_groups(None).await?.is_empty());
    Ok(())
}

/// A partition path with a leading or trailing `/` lists the same file
/// groups, with the same slices and flags, through the metadata table and
/// through storage.
#[tokio::test]
async fn test_get_file_groups_ignores_slashes_around_a_partition_path() -> Result<()> {
    let path = v9_txns_simple_meta_without("20260307162618152_20260307162619230.commit");
    for metadata_table in [true, false] {
        let table = open(&path, metadata_table).await?;
        let expected = table.get_file_groups(Some("region=apac")).await?;
        let expected_flags = format!("{:?}", flags(&expected));
        assert!(
            expected_flags.contains("Some(\"20260307162618152\")")
                && expected_flags.contains("Some(\"20260307162619269\")"),
            "a pending compaction and a replaced file group: {expected_flags}"
        );
        for partition_path in ["region=apac/", "/region=apac"] {
            let file_groups = table.get_file_groups(Some(partition_path)).await?;
            assert_eq!(
                listing(&file_groups),
                listing(&expected),
                "{partition_path}"
            );
            assert_eq!(
                format!("{:?}", flags(&file_groups)),
                expected_flags,
                "{partition_path} metadata table {metadata_table}"
            );
        }
        let id = &expected[0].file_id;
        assert_eq!(
            listing(&[table.get_file_group("region=apac/", id).await?.unwrap()]),
            listing(&expected[..1])
        );
    }
    Ok(())
}

/// A non-partitioned table's only partition is the empty path, through the
/// metadata table and through storage.
#[tokio::test]
async fn test_get_file_groups_of_a_non_partitioned_table() -> Result<()> {
    let path = SampleTable::V9NonpartitionedRollback.path_fresh(TableFormat::MorAvro);
    for metadata_table in [true, false] {
        let table = open(&path, metadata_table).await?;
        let all = table.get_file_groups(None).await?;
        assert_eq!(
            listing(&all),
            listing(&table.get_file_groups(Some("")).await?)
        );
        let slice_count: usize = all.iter().map(|fg| fg.file_slices.len()).sum();
        assert_eq!(slice_count, 2, "metadata table {metadata_table}");
    }
    Ok(())
}

/// With the metadata table on, the listing comes from its `files` partition,
/// including for a table with a pending table service: a base file deleted
/// from storage behind its back is still listed, and listed from storage only
/// with the metadata table off.
#[tokio::test]
async fn test_get_file_groups_lists_through_the_metadata_table() -> Result<()> {
    let base_file =
        "region=eu/694491b7-ed54-402d-ad59-c36ed6c1d6a2-0_0-263-694_20260307162620509.parquet";
    for path in [
        SampleTable::V9TxnsSimpleMeta.path_fresh(TableFormat::MorAvro),
        v9_txns_simple_meta_without("20260307162618152_20260307162619230.commit"),
    ] {
        std::fs::remove_file(Path::new(&path).join(base_file)).unwrap();
        // Last, the metadata table itself is gone, so storage is listed with
        // the default config too.
        for (case, metadata_table, listed) in [
            ("enabled", true, true),
            ("disabled by config", false, false),
            ("removed", true, false),
        ] {
            if case == "removed" {
                std::fs::remove_dir_all(Path::new(&path).join(".hoodie/metadata")).unwrap();
            }
            let table = open(&path, metadata_table).await?;
            for file_groups in [
                table.get_file_groups(None).await?,
                table.get_file_groups(Some("region=eu")).await?,
            ] {
                assert_eq!(
                    file_groups
                        .iter()
                        .any(|fg| fg.file_id == "694491b7-ed54-402d-ad59-c36ed6c1d6a2-0"),
                    listed,
                    "{path} metadata table {case}"
                );
            }
        }
    }
    Ok(())
}

/// A file group two completed replace commits name, as concurrent insert
/// overwrites of one partition leave it, carries the later one, as Java's file
/// system view keeps it.
#[tokio::test]
async fn test_get_file_groups_flags_the_later_of_two_replace_commits() -> Result<()> {
    use hudi_core::metadata::replace_commit::HoodieReplaceCommitMetadata;
    let path = SampleTable::V9TxnsSimpleMeta.path_fresh(TableFormat::MorAvro);
    let file_id = "5fa27133-7a82-4124-9a6b-8a94c18ff8ef-0";
    let replaced_instant = |file_groups: &[FileGroup]| {
        group(file_groups, "region=eu", file_id)
            .replaced_instant
            .clone()
    };
    let before = Table::new(&path).await?.get_file_groups(None).await?;
    assert_eq!(
        replaced_instant(&before).as_deref(),
        Some("20260307162614221")
    );

    let commit = Path::new(&path)
        .join(".hoodie/timeline")
        .join("20260307162619269_20260307162620442.replacecommit");
    let mut metadata =
        HoodieReplaceCommitMetadata::from_avro_bytes(&std::fs::read(&commit).unwrap())?;
    metadata
        .partition_to_replace_file_ids
        .get_or_insert_default()
        .entry("region=eu".to_string())
        .or_default()
        .push(file_id.to_string());
    std::fs::write(&commit, metadata.to_avro_bytes()?).unwrap();

    let after = Table::new(&path).await?.get_file_groups(None).await?;
    assert_eq!(
        replaced_instant(&after).as_deref(),
        Some("20260307162619269")
    );
    Ok(())
}

/// Of two pending compaction plans with the same operation for a file group,
/// the later is kept; two with different operations are refused, as are two
/// pending clustering plans naming it, identical or not. Java's file system
/// view does all three.
#[tokio::test]
async fn test_get_file_groups_of_a_file_group_in_two_pending_plans() -> Result<()> {
    const PLAN: &str = "20260307162618152.compaction.requested";
    const LATER: &str = "20260307162618153";
    for identical in [true, false] {
        let path = v9_txns_simple_meta_without("20260307162618152_20260307162619230.commit");
        let timeline = Path::new(&path).join(".hoodie/timeline");
        let mut plan =
            CompactionPlan::from_avro_bytes(&std::fs::read(timeline.join(PLAN)).unwrap())?;
        if !identical {
            let operation = &mut plan.operations.as_mut().unwrap()[0];
            operation.delta_file_paths = Some(Vec::new());
        }
        std::fs::write(
            timeline.join(format!("{LATER}.compaction.requested")),
            plan.to_avro_bytes()?,
        )
        .unwrap();
        let file_groups = Table::new(&path).await?.get_file_groups(None).await;
        if identical {
            let flagged: Vec<(String, Vec<String>)> = file_groups?
                .iter()
                .filter(|fg| fg.pending_compaction_instant.is_some())
                .map(|fg| {
                    assert_eq!(fg.pending_compaction_instant.as_deref(), Some(LATER));
                    (
                        fg.file_id.clone(),
                        slices(fg).into_iter().map(|s| s.0).collect(),
                    )
                })
                .collect();
            assert_eq!(flagged.len(), 2, "{flagged:?}");
            for (file_id, instants) in flagged {
                assert_eq!(instants, ["20260307162557587", LATER], "{file_id}");
            }
        } else {
            let error = file_groups.unwrap_err().to_string();
            assert!(
                error.contains(&format!(
                    "two pending compaction plans, 20260307162618152 and {LATER}"
                )),
                "{error}"
            );
        }
    }

    let path = v9_txns_simple_meta_without("20260307162619269_20260307162620442.replacecommit");
    let timeline = Path::new(&path).join(".hoodie/timeline");
    std::fs::copy(
        timeline.join("20260307162619269.clustering.requested"),
        timeline.join("20260307162619270.clustering.requested"),
    )
    .unwrap();
    let error = Table::new(&path)
        .await?
        .get_file_groups(None)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("two pending clustering plans, 20260307162619269 and 20260307162619270"),
        "{error}"
    );
    Ok(())
}

/// Base files get the same estimated size and record count as
/// `get_file_slices` gives the latest slices, with the metadata table on and
/// off. `get_file_groups` runs first, so it builds the estimate itself.
#[tokio::test]
async fn test_get_file_groups_estimates_base_file_stats() -> Result<()> {
    let path = SampleTable::V9TxnsSimpleMeta.path_fresh(TableFormat::MorAvro);
    for metadata_table in [true, false] {
        let table = open(&path, metadata_table).await?;
        let file_groups = table.get_file_groups(None).await?;
        let listed: Vec<_> = file_groups
            .iter()
            .flat_map(|fg| fg.file_slices.values())
            .filter_map(|slice| slice.base_file.as_ref())
            .map(|base| {
                let meta = base.file_metadata.as_ref().expect("estimated metadata");
                (base.file_name(), meta.byte_size, meta.num_records)
            })
            .collect();
        let latest: Vec<_> = table
            .get_file_slices(&ReadOptions::new())
            .await?
            .into_iter()
            .filter_map(|slice| slice.base_file)
            .map(|base| {
                let name = base.file_name();
                let meta = base.file_metadata.expect("estimated metadata");
                (name, meta.byte_size, meta.num_records)
            })
            .collect();
        assert!(!latest.is_empty(), "metadata table {metadata_table}");
        for (name, byte_size, num_records) in &listed {
            assert!(
                *byte_size > 0 && *num_records > 0,
                "{name} metadata table {metadata_table}"
            );
        }
        for entry in &latest {
            assert!(
                listed.contains(entry),
                "{entry:?} metadata table {metadata_table}"
            );
        }
    }
    Ok(())
}
