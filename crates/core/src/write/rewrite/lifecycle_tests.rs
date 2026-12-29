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

/// Fabricate a committed log-only MOR file slice (data log block + fenced
/// and completed deltacommit, no base file) — the layout a Java writer
/// with log-only inserts produces, which rs verbs never create themselves.
async fn fabricate_log_only_slice(table: &mut Table, partition: &str, rows: RecordBatch) {
    let storage = table.file_system_view.storage.clone();
    let instant = crate::write::append::generate_instant_time("local").await;
    crate::write::fence_timeline_instant(
        storage.as_ref(),
        &super::timeline_dir(table),
        &instant,
        crate::timeline::instant::Action::DeltaCommit,
        Vec::new(),
        crate::write::inflight_commit_metadata_bytes("UPSERT", true).unwrap(),
    )
    .await
    .unwrap();
    let file_id = crate::write::new_file_id();
    let log_name = format!(".{file_id}_{instant}.log.1_0-0-0");
    let rel = format!("{partition}/{log_name}");
    crate::write::ensure_partition_metadata(storage.as_ref(), partition, &instant)
        .await
        .unwrap();
    let prepared = super::prepare_batches_for_write(
        &table.hudi_configs,
        std::slice::from_ref(&rows),
        &instant,
        &log_name,
    )
    .unwrap();
    let schema = prepared[0].schema();
    let schema_json = crate::write::append::arrow_schema_to_avro_json(schema.as_ref()).unwrap();
    let log_size = crate::write::log_file_task(
        storage.clone(),
        crate::write::file::parquet_writer_props(&table.hudi_configs),
        move || Ok(prepared),
        rel.clone(),
        instant.clone(),
        schema_json,
        false,
        None,
    )
    .await
    .unwrap()
    .size;
    let stat = crate::metadata::commit::HoodieWriteStat {
        file_id: Some(file_id),
        path: Some(rel),
        base_file: Some(String::new()),
        log_files: Some(vec![log_name.clone()]),
        partition_path: Some(partition.to_string()),
        num_writes: Some(rows.num_rows() as i64),
        ..Default::default()
    };
    let bytes = crate::write::commit_metadata_bytes(
        table,
        "UPSERT",
        crate::write::stats_by_partition(vec![stat]),
        None,
        schema.as_ref(),
    )
    .unwrap();
    crate::write::complete_write(
        table,
        &instant,
        crate::timeline::instant::Action::DeltaCommit,
        bytes,
        schema.as_ref(),
        crate::write::MetadataTableUpdates {
            files: vec![(partition.to_string(), log_name, log_size, false)],
            ..Default::default()
        },
        &[],
    )
    .await
    .unwrap();
}

/// A log-only file group listed through the metadata table's `files`
/// partition is read like the storage listing reads it, and a read-optimized
/// read skips it.
#[tokio::test]
async fn test_mdt_listing_reads_log_only_mor_groups() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    assert!(table.is_metadata_table_enabled());
    table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
    fabricate_log_only_slice(&mut table, "city=sf", batch(&[("b", "sf", 1, 20)])).await;
    table.reload_timeline_for_write().await.unwrap();
    // A metadata table that fails to open falls back to storage listing.
    table.get_or_init_metadata_table().await.unwrap();
    assert_eq!(rows(&table).await, 2, "log-only row must be readable");

    use futures::StreamExt;
    let read_optimized = ReadOptions::new().with_hudi_option(
        crate::config::read::HudiReadConfig::UseReadOptimizedMode.as_ref(),
        "true",
    );
    let eager: usize = table
        .read(&read_optimized)
        .await
        .unwrap()
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(eager, 1, "read-optimized read sees base files only");
    use futures::TryStreamExt;
    let slices = table
        .get_file_slices_stream(&read_optimized)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(slices.len(), 1);
    assert_eq!(
        slices,
        table.get_file_slices(&read_optimized).await.unwrap()
    );
    let mut stream = table.read_stream(&read_optimized).await.unwrap();
    let mut streamed = 0;
    while let Some(batch) = stream.next().await {
        streamed += batch.unwrap().num_rows();
    }
    assert_eq!(streamed, 1, "read-optimized stream sees base files only");
}

/// MOR coverage for the replace-commit tombstones: keys living in a
/// base+log slice and in a log-only slice must be tombstoned too — those
/// read through different reader paths than a plain COW base file.
#[tokio::test]
async fn test_replace_emits_rli_deletes_for_mor_slices() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    // Base + log slice: "a" in the base, updated through a log block.
    table
        .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
        .await
        .unwrap();
    table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
    table.reload_timeline_for_write().await.unwrap();

    table
        .overwrite([batch(&[("z", "sf", 3, 99)])])
        .await
        .unwrap();
    table.reload_timeline_for_write().await.unwrap();

    use crate::index::HoodieIndex;
    let dropped: Vec<crate::index::HoodieKey> = ["a", "b"]
        .iter()
        .map(|k| crate::index::HoodieKey {
            record_key: k.to_string(),
            partition_path: "city=sf".to_string(),
        })
        .collect();
    let located = crate::index::for_table_checked(&table)
        .await
        .tag_location(&table, &dropped)
        .await
        .unwrap();
    for key in &dropped {
        assert!(
            located.get(key).and_then(Option::as_ref).is_none(),
            "MOR: dropped key '{}' must not stay indexed",
            key.record_key
        );
    }
}

/// A replace commit must remove index entries for keys it drops, or the
/// RLI points at replaced file groups forever (no cleaner removes them)
/// and a Java writer routes updates into dead groups.
#[tokio::test]
async fn test_replace_verbs_emit_rli_deletes_for_dropped_keys() {
    for dpo in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
            .await
            .unwrap();
        let replacement = batch(&[("a", "sf", 2, 11)]);
        if dpo {
            table
                .dynamic_partition_overwrite([replacement])
                .await
                .unwrap();
        } else {
            table.overwrite([replacement]).await.unwrap();
        }
        table.reload_timeline_for_write().await.unwrap();

        use crate::index::HoodieIndex;
        let dropped = crate::index::HoodieKey {
            record_key: "b".to_string(),
            partition_path: "city=sf".to_string(),
        };
        let kept = crate::index::HoodieKey {
            record_key: "a".to_string(),
            partition_path: "city=sf".to_string(),
        };
        let located = crate::index::for_table_checked(&table)
            .await
            .tag_location(&table, &[dropped.clone(), kept.clone()])
            .await
            .unwrap();
        assert!(
            located.get(&dropped).and_then(Option::as_ref).is_none(),
            "dpo={dpo}: dropped key must not stay indexed"
        );
        assert!(
            located.get(&kept).and_then(Option::as_ref).is_some(),
            "dpo={dpo}: surviving key must stay indexed"
        );
    }
}

/// A REJECTED cross-partition move must leave the record index pointing
/// at the surviving old partition, not the losing incoming value.
#[tokio::test]
async fn test_rejected_move_keeps_rli_partition() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    table.append([batch(&[("a", "sf", 5, 100)])]).await.unwrap();
    // Stale move: rejected, row stays in sf.
    table
        .upsert([batch(&[("a", "nyc", 3, 333)])])
        .await
        .unwrap();
    table.reload_timeline_for_write().await.unwrap();
    let key = crate::index::HoodieKey {
        record_key: "a".to_string(),
        partition_path: "city=nyc".to_string(),
    };
    use crate::index::HoodieIndex;
    let locations = crate::index::for_table_checked(&table)
        .await
        .tag_location(&table, std::slice::from_ref(&key))
        .await
        .unwrap();
    let location = locations
        .get(&key)
        .and_then(Option::as_ref)
        .expect("key must stay indexed");
    assert_eq!(
        location.partition_path, "city=sf",
        "index must keep the surviving old partition"
    );
}

/// Overwrite and dynamic partition overwrite must replace log-only MOR
/// file groups too: their ids must land in partitionToReplaceFileIds or
/// the old rows outlive the overwrite.
#[tokio::test]
async fn test_replace_verbs_exclude_log_only_mor_groups() {
    for dpo in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_metadata_table_enabled(false)
            .create()
            .await
            .unwrap();
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        fabricate_log_only_slice(&mut table, "city=sf", batch(&[("b", "sf", 1, 20)])).await;
        table.reload_timeline_for_write().await.unwrap();
        assert_eq!(
            rows(&table).await,
            2,
            "fabricated log-only row must be readable"
        );

        let replacement = batch(&[("c", "sf", 2, 30)]);
        if dpo {
            table
                .dynamic_partition_overwrite([replacement])
                .await
                .unwrap();
        } else {
            table.overwrite([replacement]).await.unwrap();
        }
        let batches = table.read(&ReadOptions::new()).await.unwrap();
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 1, "dpo={dpo}: log-only group must be replaced");
        let ids = batches[0]
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(ids.value(0), "c", "dpo={dpo}");
    }
}

use crate::config::table::TableTypeValue;
use crate::error::CoreError;
use crate::table::{ReadOptions, Table, UpsertOptions};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use std::sync::Arc;

fn batch(rows: &[(&str, &str, i64, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )) as ArrayRef,
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

async fn rows(table: &Table) -> usize {
    table
        .read(&ReadOptions::new())
        .await
        .unwrap()
        .iter()
        .map(RecordBatch::num_rows)
        .sum()
}

/// Full COW verb lifecycle from inside the crate: append, keyed upsert
/// (update + insert + packing), partial upsert, expression update, keyed
/// and expression delete, dynamic partition overwrite, full overwrite.
#[tokio::test]
async fn test_cow_verb_lifecycle_in_crate() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();

    table
        .append([batch(&[
            ("a", "sf", 1, 10),
            ("b", "sf", 1, 20),
            ("c", "ny", 1, 30),
        ])])
        .await
        .unwrap();
    assert_eq!(rows(&table).await, 3);

    let result = table
        .upsert([batch(&[("a", "sf", 2, 11), ("d", "ny", 2, 40)])])
        .await
        .unwrap();
    assert_eq!(result.num_updates, 1);
    assert_eq!(result.num_inserts, 1);

    table
        .upsert_with(
            [batch(&[("b", "sf", 3, 999)])],
            UpsertOptions {
                update_columns: Some(vec!["v".to_string()]),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let set = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![777])) as ArrayRef],
    )
    .unwrap();
    let result = table.update("city = 'ny'", set).await.unwrap();
    assert_eq!(result.num_updates, 2);

    let result = table.delete("id = 'b'").await.unwrap();
    assert_eq!(result.num_deletes, 1);
    let result = table.delete("v = 777").await.unwrap();
    assert_eq!(result.num_deletes, 2);
    assert_eq!(rows(&table).await, 1);

    table
        .dynamic_partition_overwrite([batch(&[("z1", "sf", 9, 1)])])
        .await
        .unwrap();
    assert_eq!(rows(&table).await, 1, "sf replaced; ny had no rows left");

    table
        .overwrite([batch(&[("w", "ny", 10, 5)])])
        .await
        .unwrap();
    assert_eq!(rows(&table).await, 1);
}

/// MOR verb lifecycle: log-block upserts, expression update, keyed and
/// expression deletes, read-back through base+log merge.
#[tokio::test]
async fn test_mor_verb_lifecycle_in_crate() {
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();

    table
        .append([batch(&[("a", "sf", 1, 10), ("b", "ny", 1, 20)])])
        .await
        .unwrap();
    let result = table
        .upsert([batch(&[("a", "sf", 2, 11), ("c", "ny", 2, 30)])])
        .await
        .unwrap();
    assert_eq!(result.num_updates, 1);
    assert_eq!(result.num_inserts, 1);

    let set = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![555])) as ArrayRef],
    )
    .unwrap();
    table.update("id = 'b'", set).await.unwrap();

    table.delete("id = 'c'").await.unwrap();
    let result = table.delete("v = 555").await.unwrap();
    assert_eq!(result.num_deletes, 1);
    assert_eq!(rows(&table).await, 1);
}

/// Fail the next completed data-instant PUT of `table` with `fault`.
fn arm_completion_put_fault(
    table: &mut Table,
    fault: crate::storage::fault::PutFault,
) -> Arc<crate::storage::fault::FaultyPutStore> {
    let storage = table.file_system_view.storage.clone();
    let store =
        crate::storage::fault::FaultyPutStore::new(storage.object_store.clone(), fault, |path| {
            let path = path.as_ref();
            !path.contains(".hoodie/metadata/")
                && path.contains(".hoodie/timeline/")
                && [".commit", ".deltacommit", ".replacecommit"]
                    .iter()
                    .any(|action| path.ends_with(action))
        });
    table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store.clone(),
        storage.hudi_configs.clone(),
    );
    store
}

async fn create_with_partition_fields(
    dir: &std::path::Path,
    table_type: TableTypeValue,
    partition_fields: &[&str],
    metadata: bool,
) -> Table {
    Table::create(dir.to_str().unwrap())
        .with_table_name("t")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(partition_fields.iter().copied())
        .with_ordering_fields(["ts"])
        .with_metadata_table_enabled(metadata)
        .create()
        .await
        .unwrap()
}

fn root_partition_metadata(dir: &std::path::Path) -> Option<String> {
    std::fs::read_to_string(dir.join(".hoodie_partition_metadata")).ok()
}

fn root_partition_metadata_of(instant: &str) -> Option<String> {
    Some(format!(
        "#partition metadata\ncommitTime={instant}\npartitionDepth=0\n"
    ))
}

#[tokio::test]
async fn test_first_commit_stores_the_root_partition_metadata() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for metadata in [true, false] {
            for verb in ["append", "upsert", "overwrite"] {
                let ctx = format!("{table_type:?} metadata: {metadata} {verb}");
                let dir = tempfile::tempdir().unwrap();
                let mut table =
                    create_with_partition_fields(dir.path(), table_type.clone(), &[], metadata)
                        .await;
                assert_eq!(root_partition_metadata(dir.path()), None, "{ctx}");
                let first = batch(&[("a", "sf", 1, 10), ("b", "ny", 1, 20)]);
                let result = match verb {
                    "append" => table.append([first]).await,
                    "upsert" => table.upsert([first]).await,
                    _ => table.overwrite([first]).await,
                }
                .unwrap();
                let expected = root_partition_metadata_of(&result.requested_time.unwrap());
                assert_eq!(root_partition_metadata(dir.path()), expected, "{ctx}");
                table.append([batch(&[("c", "sf", 2, 30)])]).await.unwrap();
                assert_eq!(root_partition_metadata(dir.path()), expected, "{ctx}");
                let reopened = Table::new(dir.path().to_str().unwrap()).await.unwrap();
                assert_eq!(rows(&reopened).await, 3, "{ctx}");
            }
        }
    }
}

/// Tables of releases that never stored the file, reproduced by removing it.
#[tokio::test]
async fn test_later_commit_stores_missing_root_partition_metadata() {
    let verbs = ["append", "upsert", "delete", "overwrite", "compact"];
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for metadata in [true, false] {
            for verb in verbs {
                if verb == "compact" && table_type == TableTypeValue::CopyOnWrite {
                    continue;
                }
                let ctx = format!("{table_type:?} metadata: {metadata} {verb}");
                let dir = tempfile::tempdir().unwrap();
                let uri = dir.path().to_str().unwrap();
                let mut table =
                    create_with_partition_fields(dir.path(), table_type.clone(), &[], metadata)
                        .await;
                let first = batch(&[("a", "sf", 1, 10), ("b", "ny", 1, 20)]);
                table.append([first]).await.unwrap();
                table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();
                std::fs::remove_file(dir.path().join(".hoodie_partition_metadata")).unwrap();
                for unrelated in ["metadata", "_delta_log", "_temporary", "checkpoint"] {
                    std::fs::create_dir(dir.path().join(unrelated)).unwrap();
                    std::fs::write(dir.path().join(unrelated).join("0.json"), "{}").unwrap();
                }

                let mut table = Table::new(uri).await.unwrap();
                let next = batch(&[("c", "sf", 3, 30)]);
                let (requested_time, expected_rows) = match verb {
                    "append" => (table.append([next]).await.unwrap().requested_time, 3),
                    "upsert" => (table.upsert([next]).await.unwrap().requested_time, 3),
                    "delete" => {
                        let key = crate::index::HoodieKey {
                            record_key: "a".to_string(),
                            partition_path: String::new(),
                        };
                        (table.delete_keys([key]).await.unwrap().requested_time, 1)
                    }
                    "overwrite" => (table.overwrite([next]).await.unwrap().requested_time, 1),
                    _ => (table.compact().await.unwrap().requested_time, 2),
                };
                assert_eq!(
                    root_partition_metadata(dir.path()),
                    root_partition_metadata_of(&requested_time.unwrap()),
                    "{ctx}"
                );
                let reopened = Table::new(uri).await.unwrap();
                assert_eq!(rows(&reopened).await, expected_rows, "{ctx}");
            }
        }
    }
}

#[tokio::test]
async fn test_partitioned_table_gets_no_root_partition_metadata() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for verb in ["append", "upsert", "overwrite"] {
            let ctx = format!("{table_type:?} {verb}");
            let dir = tempfile::tempdir().unwrap();
            let mut table =
                create_with_partition_fields(dir.path(), table_type.clone(), &["city"], false)
                    .await;
            let first = batch(&[("a", "sf", 1, 10)]);
            match verb {
                "append" => table.append([first]).await,
                "upsert" => table.upsert([first]).await,
                _ => table.overwrite([first]).await,
            }
            .unwrap();
            assert_eq!(root_partition_metadata(dir.path()), None, "{ctx}");
            let partition = dir.path().join("city=sf/.hoodie_partition_metadata");
            assert!(partition.is_file(), "{ctx}");
        }
    }
}

#[tokio::test]
async fn test_table_without_its_partition_fields_gets_no_root_partition_metadata() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for metadata in [true, false] {
            for (hive_style, city, partition) in
                [(true, "sf", "city=sf"), (false, "metadata", "metadata")]
            {
                for verb in ["append", "upsert"] {
                    let ctx = format!("{table_type:?} metadata: {metadata} {partition} {verb}");
                    let dir = tempfile::tempdir().unwrap();
                    let mut table = Table::create(dir.path().to_str().unwrap())
                        .with_table_name("t")
                        .with_table_type(table_type.clone())
                        .with_record_key_fields(["id"])
                        .with_partition_fields(["city"])
                        .with_ordering_fields(["ts"])
                        .with_metadata_table_enabled(metadata)
                        .with_hive_style_partitioning(hive_style)
                        .create()
                        .await
                        .unwrap();
                    table.append([batch(&[("a", city, 1, 10)])]).await.unwrap();
                    let stored = dir
                        .path()
                        .join(partition)
                        .join(".hoodie_partition_metadata");
                    assert!(stored.is_file(), "{ctx}");

                    let properties = dir.path().join(".hoodie/hoodie.properties");
                    let stripped: String = std::fs::read_to_string(&properties)
                        .unwrap()
                        .lines()
                        .filter(|line| !line.starts_with("hoodie.table.partition.fields="))
                        .map(|line| format!("{line}\n"))
                        .collect();
                    std::fs::write(&properties, stripped).unwrap();
                    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
                    assert!(
                        !crate::table::partition::is_table_partitioned(&table.hudi_configs)
                            .unwrap(),
                        "{ctx}"
                    );
                    let next = batch(&[("b", city, 1, 20)]);
                    match verb {
                        "append" => table.append([next]).await,
                        _ => table.upsert([next]).await,
                    }
                    .unwrap();
                    let root_files = std::fs::read_dir(dir.path())
                        .unwrap()
                        .filter(|entry| entry.as_ref().unwrap().path().is_file())
                        .count();
                    assert!(root_files > 0, "{ctx}: the write must reach the root");
                    assert_eq!(root_partition_metadata(dir.path()), None, "{ctx}");
                }
            }
        }
    }
}

/// An object store path cannot hold a control character, so listing the folder
/// fails.
#[cfg(unix)]
#[tokio::test]
async fn test_unlistable_folder_does_not_fail_the_commit() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for metadata in [true, false] {
            let ctx = format!("{table_type:?} metadata: {metadata}");
            let dir = tempfile::tempdir().unwrap();
            let mut table =
                create_with_partition_fields(dir.path(), table_type.clone(), &[], metadata).await;
            std::fs::create_dir(dir.path().join("unlistable")).unwrap();
            std::fs::write(dir.path().join("unlistable/a\u{1}b"), "x").unwrap();
            let storage = table.file_system_view.storage.clone();
            assert!(
                crate::write::has_partition_metadata(storage.as_ref())
                    .await
                    .is_err(),
                "{ctx}"
            );
            table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
            assert_eq!(root_partition_metadata(dir.path()), None, "{ctx}");
            let reopened = Table::new(dir.path().to_str().unwrap()).await.unwrap();
            assert_eq!(rows(&reopened).await, 1, "{ctx}");
            std::fs::remove_dir_all(dir.path().join("unlistable")).unwrap();
            let next = table.append([batch(&[("b", "sf", 1, 20)])]).await.unwrap();
            let instant = next.requested_time.unwrap();
            assert_eq!(
                root_partition_metadata(dir.path()),
                root_partition_metadata_of(&instant),
                "{ctx}"
            );
        }
    }
}

#[tokio::test]
async fn test_handle_of_a_recreated_table_stores_the_root_partition_metadata() {
    for metadata in [true, false] {
        let ctx = format!("metadata: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("t");
        let create =
            || create_with_partition_fields(&base, TableTypeValue::CopyOnWrite, &[], metadata);
        std::fs::create_dir(&base).unwrap();
        let mut table = create().await;
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        std::fs::remove_dir_all(&base).unwrap();
        std::fs::create_dir(&base).unwrap();
        create().await;
        let first = table.append([batch(&[("b", "sf", 1, 20)])]).await.unwrap();
        assert_eq!(
            root_partition_metadata(&base),
            root_partition_metadata_of(&first.requested_time.unwrap()),
            "{ctx}"
        );
    }
}

#[tokio::test]
async fn test_handle_of_a_table_recreated_with_partitions_stores_no_root_partition_metadata() {
    for metadata in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().join("t");
        let create = |fields| {
            create_with_partition_fields(&base, TableTypeValue::CopyOnWrite, fields, metadata)
        };
        std::fs::create_dir(&base).unwrap();
        let mut table = create(&[]).await;
        std::fs::remove_dir_all(&base).unwrap();
        std::fs::create_dir(&base).unwrap();
        create(&["city"]).await;
        table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
        assert!(
            !base.join(".hoodie_partition_metadata").exists(),
            "metadata: {metadata}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_writers_store_the_root_partition_metadata_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let table =
        create_with_partition_fields(dir.path(), TableTypeValue::CopyOnWrite, &[], true).await;
    let whole: Vec<String> = (0..16).map(|n| format!("2026010100000{n:04}")).collect();
    for _ in 0..20 {
        let writers = whole.iter().map(|instant| {
            let (table, instant) = (table.clone(), instant.clone());
            let (path, all) = (dir.path().to_path_buf(), whole.clone());
            tokio::spawn(async move {
                crate::write::ensure_root_partition_metadata(&table, &instant)
                    .await
                    .unwrap();
                let read = root_partition_metadata(&path);
                assert!(
                    all.iter().any(|i| read == root_partition_metadata_of(i)),
                    "{read:?}"
                );
            })
        });
        futures::future::try_join_all(writers).await.unwrap();
        std::fs::remove_file(dir.path().join(".hoodie_partition_metadata")).unwrap();
    }
}

#[tokio::test]
async fn test_failed_first_commit_keeps_only_the_root_partition_metadata() {
    use crate::storage::fault::PutFault;
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let ctx = format!("{table_type:?}");
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table =
            create_with_partition_fields(dir.path(), table_type.clone(), &[], true).await;
        let store = arm_completion_put_fault(&mut table, PutFault::NotLanded);
        let first = batch(&[("a", "sf", 1, 10), ("b", "ny", 1, 20)]);
        assert!(table.append([first]).await.is_err(), "{ctx}");
        assert!(!store.is_armed(), "{ctx}");
        let stored = root_partition_metadata(dir.path());
        assert!(stored.is_some(), "{ctx}");
        assert_eq!(rows(&Table::new(uri).await.unwrap()).await, 0, "{ctx}");

        let mut retry = Table::new(uri).await.unwrap();
        let result = retry.append([batch(&[("c", "sf", 1, 30)])]).await.unwrap();
        let instant = result.requested_time.unwrap();
        assert_eq!(root_partition_metadata(dir.path()), stored, "{ctx}");
        let data_files: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| !name.starts_with(".hoodie"))
            .collect();
        assert_eq!(data_files.len(), 1, "{ctx}: {data_files:?}");
        assert!(data_files[0].contains(&instant), "{ctx}: {data_files:?}");
        assert_eq!(rows(&Table::new(uri).await.unwrap()).await, 1, "{ctx}");
    }
}

#[tokio::test]
async fn test_failed_root_partition_metadata_put_fails_the_first_commit() {
    use crate::storage::fault::{FaultyPutStore, PutFault};
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let ctx = format!("{table_type:?}");
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table =
            create_with_partition_fields(dir.path(), table_type.clone(), &[], true).await;
        let storage = table.file_system_view.storage.clone();
        let store = FaultyPutStore::new_for_any_put(
            storage.object_store.clone(),
            PutFault::NotLanded,
            |path| {
                path.as_ref().ends_with("/.hoodie_partition_metadata")
                    && !path.as_ref().contains("/.hoodie/")
            },
        );
        table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
            storage.base_url.as_ref().clone(),
            store.clone(),
            storage.hudi_configs.clone(),
        );
        let first = batch(&[("a", "sf", 1, 10)]);
        assert!(table.append([first]).await.is_err(), "{ctx}");
        assert!(!store.is_armed(), "{ctx}");
        let left: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .filter(|name| name != ".hoodie")
            .collect();
        assert!(left.is_empty(), "{ctx}: {left:?}");

        let mut retry = Table::new(uri).await.unwrap();
        retry.append([batch(&[("b", "sf", 1, 20)])]).await.unwrap();
        assert!(root_partition_metadata(dir.path()).is_some(), "{ctx}");
        assert_eq!(rows(&Table::new(uri).await.unwrap()).await, 1, "{ctx}");
    }
}

/// A write whose requested or inflight instant file already exists, as when
/// another writer started the same instant, stops with a write conflict and
/// leaves the table's rows as they were.
#[tokio::test]
async fn test_existing_instant_file_is_a_write_conflict() {
    use crate::storage::fault::{FaultyPutStore, PutFault};
    for (table_type, suffix) in [
        (TableTypeValue::CopyOnWrite, ".inflight"),
        (TableTypeValue::MergeOnRead, ".inflight"),
        (TableTypeValue::CopyOnWrite, ".requested"),
        (TableTypeValue::MergeOnRead, ".requested"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = Table::create(uri)
            .with_table_name("t")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "ny", 1, 20)])])
            .await
            .unwrap();

        let storage = table.file_system_view.storage.clone();
        let store = FaultyPutStore::new(
            storage.object_store.clone(),
            PutFault::LandedThenAlreadyExists,
            move |path| {
                let path = path.as_ref();
                !path.contains(".hoodie/metadata/") && path.ends_with(suffix)
            },
        );
        table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
            storage.base_url.as_ref().clone(),
            store.clone(),
            storage.hudi_configs.clone(),
        );
        let err = table
            .upsert([batch(&[("a", "sf", 2, 11), ("c", "ny", 2, 30)])])
            .await
            .unwrap_err();
        assert!(
            !store.is_armed(),
            "{table_type:?}: the {suffix} PUT was not hit"
        );
        assert!(
            matches!(
                err,
                crate::error::CoreError::WriteConflict {
                    reason: crate::error::WriteConflictReason::InstantLost,
                    ..
                }
            ),
            "{table_type:?} {suffix}: {err}"
        );
        assert_eq!(
            rows(&Table::new(uri).await.unwrap()).await,
            2,
            "{table_type:?} {suffix}"
        );
    }
}

/// A completion PUT that errors may still have stored the completed
/// instant, so the files it references must survive the error; the
/// instant is either durable or left pending for the next write's
/// rollback.
#[tokio::test]
async fn test_failed_completion_put_keeps_written_files() {
    use crate::storage::fault::PutFault;
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        for fault in [
            PutFault::LandedThenError,
            PutFault::LandedThenAlreadyExists,
            PutFault::NotLanded,
        ] {
            for verb in ["append", "upsert", "delete"] {
                let ctx = format!("{table_type:?} {fault:?} {verb}");
                let dir = tempfile::tempdir().unwrap();
                let uri = dir.path().to_str().unwrap();
                let mut table = Table::create(uri)
                    .with_table_name("t")
                    .with_table_type(table_type.clone())
                    .with_record_key_fields(["id"])
                    .with_partition_fields(["city"])
                    .with_ordering_fields(["ts"])
                    .create()
                    .await
                    .unwrap();
                table
                    .append([batch(&[
                        ("a", "sf", 1, 10),
                        ("b", "sf", 1, 20),
                        ("c", "ny", 1, 30),
                    ])])
                    .await
                    .unwrap();

                let store = arm_completion_put_fault(&mut table, fault);
                let (result, rows_if_committed) = match verb {
                    "append" => (
                        table
                            .append([batch(&[("d", "ny", 2, 40)])])
                            .await
                            .map(|_| ()),
                        4,
                    ),
                    "upsert" => (
                        table
                            .upsert([batch(&[("a", "sf", 2, 11), ("d", "ny", 2, 40)])])
                            .await
                            .map(|_| ()),
                        4,
                    ),
                    _ => (table.delete("id = 'b'").await.map(|_| ()), 2),
                };
                assert!(result.is_err(), "{ctx}: the faulted PUT must surface");
                assert!(!store.is_armed(), "{ctx}: the completion PUT was not hit");

                let expected = if matches!(fault, PutFault::NotLanded) {
                    3
                } else {
                    rows_if_committed
                };
                let mut fresh = Table::new(uri).await.unwrap();
                assert_eq!(rows(&fresh).await, expected, "{ctx}");

                // The next write rolls back only an instant that never
                // completed, so a landed commit keeps its rows.
                fresh.append([batch(&[("e", "ny", 3, 50)])]).await.unwrap();
                let fresh = Table::new(uri).await.unwrap();
                assert_eq!(rows(&fresh).await, expected + 1, "{ctx}: after rollback");
            }
        }
    }
}

fn mdt_files(base: &std::path::Path) -> Vec<std::path::PathBuf> {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.push(path);
            }
        }
    }
    let mut out = Vec::new();
    walk(&base.join(".hoodie/metadata"), &mut out);
    out
}

fn mdt_log_files(base: &std::path::Path) -> Vec<std::path::PathBuf> {
    mdt_files(base)
        .into_iter()
        .filter(|path| path.to_string_lossy().contains(".log."))
        .collect()
}

/// A write that fails while updating the metadata table leaves log files
/// named for its instant, whether or not the metadata commit was fenced or
/// completed; rolling the write back must delete them.
#[tokio::test]
async fn test_rollback_deletes_orphan_mdt_logs_of_incomplete_mdt_commit() {
    use crate::storage::fault::{FaultyPutStore, PutFault};
    type Case = (&'static str, PutFault, fn(&str) -> bool);
    let cases: [Case; 2] = [
        ("log put", PutFault::LandedThenError, |path| {
            path.contains(".hoodie/metadata/record_index/") && path.contains(".log.")
        }),
        ("metadata completion", PutFault::NotLanded, |path| {
            path.contains(".hoodie/metadata/.hoodie/timeline/") && path.ends_with(".deltacommit")
        }),
    ];
    for (case, fault, matches) in cases {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = Table::create(uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "ny", 1, 20)])])
            .await
            .unwrap();
        let before = mdt_log_files(dir.path());

        let storage = table.file_system_view.storage.clone();
        let store =
            FaultyPutStore::new_for_any_put(storage.object_store.clone(), fault, move |p| {
                matches(p.as_ref())
            });
        table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
            storage.base_url.as_ref().clone(),
            store.clone(),
            storage.hudi_configs.clone(),
        );
        let result = table
            .upsert([batch(&[("a", "sf", 2, 11), ("c", "ny", 2, 30)])])
            .await;
        assert!(result.is_err(), "{case}: the faulted PUT must surface");
        assert!(!store.is_armed(), "{case}: the faulted PUT was not hit");
        let orphans: Vec<_> = mdt_log_files(dir.path())
            .into_iter()
            .filter(|path| !before.contains(path))
            .collect();
        assert!(!orphans.is_empty(), "{case}: no metadata log was written");

        let mut fresh = Table::new(uri).await.unwrap();
        fresh.append([batch(&[("d", "ny", 3, 40)])]).await.unwrap();
        let left: Vec<_> = orphans.iter().filter(|path| path.exists()).collect();
        assert!(
            left.is_empty(),
            "{case}: orphan metadata logs survived: {left:?}"
        );
        // Nor does the metadata delta commit the failed write fenced while it
        // updated the partitions.
        let metadata_timeline: Vec<String> =
            std::fs::read_dir(dir.path().join(".hoodie/metadata/.hoodie/timeline"))
                .unwrap()
                .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
                .collect();
        let pending: Vec<&String> = metadata_timeline
            .iter()
            .filter(|name| name.ends_with(".requested") || name.ends_with(".inflight"))
            .filter(|name| {
                let instant = name.split('.').next().unwrap();
                !metadata_timeline
                    .iter()
                    .any(|other| other.starts_with(&format!("{instant}_")))
            })
            .collect();
        assert!(
            pending.is_empty(),
            "{case}: pending metadata instants survived: {pending:?}"
        );
        assert_eq!(rows(&Table::new(uri).await.unwrap()).await, 3, "{case}");
    }
}

/// A handle that is not writing looks keys up in the record index as it is in
/// storage, not as of what the handle listed and opened earlier: here across
/// another handle's commits, each followed by a metadata compaction.
#[tokio::test]
async fn test_tag_location_on_a_handle_that_is_not_writing_reads_the_index_in_storage() {
    use crate::index::{HoodieIndex, HoodieKey};
    const MAX_DELTA_COMMITS: &str = "hoodie.metadata.compact.max.delta.commits";
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    Table::create(uri)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap()
        .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
        .await
        .unwrap();
    let keys: Vec<HoodieKey> = ["a", "b", "e"]
        .iter()
        .map(|id| HoodieKey {
            record_key: id.to_string(),
            partition_path: "city=sf".to_string(),
        })
        .collect();
    async fn located(table: &Table, keys: &[HoodieKey]) -> Vec<String> {
        let found = crate::index::for_table_checked(table)
            .await
            .tag_location(table, keys)
            .await
            .unwrap();
        let mut ids: Vec<String> = found
            .into_iter()
            .filter(|(_, location)| location.is_some())
            .map(|(key, _)| key.record_key)
            .collect();
        ids.sort();
        ids
    }

    // The handle opens its metadata table for the first lookup.
    let idle = Table::new(uri).await.unwrap();
    assert_eq!(located(&idle, &keys).await, ["a", "b"]);

    let mut writer = Table::new_with_options(uri, [(MAX_DELTA_COMMITS, "1")])
        .await
        .unwrap();
    writer.upsert([batch(&[("e", "sf", 2, 30)])]).await.unwrap();
    writer.delete_keys([keys[0].clone()]).await.unwrap();

    assert_eq!(located(&idle, &keys).await, ["b", "e"]);
    let fresh = Table::new(uri).await.unwrap();
    assert_eq!(located(&fresh, &keys).await, ["b", "e"]);
}

/// A metadata update that fails while another metadata table put is in flight
/// waits for that put before the write reports the failure. Dropped, the put
/// can land after the next write's rollback has listed what to remove, and
/// stay behind as a log of an instant with no metadata commit.
#[tokio::test]
async fn test_failed_metadata_update_leaves_no_put_in_flight() {
    use crate::storage::fault::{FaultyPutStore, LateLandingPutStore, PutFault};
    const LANDS_AFTER: std::time::Duration = std::time::Duration::from_millis(300);

    // Each case delays one put and fails a sibling that runs beside it, after
    // `fails_after` when the late put would otherwise not have started yet.
    type Case = (
        &'static str,
        fn(&str) -> bool,
        fn(&str) -> bool,
        std::time::Duration,
    );
    let cases: [Case; 4] = [
        (
            "files log beside a failed record index log",
            |path| path.contains(".hoodie/metadata/files/") && path.contains(".log."),
            |path| path.contains(".hoodie/metadata/record_index/") && path.contains(".log."),
            std::time::Duration::ZERO,
        ),
        (
            "column_stats log beside a failed partition_stats log",
            |path| path.contains(".hoodie/metadata/column_stats/") && path.contains(".log."),
            |path| path.contains(".hoodie/metadata/partition_stats/") && path.contains(".log."),
            std::time::Duration::ZERO,
        ),
        (
            "metadata fencing beside a failed files log",
            |path| {
                path.contains(".hoodie/metadata/.hoodie/timeline/")
                    && path.ends_with(".deltacommit.requested")
            },
            |path| path.contains(".hoodie/metadata/files/") && path.contains(".log."),
            std::time::Duration::ZERO,
        ),
        // Keys `a` and `c` route to record index shards 7 and 9.
        (
            "record index shard log beside a failed shard log",
            |path| path.contains("/.record-index-0009-0_") && path.contains(".log."),
            |path| path.contains("/.record-index-0007-0_") && path.contains(".log."),
            std::time::Duration::from_millis(50),
        ),
    ];
    for (case, lands_late, fails, fails_after) in cases {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = Table::create(uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "ny", 1, 20)])])
            .await
            .unwrap();

        let storage = table.file_system_view.storage.clone();
        let late = LateLandingPutStore::new(storage.object_store.clone(), LANDS_AFTER, move |p| {
            lands_late(p.as_ref())
        });
        let store =
            FaultyPutStore::new_for_any_put(late, PutFault::NotLanded, move |p| fails(p.as_ref()));
        let outer: std::sync::Arc<dyn object_store::ObjectStore> = if fails_after.is_zero() {
            store.clone()
        } else {
            LateLandingPutStore::new(store.clone(), fails_after, move |p| fails(p.as_ref()))
        };
        table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
            storage.base_url.as_ref().clone(),
            outer,
            storage.hudi_configs.clone(),
        );
        let before = mdt_files(dir.path());
        let result = table
            .upsert([batch(&[("a", "sf", 2, 11), ("c", "ny", 2, 30)])])
            .await;
        assert!(result.is_err(), "{case}: the faulted PUT must surface");
        assert!(!store.is_armed(), "{case}: the faulted PUT was not hit");
        assert!(
            mdt_files(dir.path())
                .iter()
                .filter(|path| !before.contains(path))
                .any(|path| {
                    let key = object_store::path::Path::from_absolute_path(path).unwrap();
                    lands_late(key.as_ref())
                }),
            "{case}: the write failed before the late put landed"
        );

        // The retry rolls the failed write back at once.
        let mut fresh = Table::new(uri).await.unwrap();
        fresh.append([batch(&[("d", "ny", 3, 40)])]).await.unwrap();
        // Long enough for a put the failed write dropped to land.
        tokio::time::sleep(2 * LANDS_AFTER).await;

        let metadata_timeline: Vec<String> =
            std::fs::read_dir(dir.path().join(".hoodie/metadata/.hoodie/timeline"))
                .unwrap()
                .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
                .collect();
        let committed = |instant: &str| {
            metadata_timeline
                .iter()
                .any(|name| name.starts_with(&format!("{instant}_")))
        };
        let pending: Vec<&String> = metadata_timeline
            .iter()
            .filter(|name| name.ends_with(".requested") || name.ends_with(".inflight"))
            .filter(|name| !committed(name.split('.').next().unwrap()))
            .collect();
        assert!(
            pending.is_empty(),
            "{case}: pending metadata instants survived: {pending:?}"
        );
        // A metadata log is named `.{file id}_{instant}.log.{version}_{token}`.
        let orphans: Vec<std::path::PathBuf> = mdt_log_files(dir.path())
            .into_iter()
            .filter(|path| {
                let name = path.file_name().unwrap().to_string_lossy().to_string();
                let instant = name
                    .split(".log.")
                    .next()
                    .and_then(|stem| stem.rsplit('_').next())
                    .unwrap()
                    .to_string();
                !committed(&instant)
            })
            .collect();
        assert!(
            orphans.is_empty(),
            "{case}: metadata logs of an uncommitted instant survived: {orphans:?}"
        );
        assert_eq!(rows(&Table::new(uri).await.unwrap()).await, 3, "{case}");
    }
}

/// A rollback that cannot delete the failed instant's fencing files fails the
/// write that triggered it, as Java's rollback does, leaving the rollback
/// pending; the next write resumes it rather than planning a second one.
#[tokio::test]
async fn test_rollback_fence_delete_failure_fails_the_write() {
    use crate::storage::fault::{DeleteFails, FaultyPutStore, PutFault};
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .with_metadata_table_enabled(false)
        .create()
        .await
        .unwrap();
    table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
    let timeline = dir.path().join(".hoodie/timeline");
    let pending = |timeline: &std::path::Path| -> Vec<String> {
        std::fs::read_dir(timeline)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .filter(|n| n.ends_with(".inflight"))
            .collect()
    };
    let before = pending(&timeline);
    let storage = table.file_system_view.storage.clone();
    let failing_completion =
        FaultyPutStore::new(storage.object_store.clone(), PutFault::NotLanded, |path| {
            path.as_ref().ends_with(".commit")
        });
    table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        failing_completion,
        storage.hudi_configs.clone(),
    );
    assert!(table.append([batch(&[("b", "sf", 2, 20)])]).await.is_err());
    // In layout v2 a completed instant keeps its inflight file, so the failed
    // write's fence is the one that appeared during it.
    let failed: Vec<String> = pending(&timeline)
        .into_iter()
        .filter(|name| !before.contains(name))
        .collect();
    assert_eq!(failed.len(), 1);

    let mut table = Table::new(uri).await.unwrap();
    let storage = table.file_system_view.storage.clone();
    table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        Arc::new(DeleteFails(storage.object_store.clone(), |path| {
            path.ends_with(".inflight")
        })),
        storage.hudi_configs.clone(),
    );
    let result = table.append([batch(&[("c", "sf", 3, 30)])]).await;
    assert!(result.is_err(), "the fence delete failure must surface");
    for name in &failed {
        assert!(
            timeline.join(name).exists(),
            "{name} must stay until cleanup succeeds"
        );
    }
    let completed_rollbacks = |timeline: &std::path::Path| -> usize {
        std::fs::read_dir(timeline)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".rollback")
            })
            .count()
    };
    assert_eq!(
        completed_rollbacks(&timeline),
        0,
        "the rollback must stay pending"
    );

    let mut table = Table::new(uri).await.unwrap();
    table.append([batch(&[("c", "sf", 3, 30)])]).await.unwrap();
    for name in &failed {
        assert!(!timeline.join(name).exists(), "{name} was not cleaned up");
    }
    assert_eq!(completed_rollbacks(&timeline), 1);
    assert_eq!(rows(&Table::new(uri).await.unwrap()).await, 2);
}

/// A merge-on-read delete across many file groups holds no more encoded delete
/// log blocks than the write task parallelism, and a failed log put still
/// removes the delete logs that landed.
#[tokio::test]
async fn test_mor_delete_holds_at_most_parallelism_encoded_logs() {
    use super::mor::encoded_delete_logs;
    use crate::storage::fault::{FaultyPutStore, PutFault};
    const GROUPS: usize = 8;

    let cities: Vec<String> = (0..GROUPS).map(|i| format!("c{i}")).collect();
    let keys: Vec<String> = (0..GROUPS).map(|i| format!("k{i}")).collect();
    let rows_in = |ts: i64| -> Vec<(&str, &str, i64, i64)> {
        (0..GROUPS)
            .map(|i| (keys[i].as_str(), cities[i].as_str(), ts, i as i64))
            .collect()
    };
    fn data_logs(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| !path.ends_with(".hoodie"))
            .map(|path| match path.is_dir() {
                true => data_logs(&path),
                false => path.to_string_lossy().contains(".log.") as usize,
            })
            .sum()
    }
    // Hold at most the parallelism, then fail one put with the rest drained.
    for (parallelism, fail) in [(1, false), (3, false), (1, true)] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        Table::create(uri)
            .with_table_name("t")
            .with_table_type(TableTypeValue::MergeOnRead)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap()
            .append([batch(&rows_in(1))])
            .await
            .unwrap();
        let mut table = Table::new_with_options(
            uri,
            [("hoodie.write.task.parallelism", parallelism.to_string())],
        )
        .await
        .unwrap();
        let store = if fail {
            let storage = table.file_system_view.storage.clone();
            let store = FaultyPutStore::new_for_any_put(
                storage.object_store.clone(),
                PutFault::NotLanded,
                |path| path.as_ref().contains("c3/") && path.as_ref().contains(".log."),
            );
            table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
                storage.base_url.as_ref().clone(),
                store.clone(),
                storage.hudi_configs.clone(),
            );
            Some(store)
        } else {
            None
        };
        let logs_before = data_logs(dir.path());
        encoded_delete_logs::take_peak();
        let keys = (0..GROUPS).map(|i| crate::index::HoodieKey {
            record_key: keys[i].clone(),
            partition_path: format!("city={}", cities[i]),
        });
        let result = table.delete_keys(keys).await;
        let peak = encoded_delete_logs::take_peak();
        assert!(
            (1..=parallelism).contains(&peak),
            "parallelism {parallelism}: {peak} encoded logs held at once"
        );
        match store {
            None => {
                assert_eq!(result.unwrap().num_deletes, GROUPS);
                assert_eq!(data_logs(dir.path()), logs_before + GROUPS);
                assert_eq!(rows(&Table::new(uri).await.unwrap()).await, 0);
            }
            Some(store) => {
                assert!(result.is_err(), "the failed delete log put must surface");
                assert!(!store.is_armed(), "the delete log put was not faulted");
                assert_eq!(
                    data_logs(dir.path()),
                    logs_before,
                    "landed delete logs remain"
                );
            }
        }
    }
}

/// A compaction that completes while a merge-on-read write is under way is
/// missing from the timelines the write listed as it began, so the write
/// lists them again to decide whether archival and metadata compaction are
/// due.
#[tokio::test]
async fn test_compaction_beside_a_write_leaves_its_bookkeeping_due() {
    use crate::storage::fault::BeforeRequestStore;
    const KEEP: [(&str, &str); 2] = [
        ("hoodie.keep.min.commits", "2"),
        ("hoodie.keep.max.commits", "3"),
    ];
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    Table::create(&uri)
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .with_option(KEEP[0].0, KEEP[0].1)
        .with_option(KEEP[1].0, KEEP[1].1)
        .create()
        .await
        .unwrap();
    // Archival needs a metadata compaction to have run after a commit.
    let compact = [("hoodie.metadata.compact.max.delta.commits", "1")];
    let mut table = Table::new_with_options(&uri, compact).await.unwrap();
    table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
    table.upsert([batch(&[("a", "sf", 2, 11)])]).await.unwrap();

    // Completed instant files of a timeline directory, by suffix.
    let completed = |timeline: &str, suffix: &str| -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir.path().join(timeline))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.ends_with(suffix) && name.contains('_'))
            .collect();
        names.sort();
        names
    };
    const MDT: &str = ".hoodie/metadata/.hoodie/timeline";
    let mdt_compactions = completed(MDT, ".commit").len();
    let latest_mdt_compaction = completed(MDT, ".commit").pop().unwrap_or_default();
    let mdt_delta_commits = completed(MDT, ".deltacommit")
        .into_iter()
        .filter(|name| *name > latest_mdt_compaction)
        .count();

    // The data compaction and this write each add a metadata delta commit,
    // which brings the metadata table to its threshold.
    let threshold = (mdt_delta_commits + 2).to_string();
    let mut options = KEEP.map(|(k, v)| (k.to_string(), v.to_string())).to_vec();
    options.push((
        "hoodie.metadata.compact.max.delta.commits".to_string(),
        threshold,
    ));
    let mut writer = Table::new_with_options(&uri, options).await.unwrap();
    let compaction_uri = uri.clone();
    let compaction = Box::pin(async move {
        let mut compactor = Table::new(&compaction_uri).await.unwrap();
        assert!(compactor.compact().await.unwrap().requested_time.is_some());
    });
    let storage = writer.file_system_view.storage.clone();
    let store = BeforeRequestStore::before_put(
        storage.object_store.clone(),
        |path| !path.as_ref().contains("/.hoodie/"),
        compaction,
    );
    writer.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store.clone(),
        storage.hudi_configs.clone(),
    );
    writer.upsert([batch(&[("b", "ny", 3, 30)])]).await.unwrap();
    assert!(!store.is_armed(), "the compaction did not run");

    let data_commits = [".commit", ".deltacommit"]
        .iter()
        .map(|suffix| completed(".hoodie/timeline", suffix).len())
        .sum::<usize>();
    assert!(
        data_commits <= 3,
        "{data_commits} active commits, keep.max=3"
    );
    assert_eq!(
        completed(MDT, ".commit").len(),
        mdt_compactions + 1,
        "the metadata table was not compacted at its threshold"
    );
    assert_eq!(rows(&Table::new(&uri).await.unwrap()).await, 2);
}

/// The completed write count read while a commit file is being put differs
/// from the count once that put has landed, so a write that read it then, and
/// listed the timeline before the commit landed, does not take its listing as
/// complete.
#[tokio::test]
async fn test_completed_write_count_moves_past_a_commit_put() {
    use crate::storage::fault::BeforeRequestStore;
    use std::sync::atomic::{AtomicU64, Ordering};
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();

    let count = crate::write::lock::completed_write_count(&table);
    let during_put = Arc::new(AtomicU64::new(u64::MAX));
    let (count_in_put, seen) = (count.clone(), during_put.clone());
    let storage = table.file_system_view.storage.clone();
    let store = BeforeRequestStore::before_put(
        storage.object_store.clone(),
        |path| path.as_ref().contains("/.hoodie/timeline/") && path.as_ref().ends_with(".commit"),
        Box::pin(async move { seen.store(count_in_put.load(Ordering::SeqCst), Ordering::SeqCst) }),
    );
    table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store.clone(),
        storage.hudi_configs.clone(),
    );
    table.append([batch(&[("b", "sf", 2, 20)])]).await.unwrap();
    assert!(!store.is_armed(), "the commit put was not reached");
    assert_ne!(
        during_put.load(Ordering::SeqCst),
        count.load(Ordering::SeqCst)
    );
}

/// A write fences its metadata delta commit once its data instant is
/// requested, the requested file before the inflight one, so a crash between
/// the two leaves a lone metadata requested file beside the pending data
/// instant. The next write rolls both back.
#[tokio::test]
async fn test_rollback_removes_a_lone_metadata_requested_file() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    table
        .append([batch(&[("a", "sf", 1, 10), ("b", "ny", 1, 20)])])
        .await
        .unwrap();

    let failed = crate::write::append::generate_instant_time("local").await;
    let storage = table.file_system_view.storage.clone();
    for name in [
        format!(".hoodie/timeline/{failed}.commit.requested"),
        format!(".hoodie/timeline/{failed}.inflight"),
        format!(".hoodie/metadata/.hoodie/timeline/{failed}.deltacommit.requested"),
    ] {
        storage.put_file(&name, Vec::<u8>::new()).await.unwrap();
    }

    let mut fresh = Table::new(uri).await.unwrap();
    fresh.append([batch(&[("d", "ny", 3, 40)])]).await.unwrap();
    for timeline in [".hoodie/timeline", ".hoodie/metadata/.hoodie/timeline"] {
        let left: Vec<String> = std::fs::read_dir(dir.path().join(timeline))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.starts_with(&failed) && !name.contains(".rollback"))
            .collect();
        assert!(left.is_empty(), "{timeline}: {left:?}");
    }
    assert_eq!(rows(&Table::new(uri).await.unwrap()).await, 3);
}

/// Wraps `table`'s store so that puts `faulted` matches fail as `fault`
/// does, each only once `delay`, when given, has passed.
fn fault_puts(
    table: &mut Table,
    fault: crate::storage::fault::PutFault,
    delay: Option<std::time::Duration>,
    faulted: fn(&str) -> bool,
) -> Arc<crate::storage::fault::FaultyPutStore> {
    use crate::storage::fault::{FaultyPutStore, LateLandingPutStore};
    let storage = table.file_system_view.storage.clone();
    let inner: Arc<dyn object_store::ObjectStore> = match delay {
        Some(delay) => LateLandingPutStore::new(storage.object_store.clone(), delay, move |p| {
            faulted(p.as_ref())
        }),
        None => storage.object_store.clone(),
    };
    let store = FaultyPutStore::new_for_any_put(inner, fault, move |p| faulted(p.as_ref()));
    table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store.clone(),
        storage.hudi_configs.clone(),
    );
    store
}

/// Every data file of the table, by path relative to its base.
fn data_files(base: &std::path::Path) -> Vec<String> {
    fn walk(root: &std::path::Path, dir: &std::path::Path, out: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            let relative = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .to_string();
            if relative.starts_with(".hoodie") {
                continue;
            }
            if path.is_dir() {
                walk(root, &path, out);
            } else if relative.contains(".parquet") || relative.contains(".log.") {
                out.push(relative);
            }
        }
    }
    let mut out = Vec::new();
    walk(base, base, &mut out);
    out.sort();
    out
}

/// `v` of the row keyed `id`.
async fn value_of(table: &Table, id: &str) -> i64 {
    use arrow::array::AsArray;
    for batch in table.read(&ReadOptions::new()).await.unwrap() {
        let ids = batch.column_by_name("id").unwrap().as_string::<i32>();
        let values = batch
            .column_by_name("v")
            .unwrap()
            .as_primitive::<arrow::datatypes::Int64Type>();
        if let Some(row) = (0..batch.num_rows()).find(|&row| ids.value(row) == id) {
            return values.value(row);
        }
    }
    panic!("no row keyed {id}");
}

/// A merge-on-read upsert updates the metadata table while it puts its data
/// files. One whose data put fails after its metadata logs have landed fails,
/// and the next write rolls it back: the table reads as before the upsert.
#[tokio::test]
async fn test_failed_mor_data_put_after_metadata_logs_rolls_back() {
    use crate::storage::fault::PutFault;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("t")
        .with_table_type(crate::config::table::TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    table
        .append([batch(&[("a", "sf", 1, 10), ("b", "ny", 1, 20)])])
        .await
        .unwrap();
    let logs_before = mdt_log_files(dir.path());

    // The update's log lands late and its put then fails.
    let store = fault_puts(
        &mut table,
        PutFault::LandedThenError,
        Some(std::time::Duration::from_millis(300)),
        |path| !path.contains(".hoodie/") && path.contains(".log."),
    );
    let result = table.upsert([batch(&[("a", "sf", 2, 11)])]).await;
    assert!(result.is_err(), "the faulted put must surface");
    assert!(!store.is_armed(), "the faulted put was not hit");
    let new_logs: Vec<_> = mdt_log_files(dir.path())
        .into_iter()
        .filter(|path| !logs_before.contains(path))
        .collect();
    assert!(!new_logs.is_empty(), "the metadata logs did not land");

    let mut fresh = Table::new(uri).await.unwrap();
    fresh.append([batch(&[("d", "ny", 3, 40)])]).await.unwrap();
    assert!(new_logs.iter().all(|path| !path.exists()), "{new_logs:?}");
    let reader = Table::new(uri).await.unwrap();
    assert_eq!(rows(&reader).await, 3);
    assert_eq!(value_of(&reader, "a").await, 10);
}

/// A write whose markers are not stored puts no data file: each put waits for
/// the markers, which the reads and encodes do not.
#[tokio::test]
async fn test_failed_marker_put_puts_no_data_file() {
    use crate::config::table::TableTypeValue;
    use crate::storage::fault::PutFault;
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = Table::create(uri)
            .with_table_name("t")
            .with_table_type(table_type.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[("a", "sf", 1, 10), ("b", "ny", 1, 20)])])
            .await
            .unwrap();
        let before = data_files(dir.path());

        let store = fault_puts(&mut table, PutFault::NotLanded, None, |path| {
            path.contains(".hoodie/.temp/") && path.ends_with("/MARKERS0")
        });
        // An update and an insert into an existing partition.
        let result = table
            .upsert([batch(&[("a", "sf", 2, 11), ("c", "sf", 2, 30)])])
            .await;
        assert!(
            result.is_err(),
            "{table_type:?}: the faulted put must surface"
        );
        assert!(
            !store.is_armed(),
            "{table_type:?}: the faulted put was not hit"
        );
        assert_eq!(data_files(dir.path()), before, "{table_type:?}");

        let mut fresh = Table::new(uri).await.unwrap();
        fresh.append([batch(&[("d", "ny", 3, 40)])]).await.unwrap();
        assert_eq!(
            rows(&Table::new(uri).await.unwrap()).await,
            3,
            "{table_type:?}"
        );
    }
}

/// A merge-on-read upsert whose markers are not stored leaves the table's
/// index definitions as they were: every instant shares the file, so rolling
/// the write back cannot restore it.
#[tokio::test]
async fn test_failed_marker_put_keeps_index_definitions() {
    use crate::metadata::table::column_stats::COLUMN_STATS_COLUMN_LIST_KEY;
    use crate::storage::fault::PutFault;
    use crate::write::metadata::DEFAULT_INDEX_DEFINITION_PATH;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    table
        .append([batch(&[("a", "sf", 1, 10), ("b", "ny", 1, 20)])])
        .await
        .unwrap();
    let definitions = dir.path().join(DEFAULT_INDEX_DEFINITION_PATH);
    let before = std::fs::read(&definitions).unwrap();
    // Indexing only `v` changes the column_stats definition.
    let upsert = || batch(&[("a", "sf", 2, 11), ("c", "sf", 2, 30)]);
    let narrowed = || Table::new_with_options(uri, [(COLUMN_STATS_COLUMN_LIST_KEY, "v")]);

    let mut failing = narrowed().await.unwrap();
    let store = fault_puts(&mut failing, PutFault::NotLanded, None, |path| {
        path.contains(".hoodie/.temp/") && path.ends_with("/MARKERS0")
    });
    assert!(failing.upsert([upsert()]).await.is_err());
    assert!(!store.is_armed(), "the faulted put was not hit");
    assert_eq!(std::fs::read(&definitions).unwrap(), before);

    narrowed().await.unwrap().upsert([upsert()]).await.unwrap();
    assert_ne!(std::fs::read(&definitions).unwrap(), before);
}

/// A compaction that requests and completes while a merge-on-read delete
/// looks its keys up is not requested above the delete's instant, so once
/// archival takes the delete's completion time out of the active timeline the
/// delete log still attaches to the compacted slice and the row stays deleted.
#[tokio::test]
async fn test_compaction_during_a_delete_lookup_keeps_the_row_deleted() {
    use crate::storage::fault::BeforeRequestStore;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let keep = [
        ("hoodie.keep.min.commits", "1"),
        ("hoodie.keep.max.commits", "1"),
    ];
    // File listing comes from storage, so the delete lists the partition it
    // looks its keys up in.
    let mut table = Table::create(&uri)
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .with_metadata_table_enabled(false)
        .create()
        .await
        .unwrap();
    table
        .append([batch(&[("a", "sf", 1, 10), ("b", "sf", 1, 20)])])
        .await
        .unwrap();
    table.upsert([batch(&[("b", "sf", 2, 21)])]).await.unwrap();

    let mut writer = Table::new_with_options(&uri, keep).await.unwrap();
    let compaction_uri = uri.clone();
    let compaction = Box::pin(async move {
        let mut compactor = Table::new(&compaction_uri).await.unwrap();
        assert!(compactor.compact().await.unwrap().requested_time.is_some());
    });
    let storage = writer.file_system_view.storage.clone();
    let store = BeforeRequestStore::before_list(
        storage.object_store.clone(),
        |prefix| prefix.as_ref().contains("city=sf"),
        compaction,
    );
    writer.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store.clone(),
        storage.hudi_configs.clone(),
    );
    writer
        .delete_keys([crate::index::HoodieKey {
            record_key: "a".to_string(),
            partition_path: "city=sf".to_string(),
        }])
        .await
        .unwrap();
    assert!(!store.is_armed(), "the compaction did not run");
    writer.append([batch(&[("c", "ny", 3, 30)])]).await.unwrap();

    let mut ids = Vec::new();
    for batch in Table::new(&uri)
        .await
        .unwrap()
        .read(&ReadOptions::new())
        .await
        .unwrap()
    {
        let column = batch.column_by_name("id").unwrap();
        let column = column.as_any().downcast_ref::<StringArray>().unwrap();
        ids.extend(column.iter().flatten().map(str::to_string));
    }
    ids.sort();
    assert_eq!(ids, ["b", "c"]);
}

/// Table options, as the heartbeat tests vary them.
type Options<'a> = &'a [(&'a str, &'a str)];

/// Wraps `table`'s object store in the store `wrap` builds around it.
fn wrap_store<S: object_store::ObjectStore>(
    table: &mut Table,
    wrap: impl FnOnce(Arc<dyn object_store::ObjectStore>) -> Arc<S>,
) -> Arc<S> {
    let storage = table.file_system_view.storage.clone();
    let store = wrap(storage.object_store.clone());
    table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store.clone(),
        storage.hudi_configs.clone(),
    );
    store
}

/// A seeded single-partition table of `table_type` on `dir`.
async fn seeded_table(dir: &std::path::Path, table_type: TableTypeValue) -> Table {
    seeded_table_with(dir, table_type, true).await
}

/// [`seeded_table`] with or without a metadata table.
async fn seeded_table_with(
    dir: &std::path::Path,
    table_type: TableTypeValue,
    metadata: bool,
) -> Table {
    let mut table = Table::create(dir.to_str().unwrap())
        .with_table_name("t")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .with_metadata_table_enabled(metadata)
        .create()
        .await
        .unwrap();
    table
        .append([batch(&[("seed", "sf", 1, 0)])])
        .await
        .unwrap();
    table
}

/// A handle on `dir` as another process opens it: through a symlink, which this
/// process takes for another table, so the handle shares neither the in-process
/// lock nor the completed write count with handles opened on `dir`.
async fn other_process(dir: &std::path::Path) -> Table {
    Table::new(&other_process_uri(dir)).await.unwrap()
}

/// The symlink is under `.hoodie`, where it is no partition of the table.
fn other_process_uri(dir: &std::path::Path) -> String {
    let link = dir.join(".hoodie/other-process");
    if !link.exists() {
        #[cfg(unix)]
        std::os::unix::fs::symlink(dir, &link).unwrap();
        #[cfg(windows)]
        std::os::windows::fs::symlink_dir(dir, &link).unwrap();
    }
    link.to_str().unwrap().to_string()
}

/// Rows written by writer `prefix`.
fn writer_rows(prefix: &str) -> RecordBatch {
    let ids: Vec<String> = (0..3).map(|i| format!("{prefix}{i}")).collect();
    let rows: Vec<(&str, &str, i64, i64)> =
        ids.iter().map(|id| (id.as_str(), "sf", 2, 1)).collect();
    batch(&rows)
}

/// The data timeline as listed now.
async fn data_timeline(dir: &std::path::Path) -> crate::write::rollback::TimelineListing {
    let table = Table::new(dir.to_str().unwrap()).await.unwrap();
    crate::write::rollback::list_timeline(
        table.file_system_view.storage.as_ref(),
        ".hoodie/timeline",
    )
    .await
    .unwrap()
}

/// File names under `.hoodie/.heartbeat`.
fn heartbeat_files(dir: &std::path::Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join(".hoodie/.heartbeat"))
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().to_string())
        .collect();
    names.sort();
    names
}

/// Completed instants that a completed rollback also targets: a commit that
/// landed after another writer rolled it back.
async fn rolled_back_completed_instants(dir: &std::path::Path) -> Vec<String> {
    let listing = data_timeline(dir).await;
    let completed: Vec<&str> = listing
        .completed
        .iter()
        .filter(|(_, action)| action != "rollback")
        .map(|(timestamp, _)| timestamp.as_str())
        .collect();
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir.join(".hoodie/timeline")).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().to_string();
        if !name.ends_with(".rollback") {
            continue;
        }
        let bytes = std::fs::read(dir.join(".hoodie/timeline").join(&name)).unwrap();
        let metadata =
            crate::metadata::rollback::HoodieRollbackMetadata::from_avro_bytes(&bytes).unwrap();
        found.extend(
            metadata
                .commits_rollback
                .into_iter()
                .filter(|target| completed.contains(&target.as_str())),
        );
    }
    found
}

/// Two writers whose upserts overlap: the second starts while the first has
/// fenced its instant and not yet written a data file. The second must not
/// roll the first back, and at most one of them commits.
#[tokio::test]
async fn test_single_writer_refuses_a_writer_that_would_roll_back_a_running_one() {
    use crate::storage::fault::BeforeRequestStore;
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempfile::tempdir().unwrap();
        let mut first = seeded_table(dir.path(), table_type.clone()).await;
        let second_result = Arc::new(std::sync::Mutex::new(None));
        let (slot, second_dir) = (second_result.clone(), dir.path().to_path_buf());
        let second = Box::pin(async move {
            let mut second = other_process(&second_dir).await;
            let result = second.upsert([writer_rows("b")]).await;
            *slot.lock().unwrap() = Some(result);
        });
        let store = wrap_store(&mut first, |inner| {
            BeforeRequestStore::before_put(
                inner,
                |path| {
                    path.as_ref().contains("/.hoodie/.temp/") && !path.as_ref().contains("metadata")
                },
                second,
            )
        });
        let first_result = first.upsert([writer_rows("a")]).await;
        assert!(
            !store.is_armed(),
            "{table_type:?}: the second writer did not run"
        );
        let second_result = second_result.lock().unwrap().take().unwrap();

        assert!(
            first_result.is_err() || second_result.is_err(),
            "{table_type:?}: both overlapping writers committed"
        );
        let first_instant = first_result.unwrap().requested_time.unwrap();
        let error = second_result.unwrap_err();
        assert!(
            matches!(&error, CoreError::WriteConflict { reason: crate::error::WriteConflictReason::InstantLost, message } if message.contains(&first_instant)),
            "{table_type:?}: {error}"
        );
        assert_eq!(
            rolled_back_completed_instants(dir.path()).await,
            Vec::<String>::new(),
            "{table_type:?}"
        );
        assert!(data_timeline(dir.path()).await.pending.is_empty());
        assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(rows(&reader).await, 4, "{table_type:?}");
    }
}

/// A writer that listed the timeline before another writer fenced its
/// instant, and fences its own while the other is still running, finds the
/// other's instant pending once its own fencing files are stored, and is
/// refused before it writes a data file. Its fencing files and heartbeat go.
#[tokio::test]
async fn test_single_writer_refuses_a_writer_whose_plan_predates_a_pending_instant() {
    use crate::storage::fault::BeforeRequestStore;
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempfile::tempdir().unwrap();
        let mut late = seeded_table(dir.path(), table_type.clone()).await;
        let (fenced_tx, fenced_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let mut early = other_process(dir.path()).await;
        wrap_store(&mut early, |inner| {
            BeforeRequestStore::before_put(
                inner,
                |path| {
                    path.as_ref().contains("/.hoodie/.temp/") && !path.as_ref().contains("metadata")
                },
                Box::pin(async move {
                    fenced_tx.send(()).unwrap();
                    release_rx.await.unwrap();
                }),
            )
        });
        let early_task = Arc::new(std::sync::Mutex::new(None));
        let task_slot = early_task.clone();
        // Between the late writer's timeline listing and its requested file,
        // the early writer lists, fences and stops before its markers.
        let between = Box::pin(async move {
            *task_slot.lock().unwrap() = Some(tokio::spawn(async move {
                early.upsert([writer_rows("b")]).await
            }));
            fenced_rx.await.unwrap();
        });
        wrap_store(&mut late, |inner| {
            BeforeRequestStore::before_put(
                inner,
                |path| {
                    path.as_ref().contains("/.hoodie/timeline/")
                        && path.as_ref().ends_with(".requested")
                        && !path.as_ref().contains("metadata")
                },
                between,
            )
        });
        let late_result = late.upsert([writer_rows("a")]).await;
        release_tx.send(()).unwrap();
        let early_task = early_task.lock().unwrap().take().unwrap();
        let early_result = early_task.await.unwrap();

        assert!(
            late_result.is_err() || early_result.is_err(),
            "{table_type:?}: both overlapping writers committed"
        );
        let error = late_result.unwrap_err();
        assert!(
            matches!(&error, CoreError::WriteConflict { reason: crate::error::WriteConflictReason::InstantLost, message } if message.contains("pending")),
            "{table_type:?}: {error}"
        );
        early_result.unwrap();
        assert!(data_timeline(dir.path()).await.pending.is_empty());
        assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(rows(&reader).await, 4, "{table_type:?}");
    }
}

/// A writer that listed the timeline before another writer's whole write
/// completed plans from a snapshot without that commit. It is refused once
/// its fencing files are stored, rather than rewriting the file group from
/// the stale snapshot and hiding the other writer's rows.
#[tokio::test]
async fn test_single_writer_refuses_a_writer_whose_plan_predates_a_commit() {
    use crate::storage::fault::BeforeRequestStore;
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempfile::tempdir().unwrap();
        let mut late = seeded_table(dir.path(), table_type.clone()).await;
        let other_dir = dir.path().to_path_buf();
        let whole_write = Box::pin(async move {
            let mut other = other_process(&other_dir).await;
            other.upsert([writer_rows("b")]).await.unwrap();
        });
        wrap_store(&mut late, |inner| {
            BeforeRequestStore::before_put(
                inner,
                |path| {
                    path.as_ref().contains("/.hoodie/timeline/")
                        && path.as_ref().ends_with(".requested")
                        && !path.as_ref().contains("metadata")
                },
                whole_write,
            )
        });
        let result = late.upsert([writer_rows("a")]).await;
        let error = result.unwrap_err();
        assert!(
            matches!(&error, CoreError::WriteConflict { reason: crate::error::WriteConflictReason::InstantLost, message } if message.contains("completed")),
            "{table_type:?}: {error}"
        );
        assert!(data_timeline(dir.path()).await.pending.is_empty());
        assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(rows(&reader).await, 4, "{table_type:?}");
    }
}

/// A write that mints the instant time another write already fenced, as two
/// processes can within one millisecond, is refused without stopping or
/// deleting the heartbeat, which is the other write's too, so a writer that
/// starts meanwhile does not roll the running write back. It loses the
/// requested file to a write of the same action, the metadata table's fencing
/// files to one of another action, and without a metadata table finds the
/// other action's instant when it lists the timeline. It succeeds once the
/// other write completed.
#[tokio::test]
async fn test_single_writer_same_instant_time_keeps_the_running_writers_heartbeat() {
    use crate::storage::fault::{BeforeRequestStore, SameInstantTimeStore};
    // (the loser overwrites, metadata table, rows once the loser's retry completes)
    let cases = [(false, true, 7), (true, true, 3), (true, false, 3)];
    for (overwrite, metadata, rows_after_retry) in cases {
        let case = format!("overwrite: {overwrite}, metadata: {metadata}");
        let dir = tempfile::tempdir().unwrap();
        let mut running =
            seeded_table_with(dir.path(), TableTypeValue::CopyOnWrite, metadata).await;
        let instant_time = Arc::new(std::sync::Mutex::new(None::<String>));
        let is_requested = |path: &object_store::path::Path| {
            path.as_ref().contains("/.hoodie/timeline/")
                && path.as_ref().ends_with(".requested")
                && !path.as_ref().contains("metadata")
        };

        // The loser: another process whose instant time is the running write's.
        let mut loser = other_process(dir.path()).await;
        let target = instant_time.clone();
        wrap_store(&mut loser, |inner| SameInstantTimeStore::new(inner, target));
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
        let (go_tx, go_rx) = tokio::sync::oneshot::channel::<()>();
        wrap_store(&mut loser, |inner| {
            BeforeRequestStore::before_put(
                inner,
                is_requested,
                Box::pin(async move {
                    ready_tx.send(()).unwrap();
                    go_rx.await.unwrap();
                }),
            )
        });
        let loser_write = move |mut loser: Table| async move {
            if overwrite {
                loser.overwrite([writer_rows("b")]).await
            } else {
                loser.upsert([writer_rows("b")]).await
            }
        };

        // Both list the timeline before either fences: the loser runs up to its
        // requested file while the running write is about to store its own.
        let loser_task = Arc::new(std::sync::Mutex::new(None));
        let task_slot = loser_task.clone();
        let recorded = instant_time.clone();
        wrap_store(&mut running, |inner| {
            BeforeRequestStore::before_put(
                inner,
                move |path| {
                    let matched = is_requested(path);
                    if matched {
                        let name = path.as_ref().rsplit('/').next().unwrap();
                        let instant: String =
                            name.chars().take_while(char::is_ascii_digit).collect();
                        *recorded.lock().unwrap() = Some(instant);
                    }
                    matched
                },
                Box::pin(async move {
                    *task_slot.lock().unwrap() = Some(tokio::spawn(loser_write(loser)));
                    ready_rx.await.unwrap();
                }),
            )
        });
        // Once the running write is fenced, the loser goes on, and then
        // another writer starts while the running write has written nothing.
        let results = Arc::new(std::sync::Mutex::new(None));
        let slot = results.clone();
        let other_dir = dir.path().to_path_buf();
        wrap_store(&mut running, |inner| {
            BeforeRequestStore::before_put(
                inner,
                |path| {
                    path.as_ref().contains("/.hoodie/.temp/") && !path.as_ref().contains("metadata")
                },
                Box::pin(async move {
                    go_tx.send(()).unwrap();
                    let loser_task = loser_task.lock().unwrap().take().unwrap();
                    let lost = loser_task.await.unwrap();
                    let started = other_process(&other_dir)
                        .await
                        .upsert([writer_rows("c")])
                        .await;
                    *slot.lock().unwrap() = Some((lost, started));
                }),
            )
        });

        let written = running.upsert([writer_rows("a")]).await;
        let instant = instant_time.lock().unwrap().clone().unwrap();
        let (lost, started) = results.lock().unwrap().take().unwrap();
        let error = started.expect_err(&format!(
            "{case}: the writer that started meanwhile rolled the running write back"
        ));
        assert!(
            matches!(&error, CoreError::WriteConflict { reason: crate::error::WriteConflictReason::InstantLost, message } if message.contains(&instant)),
            "{case}: the writer that started meanwhile: {error}"
        );
        assert_eq!(
            written.unwrap().requested_time,
            Some(instant.clone()),
            "{case}"
        );
        let error = lost.unwrap_err();
        assert!(
            matches!(&error, CoreError::WriteConflict { reason: crate::error::WriteConflictReason::InstantLost, message } if message.contains("same")),
            "{case}: the loser: {error}"
        );
        assert_eq!(
            rolled_back_completed_instants(dir.path()).await,
            Vec::<String>::new(),
            "{case}"
        );
        assert!(data_timeline(dir.path()).await.pending.is_empty(), "{case}");
        assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new(), "{case}");
        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(rows(&reader).await, 4, "{case}");

        loser_write(other_process(dir.path()).await).await.unwrap();
        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(rows(&reader).await, rows_after_retry, "{case}");
    }
}

/// A write that another writer rolled back, judging its heartbeat expired,
/// fails at its completion instead of completing an instant whose data files
/// the rollback deleted, and deletes the data files it stored after the
/// rollback was planned. The other writer runs before the write stores its
/// data file, or later, while it updates the metadata table.
#[tokio::test]
async fn test_single_writer_rolled_back_write_does_not_complete() {
    use crate::storage::fault::BeforeRequestStore;
    let before_data_file = |path: &object_store::path::Path| {
        path.as_ref().ends_with(".parquet") && !path.as_ref().contains("/.hoodie/")
    };
    let before_metadata_completion = |path: &object_store::path::Path| {
        path.as_ref().contains("/metadata/.hoodie/timeline/")
            && path.as_ref().ends_with(".deltacommit")
    };
    type Matches = fn(&object_store::path::Path) -> bool;
    let pauses: [(&str, Matches); 2] = [
        ("data file", before_data_file),
        ("metadata completion", before_metadata_completion),
    ];
    for (pause, matches) in pauses {
        let dir = tempfile::tempdir().unwrap();
        let mut table = seeded_table(dir.path(), TableTypeValue::CopyOnWrite).await;
        let other = Arc::new(std::sync::Mutex::new(None));
        let (slot, other_dir) = (other.clone(), dir.path().to_path_buf());
        wrap_store(&mut table, |inner| {
            BeforeRequestStore::before_put(
                inner,
                matches,
                Box::pin(async move {
                    // Age the heartbeat past every expiry, as a writer with a
                    // shorter one would judge it.
                    let instant = heartbeat_files(&other_dir).pop().unwrap();
                    std::fs::File::options()
                        .write(true)
                        .open(other_dir.join(".hoodie/.heartbeat").join(&instant))
                        .unwrap()
                        .set_modified(std::time::SystemTime::UNIX_EPOCH)
                        .unwrap();
                    let result = other_process(&other_dir)
                        .await
                        .upsert([writer_rows("b")])
                        .await;
                    *slot.lock().unwrap() = Some((instant, result));
                }),
            )
        });
        let result = table.upsert([writer_rows("a")]).await;
        let (instant, other_result) = other.lock().unwrap().take().unwrap();
        other_result.unwrap();
        let error = result.expect_err(&format!(
            "{pause}: the write another writer rolled back completed"
        ));
        assert!(
            matches!(&error, CoreError::WriteConflict { reason: crate::error::WriteConflictReason::InstantLost, message } if message.contains("rolled it back")),
            "{pause}: {error}"
        );
        assert_eq!(
            data_files(dir.path())
                .into_iter()
                .filter(|name| name.contains(&instant))
                .collect::<Vec<_>>(),
            Vec::<String>::new(),
            "{pause}"
        );
        assert_eq!(
            rolled_back_completed_instants(dir.path()).await,
            Vec::<String>::new(),
            "{pause}"
        );
        assert!(
            data_timeline(dir.path()).await.pending.is_empty(),
            "{pause}"
        );
        assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new(), "{pause}");
        let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        assert_eq!(rows(&reader).await, 4, "{pause}");
    }
}

/// With one tolerable miss the expiry is a single interval, so the heartbeat
/// is stored twice per interval: a write that outlasts the interval, with
/// refreshes that run up to 18 s late, still commits. Tokio's clock is
/// paused, so time moves only when the test moves it.
#[tokio::test(start_paused = true)]
async fn test_single_writer_heartbeat_with_one_tolerable_miss_outlasts_its_interval() {
    use crate::storage::fault::BeforeRequestStore;
    let dir = tempfile::tempdir().unwrap();
    seeded_table(dir.path(), TableTypeValue::CopyOnWrite).await;
    let options = [
        ("hoodie.client.heartbeat.interval_in_ms", "60000"),
        ("hoodie.client.heartbeat.tolerable.misses", "1"),
    ];
    let mut table = Table::new_with_options(dir.path().to_str().unwrap(), options)
        .await
        .unwrap();
    wrap_store(&mut table, |inner| {
        BeforeRequestStore::before_put(
            inner,
            |path| path.as_ref().contains("/.hoodie/.temp/") && !path.as_ref().contains("metadata"),
            Box::pin(async {
                // 90 s of writing in 18 s steps; each refresh due in a
                // step runs, late, at its end.
                for _ in 0..5 {
                    tokio::time::advance(std::time::Duration::from_secs(18)).await;
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            }),
        )
    });
    table.upsert([writer_rows("a")]).await.unwrap();
}

/// A pending instant another writer left, with a heartbeat at Java's path
/// (an empty `.hoodie/.heartbeat/<instant>` object, as `HoodieHeartbeatClient`
/// stores it): the next write refuses while the heartbeat is live, and rolls
/// the instant back and deletes the heartbeat once it is older than the
/// interval times the tolerable misses.
#[tokio::test]
async fn test_single_writer_heartbeat_age_decides_rollback() {
    let minute = std::time::Duration::from_secs(60);
    let short = [
        ("hoodie.client.heartbeat.interval_in_ms", "1000"),
        ("hoodie.client.heartbeat.tolerable.misses", "2"),
    ];
    // (options, heartbeat age, rolled back): Java's defaults expire after 10 minutes.
    let cases: [(Options, std::time::Duration, bool); 4] = [
        (&[], std::time::Duration::ZERO, false),
        (&[], 9 * minute, false),
        (&[], 11 * minute, true),
        (&short, std::time::Duration::from_secs(3), true),
    ];
    for (options, age, rolled_back) in cases {
        let dir = tempfile::tempdir().unwrap();
        let table = seeded_table(dir.path(), TableTypeValue::CopyOnWrite).await;
        let pending = crate::write::append::generate_instant_time(
            &crate::write::metadata::timeline_timezone(&table.hudi_configs),
        )
        .await;
        let storage = table.file_system_view.storage.clone();
        for name in [
            format!(".hoodie/timeline/{pending}.commit.requested"),
            format!(".hoodie/timeline/{pending}.inflight"),
        ] {
            storage.put_file(&name, Vec::<u8>::new()).await.unwrap();
        }
        let heartbeat = dir.path().join(".hoodie/.heartbeat").join(&pending);
        std::fs::create_dir_all(heartbeat.parent().unwrap()).unwrap();
        std::fs::File::create(&heartbeat)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - age)
            .unwrap();

        let mut next = Table::new_with_options(dir.path().to_str().unwrap(), options.to_vec())
            .await
            .unwrap();
        let result = next.append([batch(&[("c", "sf", 3, 0)])]).await;
        let listing = data_timeline(dir.path()).await;
        let still_pending = listing.pending.iter().any(|i| i.timestamp == pending);
        if rolled_back {
            result.unwrap();
            assert!(!still_pending, "{options:?} {age:?}");
            assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
            assert_eq!(rows(&next).await, 2);
        } else {
            let error = result.unwrap_err();
            assert!(
                matches!(&error, CoreError::WriteConflict { reason: crate::error::WriteConflictReason::InstantLost, message } if message.contains(&pending)),
                "{options:?} {age:?}: {error}"
            );
            assert!(still_pending, "{options:?} {age:?}");
            assert!(listing.completed.iter().all(|(_, a)| a != "rollback"));
            assert_eq!(heartbeat_files(dir.path()), vec![pending.clone()]);
        }
    }
}

/// A write keeps an empty heartbeat at `.hoodie/.heartbeat/<instant>` while
/// it runs, and deletes it when it completes, when it fails, when it aborts an
/// instant that wrote nothing, and when its future is dropped. A failed or
/// dropped write's instant is then rolled back by the next write of the same
/// handle at once.
#[tokio::test]
async fn test_single_writer_heartbeat_lifecycle() {
    use crate::storage::fault::{BeforeRequestStore, PutFault};
    let dir = tempfile::tempdir().unwrap();
    let mut table = seeded_table(dir.path(), TableTypeValue::CopyOnWrite).await;
    let is_marker = |path: &object_store::path::Path| {
        path.as_ref().contains("/.hoodie/.temp/") && !path.as_ref().contains("metadata")
    };

    // While the write runs: one empty heartbeat named by the pending instant.
    let seen = Arc::new(std::sync::Mutex::new(None));
    let (slot, observed_dir) = (seen.clone(), dir.path().to_path_buf());
    wrap_store(&mut table, |inner| {
        BeforeRequestStore::before_put(
            inner,
            is_marker,
            Box::pin(async move {
                let pending = data_timeline(&observed_dir).await.pending;
                let heartbeats = heartbeat_files(&observed_dir);
                let sizes: Vec<u64> = heartbeats
                    .iter()
                    .map(|name| {
                        std::fs::metadata(observed_dir.join(".hoodie/.heartbeat").join(name))
                            .unwrap()
                            .len()
                    })
                    .collect();
                *slot.lock().unwrap() = Some((pending, heartbeats, sizes));
            }),
        )
    });
    let written = table.upsert([writer_rows("a")]).await.unwrap();
    let (pending, heartbeats, sizes) = seen.lock().unwrap().take().unwrap();
    let instant = written.requested_time.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].timestamp, instant);
    assert_eq!(heartbeats, vec![instant]);
    assert_eq!(sizes, vec![0]);
    assert_eq!(
        heartbeat_files(dir.path()),
        Vec::<String>::new(),
        "after commit"
    );

    // A write that fails at its commit deletes its heartbeat and leaves its
    // instant pending.
    let store = arm_completion_put_fault(&mut table, PutFault::NotLanded);
    table
        .delete_records([batch(&[("a0", "sf", 2, 1)])])
        .await
        .unwrap_err();
    assert!(!store.is_armed());
    let failed = data_timeline(dir.path()).await.pending;
    assert_eq!(failed.len(), 1);
    assert_eq!(
        heartbeat_files(dir.path()),
        Vec::<String>::new(),
        "after failure"
    );

    // A delete of an unknown key aborts the instant it began.
    let deleted = table
        .delete_keys([crate::index::HoodieKey {
            record_key: "unknown".to_string(),
            partition_path: "city=sf".to_string(),
        }])
        .await
        .unwrap();
    assert_eq!(deleted.requested_time, None);
    assert!(
        !data_timeline(dir.path())
            .await
            .pending
            .iter()
            .any(|i| i.timestamp == failed[0].timestamp)
    );
    assert_eq!(
        heartbeat_files(dir.path()),
        Vec::<String>::new(),
        "after abort"
    );

    // A write whose future is dropped mid-write.
    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel::<()>();
    wrap_store(&mut table, |inner| {
        BeforeRequestStore::before_put(
            inner,
            is_marker,
            Box::pin(async move {
                reached_tx.send(()).unwrap();
                futures::future::pending::<()>().await;
            }),
        )
    });
    {
        let write = std::pin::pin!(table.upsert([writer_rows("c")]));
        match futures::future::select(write, reached_rx).await {
            futures::future::Either::Right((reached, _)) => reached.unwrap(),
            futures::future::Either::Left((result, _)) => panic!("not dropped: {result:?}"),
        }
    }
    let dropped = data_timeline(dir.path()).await.pending;
    assert_eq!(dropped.len(), 1);
    table.upsert([writer_rows("d")]).await.unwrap();
    assert!(data_timeline(dir.path()).await.pending.is_empty());
    assert_eq!(rows(&table).await, 7);
}

/// A write whose own heartbeat has not been stored within the interval
/// times the tolerable misses fails at commit, since another writer may be
/// rolling it back already, and its refresher does not revive the heartbeat.
/// Tokio's clock is paused, so time moves only when the test moves it.
#[tokio::test(start_paused = true)]
async fn test_single_writer_expired_own_heartbeat_fails_the_commit() {
    use crate::storage::fault::BeforeRequestStore;
    let short = [
        ("hoodie.client.heartbeat.interval_in_ms", "1000"),
        ("hoodie.client.heartbeat.tolerable.misses", "5"),
    ];
    let seconds = std::time::Duration::from_secs;
    // (options, stall, expired, refreshed): Java's defaults refresh every
    // minute and expire after 10 minutes.
    let cases: [(Options, std::time::Duration, bool, bool); 4] = [
        (&[], seconds(6), false, false),
        (&[], seconds(601), true, false),
        (&short, seconds(2), false, true),
        (&short, seconds(6), true, false),
    ];
    for (options, stall, expired, refreshes) in cases {
        let dir = tempfile::tempdir().unwrap();
        seeded_table(dir.path(), TableTypeValue::CopyOnWrite).await;
        let mut table = Table::new_with_options(dir.path().to_str().unwrap(), options.to_vec())
            .await
            .unwrap();
        let observed_dir = dir.path().to_path_buf();
        let stamp = Arc::new(std::sync::Mutex::new(None));
        let slot = stamp.clone();
        wrap_store(&mut table, |inner| {
            BeforeRequestStore::before_put(
                inner,
                |path| {
                    path.as_ref().contains("/.hoodie/.temp/") && !path.as_ref().contains("metadata")
                },
                Box::pin(async move {
                    // Age the stored heartbeat so a refresh shows, then stall.
                    let name = heartbeat_files(&observed_dir).pop().unwrap();
                    let path = observed_dir.join(".hoodie/.heartbeat").join(name);
                    let aged = std::time::SystemTime::UNIX_EPOCH + seconds(1_000_000);
                    std::fs::File::options()
                        .write(true)
                        .open(&path)
                        .unwrap()
                        .set_modified(aged)
                        .unwrap();
                    tokio::time::advance(stall).await;
                    // Paused, a sleep returns once the runtime idles; a
                    // refresh under way keeps it busy until it lands.
                    let mut refreshed = false;
                    for _ in 0..200 {
                        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                        let modified = std::fs::metadata(&path).unwrap().modified().unwrap();
                        if modified != aged {
                            refreshed = true;
                            break;
                        }
                    }
                    *slot.lock().unwrap() = Some(refreshed);
                }),
            )
        });
        let result = table.upsert([writer_rows("a")]).await;
        let refreshed = stamp.lock().unwrap().take().unwrap();
        assert_eq!(refreshed, refreshes, "{options:?} {stall:?}");
        if expired {
            let error = result.unwrap_err();
            assert!(
                matches!(&error, CoreError::WriteConflict { reason: crate::error::WriteConflictReason::InstantLost, message } if message.contains("expired")),
                "{options:?} {stall:?}: {error}"
            );
            assert_eq!(heartbeat_files(dir.path()), Vec::<String>::new());
        } else {
            result.unwrap();
        }
    }
}

/// Lock and concurrency settings a single in-process writer cannot honor are
/// refused before anything is written, as are heartbeat settings Java
/// refuses; the settings it can honor are accepted.
#[tokio::test]
async fn test_single_writer_refuses_unsupported_settings() {
    let refused = [
        (
            "hoodie.write.concurrency.mode",
            "OPTIMISTIC_CONCURRENCY_CONTROL",
        ),
        (
            "hoodie.write.concurrency.mode",
            "NON_BLOCKING_CONCURRENCY_CONTROL",
        ),
        (
            "hoodie.write.lock.provider",
            "org.apache.hudi.aws.transaction.lock.DynamoDBBasedLockProvider",
        ),
        (
            "hoodie.write.lock.provider",
            "org.apache.hudi.client.transaction.lock.StorageBasedLockProvider",
        ),
        ("hoodie.client.heartbeat.interval_in_ms", "999"),
        ("hoodie.client.heartbeat.interval_in_ms", "1s"),
        ("hoodie.client.heartbeat.tolerable.misses", "-1"),
        ("hoodie.client.heartbeat.tolerable.misses", "0"),
        ("hoodie.client.heartbeat.interval_in_ms", "2147483648"),
    ];
    let accepted = [
        ("hoodie.write.concurrency.mode", "single_writer"),
        (
            "hoodie.write.lock.provider",
            "org.apache.hudi.client.transaction.lock.InProcessLockProvider",
        ),
        (
            "hoodie.write.lock.provider",
            "org.apache.hudi.core.transaction.lock.InProcessLockProvider",
        ),
        ("hoodie.client.heartbeat.interval_in_ms", "1000"),
    ];
    let dir = tempfile::tempdir().unwrap();
    seeded_table(dir.path(), TableTypeValue::CopyOnWrite).await;
    let timeline = || {
        let mut names: Vec<String> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        names.sort();
        names
    };
    for (key, value) in refused {
        let before = timeline();
        let mut table = Table::new_with_options(dir.path().to_str().unwrap(), [(key, value)])
            .await
            .unwrap();
        let error = table
            .append([batch(&[("c", "sf", 3, 0)])])
            .await
            .unwrap_err();
        assert!(error.to_string().contains(key), "{key}={value}: {error}");
        assert_eq!(timeline(), before, "{key}={value}");
    }
    for (key, value) in accepted {
        let mut table = Table::new_with_options(dir.path().to_str().unwrap(), [(key, value)])
            .await
            .unwrap();
        table
            .append([batch(&[("c", "sf", 3, 0)])])
            .await
            .unwrap_or_else(|e| panic!("{key}={value}: {e}"));
    }

    // `Table::create` stores every option as a table property, so it refuses
    // the lock and concurrency settings before storing anything, and creates
    // a table with the ones a write accepts.
    let create = |dir: std::path::PathBuf, key: &'static str, value: &'static str| async move {
        Table::create(dir.to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .with_ordering_fields(["ts"])
            .with_option(key, value)
            .create()
            .await
    };
    for (key, value) in refused
        .into_iter()
        .filter(|(key, _)| key.starts_with("hoodie.write."))
    {
        let fresh = tempfile::tempdir().unwrap();
        let error = create(fresh.path().to_path_buf(), key, value)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, CoreError::Unsupported(message) if message.contains(key)),
            "{key}={value}: {error}"
        );
        assert!(!fresh.path().join(".hoodie").exists(), "{key}={value}");
    }
    for (key, value) in accepted
        .into_iter()
        .filter(|(key, _)| key.starts_with("hoodie.write."))
    {
        let fresh = tempfile::tempdir().unwrap();
        let mut created = create(fresh.path().to_path_buf(), key, value)
            .await
            .unwrap_or_else(|e| panic!("{key}={value}: {e}"));
        created
            .append([batch(&[("a", "sf", 1, 0)])])
            .await
            .unwrap_or_else(|e| panic!("{key}={value}: {e}"));
    }

    // A table that already stores one stays refused, naming the key: a write
    // refuses it, and a handle passing another value fails to open, since the
    // value conflicts with the stored one.
    let key = "hoodie.write.concurrency.mode";
    let properties = dir.path().join(".hoodie/hoodie.properties");
    let mut text = std::fs::read_to_string(&properties).unwrap();
    text.push_str(&format!("{key}=OPTIMISTIC_CONCURRENCY_CONTROL\n"));
    std::fs::write(&properties, text).unwrap();
    let before = timeline();
    let mut stored = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let error = stored
        .append([batch(&[("d", "sf", 4, 0)])])
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CoreError::Unsupported(message) if message.contains(key)),
        "{error}"
    );
    let error = Table::new_with_options(dir.path().to_str().unwrap(), [(key, "single_writer")])
        .await
        .unwrap_err();
    assert!(
        matches!(
            &error,
            CoreError::Config(crate::config::error::ConfigError::ConflictingTableProperties(details))
                if details.contains(key)
        ),
        "{error}"
    );
    assert_eq!(timeline(), before);
}

/// `(id, city, ts, v)` of every merged row, whatever read settings the table holds.
async fn merged_rows(path: &std::path::Path) -> Vec<(String, String, i64, i64)> {
    use arrow::array::AsArray;
    use arrow::datatypes::Int64Type;
    let options = ReadOptions::new()
        .with_hudi_option("hoodie.read.use.read_optimized.mode", "false")
        .with_hudi_option("hoodie.datasource.merge.type", "payload_combine");
    let table = Table::new(path.to_str().unwrap()).await.unwrap();
    let mut out = Vec::new();
    for batch in table.read(&options).await.unwrap() {
        let column = |name: &str| batch.column_by_name(name).unwrap().clone();
        let (ids, cities, ts, v) = (column("id"), column("city"), column("ts"), column("v"));
        for row in 0..batch.num_rows() {
            out.push((
                ids.as_string::<i32>().value(row).to_string(),
                cities.as_string::<i32>().value(row).to_string(),
                ts.as_primitive::<Int64Type>().value(row),
                v.as_primitive::<Int64Type>().value(row),
            ));
        }
    }
    out.sort();
    out
}

/// A write on a merge-on-read table starts from the merged rows. Read settings
/// on the table or the handle that skip log files or leave them unmerged do not
/// change which rows it keeps.
#[tokio::test]
async fn test_mor_writes_ignore_read_settings() {
    const SETTINGS: [(&str, &str); 2] = [
        ("hoodie.read.use.read_optimized.mode", "true"),
        ("hoodie.datasource.merge.type", "skip_merge"),
    ];
    type Row = (&'static str, &'static str, i64, i64);
    // Before each write: `a` was updated and `b` deleted in log files, `c` is
    // only in a base file, and `d` is only in a log file.
    let cases: [(&str, bool, &[Row]); 6] = [
        (
            "compact",
            true,
            &[("a", "sf", 5, 11), ("c", "ny", 1, 30), ("d", "sf", 1, 40)],
        ),
        ("delete", true, &[("c", "ny", 1, 30), ("d", "sf", 1, 40)]),
        (
            "update",
            true,
            &[("a", "sf", 5, 12), ("c", "ny", 1, 30), ("d", "sf", 1, 40)],
        ),
        (
            "update deleted",
            true,
            &[("a", "sf", 5, 11), ("c", "ny", 1, 30), ("d", "sf", 1, 40)],
        ),
        (
            "stale move",
            true,
            &[("a", "sf", 5, 11), ("c", "ny", 1, 30), ("d", "sf", 1, 40)],
        ),
        // Without the metadata table the index reads the file slices.
        (
            "upsert log-only",
            false,
            &[("a", "sf", 5, 11), ("c", "ny", 1, 30), ("d", "sf", 2, 41)],
        ),
    ];
    let mut wrong = Vec::new();
    for (key, value) in SETTINGS {
        for on_table in [false, true] {
            for (write, metadata_table, expected) in cases {
                let dir = tempfile::tempdir().unwrap();
                let uri = dir.path().to_str().unwrap();
                let mut setup = Table::create(uri)
                    .with_table_name("t")
                    .with_table_type(TableTypeValue::MergeOnRead)
                    .with_record_key_fields(["id"])
                    .with_partition_fields(["city"])
                    .with_ordering_fields(["ts"])
                    .with_metadata_table_enabled(metadata_table)
                    .create()
                    .await
                    .unwrap();
                let first = [("a", "sf", 1, 10), ("b", "sf", 1, 20), ("c", "ny", 1, 30)];
                setup.append([batch(&first)]).await.unwrap();
                setup.upsert([batch(&[("a", "sf", 5, 11)])]).await.unwrap();
                setup.delete("id = 'b'").await.unwrap();
                fabricate_log_only_slice(&mut setup, "city=sf", batch(&[("d", "sf", 1, 40)])).await;

                let mut table = if on_table {
                    let properties = dir.path().join(".hoodie/hoodie.properties");
                    let mut text = std::fs::read_to_string(&properties).unwrap();
                    text.push_str(&format!("{key}={value}\n"));
                    std::fs::write(&properties, text).unwrap();
                    Table::new(uri).await.unwrap()
                } else {
                    Table::new_with_options(uri, [(key, value)]).await.unwrap()
                };
                let set_v = |v: i64| {
                    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
                    let column = Arc::new(Int64Array::from(vec![v])) as ArrayRef;
                    RecordBatch::try_new(Arc::new(schema), vec![column]).unwrap()
                };
                let result = match write {
                    "compact" => table
                        .compact()
                        .await
                        .map(|result| assert_eq!(result.num_file_groups, 2)),
                    "delete" => table.delete("v = 11").await.map(|_| ()),
                    "update" => table.update("v = 11", set_v(12)).await.map(|_| ()),
                    "update deleted" => table.update("v = 20", set_v(21)).await.map(|_| ()),
                    "stale move" => table
                        .upsert([batch(&[("a", "ny", 3, 99)])])
                        .await
                        .map(|_| ()),
                    "upsert log-only" => table
                        .upsert([batch(&[("d", "sf", 2, 41)])])
                        .await
                        .map(|_| ()),
                    other => panic!("unknown write {other}"),
                };
                let place = if on_table { "table" } else { "handle" };
                let case = format!("{write} with {key}={value} on the {place}");
                if let Err(error) = result {
                    wrong.push(format!("{case}: {error}"));
                    continue;
                }
                let expected: Vec<_> = expected
                    .iter()
                    .map(|(id, city, ts, v)| (id.to_string(), city.to_string(), *ts, *v))
                    .collect();
                let rows = merged_rows(dir.path()).await;
                if rows != expected {
                    wrong.push(format!("{case}: {rows:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "wrong rows after:\n{}", wrong.join("\n"));
}

/// Replacing a log-only file group removes its keys from the record index also
/// when the handle reads base files only.
#[tokio::test]
async fn test_replaced_log_only_group_keys_ignore_read_settings() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut setup = Table::create(uri)
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    setup.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
    fabricate_log_only_slice(&mut setup, "city=sf", batch(&[("b", "sf", 1, 20)])).await;

    let table = Table::new_with_options(uri, [("hoodie.read.use.read_optimized.mode", "true")])
        .await
        .unwrap();
    let slices = table.plan_file_slices(&ReadOptions::new()).await.unwrap();
    assert_eq!(slices.len(), 2);
    let instant = crate::write::append::generate_instant_time("local").await;
    let mut keys: Vec<_> = super::rli_deletes_for_replaced_groups(
        &table,
        &slices,
        &std::collections::HashSet::new(),
        &instant,
    )
    .await
    .unwrap()
    .into_iter()
    .map(|entry| entry.record_key)
    .collect();
    keys.sort();
    assert_eq!(
        keys,
        ["a", "b"],
        "wrong rows after replacing a log-only group"
    );
}

#[tokio::test]
async fn dropped_write_whose_commit_put_lands_later() {
    use crate::storage::fault::LateLandingPutStore;
    let dir = tempfile::tempdir().unwrap();
    let uri = url::Url::from_directory_path(dir.path()).unwrap();
    let uri = uri.as_str();
    let mut table = Table::create(uri)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
    // The store has received the put of the commit file when the caller stops waiting.
    let storage = table.file_system_view.storage.clone();
    let received = Arc::new(tokio::sync::Notify::new());
    let notify = received.clone();
    let late = std::time::Duration::from_secs(3);
    let store = LateLandingPutStore::new(storage.object_store.clone(), late, move |path| {
        let path = path.as_ref();
        let commit = path.ends_with(".commit") && !path.contains("/metadata/");
        if commit {
            notify.notify_one();
        }
        commit
    });
    table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store,
        storage.hudi_configs.clone(),
    );
    tokio::select! {
        _ = table.append([batch(&[("b", "sf", 2, 20)])]) => panic!("the write finished"),
        () = received.notified() => {}
    }
    drop(table);
    let mut table = Table::new(uri).await.unwrap();
    table.append([batch(&[("c", "sf", 3, 30)])]).await.unwrap();
    tokio::time::sleep(late * 2).await;
    let mut timeline: Vec<_> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".commit") || name.ends_with(".rollback"))
        .collect();
    timeline.sort();
    let files = data_files(dir.path());
    println!("timeline: {timeline:#?}");
    println!("data files: {files:#?}");
    let commits: Vec<_> = timeline
        .iter()
        .filter(|name| name.ends_with(".commit"))
        .collect();
    let rollbacks: Vec<_> = timeline
        .iter()
        .filter(|name| name.ends_with(".rollback"))
        .collect();
    for commit in &commits {
        let ts = commit.split('_').next().unwrap();
        let count = files.iter().filter(|file| file.contains(ts)).count();
        assert!(
            count > 0,
            "completed commit {commit} has no data files; timeline={timeline:?}, files={files:?}"
        );
    }
    assert!(
        rollbacks.is_empty(),
        "commit that completed should not also be rolled back; timeline={timeline:?}"
    );
    table.reload_timeline_for_write().await.unwrap();
    assert_eq!(rows(&table).await, 3, "all three rows should be readable");
}

#[tokio::test]
async fn failed_commit_put_stops_heartbeat_and_rolls_back() {
    use crate::storage::fault::{FaultyPutStore, PutFault};
    let dir = tempfile::tempdir().unwrap();
    let uri = url::Url::from_directory_path(dir.path()).unwrap();
    let uri = uri.as_str();
    let mut table = Table::create(uri)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();

    let storage = table.file_system_view.storage.clone();
    let store = FaultyPutStore::new(storage.object_store.clone(), PutFault::NotLanded, |path| {
        let path = path.as_ref();
        path.ends_with(".commit") && !path.contains("/metadata/")
    });
    table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store,
        storage.hudi_configs.clone(),
    );
    assert!(table.append([batch(&[("b", "sf", 2, 20)])]).await.is_err());
    let heartbeat_dir = dir.path().join(".hoodie/.heartbeat");
    let remaining_heartbeats: Vec<_> = if heartbeat_dir.exists() {
        std::fs::read_dir(&heartbeat_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect()
    } else {
        Vec::new()
    };
    assert!(
        remaining_heartbeats.is_empty(),
        "heartbeat should be removed after failed commit put: {remaining_heartbeats:?}"
    );
    drop(table);

    let mut table = Table::new(uri).await.unwrap();
    table.append([batch(&[("c", "sf", 3, 30)])]).await.unwrap();
    let timeline: Vec<_> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".commit") || name.ends_with(".rollback"))
        .collect();
    let commits = timeline.iter().filter(|n| n.ends_with(".commit")).count();
    let rollbacks = timeline.iter().filter(|n| n.ends_with(".rollback")).count();
    assert_eq!(commits, 2, "timeline={timeline:?}");
    assert_eq!(rollbacks, 1, "timeline={timeline:?}");
    assert_eq!(data_files(dir.path()).len(), 2);
    assert_eq!(rows(&table).await, 2);
}

#[tokio::test]
async fn dropped_compaction_whose_commit_put_lands_later() {
    use crate::storage::fault::LateLandingPutStore;
    let dir = tempfile::tempdir().unwrap();
    let uri = url::Url::from_directory_path(dir.path()).unwrap();
    let uri = uri.as_str();
    let mut table = Table::create(uri)
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    table.append([batch(&[("a", "sf", 1, 10)])]).await.unwrap();
    table.upsert([batch(&[("a", "sf", 2, 20)])]).await.unwrap();

    let storage = table.file_system_view.storage.clone();
    let received = Arc::new(tokio::sync::Notify::new());
    let notify = received.clone();
    let delayed_commit = Arc::new(std::sync::Mutex::new(None::<String>));
    let delayed_commit_slot = delayed_commit.clone();
    let late = std::time::Duration::from_secs(3);
    let store = LateLandingPutStore::new(storage.object_store.clone(), late, move |path| {
        let path = path.as_ref();
        let commit = path.ends_with(".commit") && !path.contains("/metadata/");
        if commit {
            if let Some(name) = path.rsplit('/').next() {
                *delayed_commit_slot.lock().unwrap() = Some(name.to_string());
            }
            notify.notify_one();
        }
        commit
    });
    table.file_system_view.storage = crate::storage::Storage::new_with_object_store(
        storage.base_url.as_ref().clone(),
        store,
        storage.hudi_configs.clone(),
    );
    tokio::select! {
        _ = table.compact() => panic!("the compaction finished"),
        () = received.notified() => {}
    }
    drop(table);

    let mut table = Table::new(uri).await.unwrap();
    let _ = table.compact().await.unwrap();
    tokio::time::sleep(late * 2).await;

    let delayed = delayed_commit
        .lock()
        .unwrap()
        .clone()
        .expect("delayed compaction commit was not sent");
    let timeline: Vec<_> = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".commit") || name.ends_with(".rollback"))
        .collect();
    let commits: Vec<_> = timeline
        .iter()
        .filter(|name| name.ends_with(".commit"))
        .collect();
    let rollbacks: Vec<_> = timeline
        .iter()
        .filter(|name| name.ends_with(".rollback"))
        .collect();
    assert!(
        commits.iter().any(|name| name.as_str() == delayed),
        "delayed compaction commit {delayed} missing; timeline={timeline:?}"
    );
    assert!(
        rollbacks.is_empty(),
        "compaction that completed should not also be rolled back; timeline={timeline:?}"
    );
    let files = data_files(dir.path());
    for commit in &commits {
        let ts = commit.split('_').next().unwrap();
        assert!(
            files.iter().any(|file| file.contains(ts)),
            "completed compaction {commit} has no data files; timeline={timeline:?}, files={files:?}"
        );
    }
    assert_eq!(rows(&table).await, 1);
    assert_eq!(value_of(&table, "a").await, 20);
}
