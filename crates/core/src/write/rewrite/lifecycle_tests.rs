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
                .any(|path| !before.contains(path) && lands_late(&path.to_string_lossy())),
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
    let mut table = Table::create(&uri)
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
